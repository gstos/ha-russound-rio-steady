"""Asynchronous Python client for Russound RIO."""

from __future__ import annotations

import asyncio
import logging
from asyncio import Future, Task, AbstractEventLoop, Queue
from dataclasses import field, dataclass
from typing import Any, Coroutine, Optional

from mashumaro import field_options

from ..connection import RussoundConnectionHandler
from ..const import (
    FLAGS_BY_VERSION,
    MAX_SOURCE,
    MINIMUM_API_SUPPORT,
    FeatureFlag,
    MAX_RNET_CONTROLLERS,
    RESPONSE_REGEX,
    KEEP_ALIVE_INTERVAL,
    TIMEOUT,
    CONTROLLER_TYPE_FIX_MAP,
    PRESET_COMPATIBLE_SOURCES,
    TOTAL_BANKS,
    TOTAL_PRESETS_PER_BANK,
)
from ..exceptions import (
    CommandError,
    CommandTimeoutError,
    UnsupportedFeatureError,
    RussoundError,
)
from ..rio.models import (
    RussoundMessage,
    CallbackType,
    Source,
    Zone,
    MessageType,
    PartyMode,
)
from ..util import (
    controller_device_str,
    is_feature_supported,
    is_fw_version_higher,
    source_device_str,
    zone_device_str,
    is_rnet_capable,
    get_max_zones,
    map_rio_to_dict,
)

_LOGGER = logging.getLogger(__package__)


class RussoundRIOClient:
    """Manages the RIO connection to a Russound device.

    "steady" variant of aiorussound 5.0.2 for slow controllers (MCA-C3/C5):

    * exactly one request in flight; replies are matched to the request by key,
      every request has a timeout and commands are spaced out, so a lost or
      stray line can never shift later replies onto the wrong request;
    * discovery retries and skips (never stops at) a failing zone; known
      controllers, zones and sources are kept across reconnects, objects are
      updated in place;
    * every (re)connect re-runs setup: WATCH subscriptions in watch mode, a
      full resync in ha_only mode; entities are told when the link is back;
    * a light resync runs every ``resync_interval`` seconds in both modes, and
      a controller reboot behind a serial bridge (link up, state and WATCH
      lost) is detected and the session rebuilt;
    * ha_only mode: no WATCH at all. After each command the zone is read back.
    """

    ZONE_FAST_KEYS = ("status", "volume", "mute", "currentSource")
    ZONE_FULL_KEYS = (
        "name",
        "status",
        "volume",
        "mute",
        "currentSource",
        "bass",
        "treble",
        "balance",
        "loudness",
        "turnOnVolume",
        "partyMode",
    )
    SOURCE_KEYS = ("name", "type")

    def __init__(
        self,
        connection_handler: RussoundConnectionHandler,
        *,
        ha_only: bool = False,
        request_timeout: float = TIMEOUT,
        command_spacing: float = 0.1,
        keepalive_interval: float = KEEP_ALIVE_INTERVAL,
        resync_interval: float = 300,
        readback_delay: float = 0.6,
        retries: int = 3,
    ) -> None:
        """Initialize the client."""
        self.connection_handler = connection_handler
        self._loop: AbstractEventLoop = asyncio.get_running_loop()
        self._subscriptions: dict[str, Any] = {}
        self.connect_result: Future | None = None
        self.connect_task: Task | None = None
        self._reconnect_task: Optional[Task] = None
        self._state_update_callbacks: list[Any] = []
        self.controllers: dict[int, Controller] = {}
        self.sources: dict[int, Source] = {}
        self.rio_version: str | None = None
        self.state: dict = {}
        self._attempt_reconnection = False
        self._do_state_update = False
        # steady settings / state
        self.ha_only = ha_only
        self._request_timeout = request_timeout
        self._command_spacing = command_spacing
        self._keepalive_interval = keepalive_interval
        self._resync_interval = resync_interval
        self._readback_delay = readback_delay
        self._retries = max(1, retries)
        self._lock = asyncio.Lock()
        self._pending: Optional[tuple[Optional[str], Future]] = None
        self._last_send = 0.0
        self._connected = False
        self._metadata_loaded = False
        self._known_zones: set[tuple[int, int]] = set()
        self._known_sources: set[int] = set()
        self._unsupported_keys: set[str] = set()
        self._readback: dict[str, set[str]] = {}
        self._readback_task: Optional[Task] = None
        self._session_ok = False
        self._push_count = 0  # WATCH notifications received (drift detection)
        self._pending_cmd: Optional[str] = None

    # ------------------------------------------------------------------
    # callbacks
    # ------------------------------------------------------------------

    async def register_state_update_callbacks(self, callback: Any):
        """Register state update callback."""
        self._state_update_callbacks.append(callback)
        if self._do_state_update:
            await callback(self, CallbackType.STATE)

    def unregister_state_update_callbacks(self, callback: Any):
        """Unregister state update callback."""
        if callback in self._state_update_callbacks:
            self._state_update_callbacks.remove(callback)

    def clear_state_update_callbacks(self):
        """Clear state update callbacks."""
        self._state_update_callbacks.clear()

    async def do_state_update_callbacks(
        self, callback_type: CallbackType = CallbackType.STATE
    ):
        """Call state update callbacks; one failing callback never stops the rest."""
        if not self._state_update_callbacks:
            return
        results = await asyncio.gather(
            *(cb(self, callback_type) for cb in list(self._state_update_callbacks)),
            return_exceptions=True,
        )
        for result in results:
            if isinstance(result, Exception):
                _LOGGER.debug("State update callback failed: %r", result)

    # ------------------------------------------------------------------
    # request / response
    # ------------------------------------------------------------------

    @staticmethod
    def _expected_key(cmd: str) -> Optional[str]:
        """Return the key a reply to ``cmd`` must carry (None = bare 'S')."""
        parts = cmd.strip().split(None, 1)
        if not parts:
            return None
        verb = parts[0].upper()
        if verb == "GET" and len(parts) == 2:
            return parts[1].strip().lower()
        if verb == "VERSION":
            return "version"
        return None

    def _error_is_for_other_command(self, payload: Optional[str]) -> bool:
        """RIO errors usually quote the command ('error near: GET X.y^')."""
        if not payload or "error near:" not in payload or not self._pending_cmd:
            return False
        quoted = payload.split("error near:", 1)[1].strip().rstrip("^)").strip().lower()
        return bool(quoted) and not self._pending_cmd.lower().startswith(quoted[:20])

    async def request(self, cmd: str, *, timeout: Optional[float] = None):
        """Send one command and wait for its reply (one request at a time)."""
        expect = self._expected_key(cmd)
        async with self._lock:
            if self.connection_handler.writer is None or not self._connected:
                raise RussoundError("Not connected to the Russound controller.")
            gap = self._command_spacing - (self._loop.time() - self._last_send)
            if gap > 0:
                await asyncio.sleep(gap)
            future: Future = self._loop.create_future()
            self._pending = (expect, future)
            self._pending_cmd = cmd
            try:
                _LOGGER.debug("send %r", cmd)
                await self.connection_handler.write_str(cmd)
                async with asyncio.timeout(timeout or self._request_timeout):
                    return await future
            except TimeoutError as ex:
                raise CommandTimeoutError(
                    f"No reply from the Russound controller to {cmd!r}"
                ) from ex
            finally:
                self._pending = None
                self._pending_cmd = None
                self._last_send = self._loop.time()

    async def _request_retry(self, cmd: str, retries: Optional[int] = None):
        """request() with retries on error replies and timeouts."""
        attempts = retries or self._retries
        last: Exception | None = None
        for attempt in range(attempts):
            try:
                return await self.request(cmd)
            except (CommandError, CommandTimeoutError) as ex:
                last = ex
                _LOGGER.debug("%r failed (attempt %d/%d): %r", cmd, attempt + 1, attempts, ex)
                await asyncio.sleep(0.3 * (attempt + 1))
        assert last is not None
        raise last

    async def set_variable(
        self, device_str: str, key: str, value: str
    ) -> Coroutine[Any, Any, str]:
        """Set a zone variable to a new value."""
        result = await self.request(f'SET {device_str}.{key}="{value}"')
        self.schedule_readback(device_str, key)
        return result

    async def get_variable(self, device_str: str, key: str) -> str:
        """Retrieve the current value of a variable from the controller."""
        return await self.request(f"GET {device_str}.{key}")

    @staticmethod
    def process_response(res: bytes) -> Optional[RussoundMessage]:
        """Process an incoming string of bytes into a RussoundMessage"""
        try:
            str_res = (
                res.decode(encoding="iso-8859-1")
                .encode(encoding="utf-8")
                .decode(encoding="utf-8")
                .strip()
            )
        except UnicodeDecodeError as e:
            _LOGGER.warning("Failed to decode Russound response %s: %s", res, e)
            return None
        if not str_res:
            return None
        if len(str_res) == 1 and str_res[0] == "S":
            return RussoundMessage(MessageType.STATE, None, None, None)
        tag, payload = str_res[0], str_res[2:]
        if tag == "E":
            _LOGGER.debug("Device responded with error: %s", payload)
            return RussoundMessage(tag, None, None, payload)
        m = RESPONSE_REGEX.match(payload.strip())
        if not m:
            return RussoundMessage(tag, None, None, None)
        value = m.group(3)
        value = None if not value or value == "------" else value
        return RussoundMessage(tag, m.group(1) or None, m.group(2), value)

    async def consumer_handler(self, handler: RussoundConnectionHandler):
        """Read lines from the controller and route them."""
        try:
            async for raw_msg in handler.reader:
                msg = self.process_response(raw_msg)
                if not msg:
                    continue
                _LOGGER.debug("recv %s", msg)
                key = None
                if msg.leaf:
                    key = (f"{msg.branch}.{msg.leaf}" if msg.branch else msg.leaf).lower()
                # Every keyed value (GET reply or WATCH notification) feeds the state.
                if msg.branch and msg.leaf and msg.type in ("S", "N"):
                    map_rio_to_dict(self.state, msg.branch, msg.leaf, msg.value)
                pending = self._pending
                if pending and not pending[1].done():
                    expect, future = pending
                    if msg.type == "S" and (expect is None or expect == key):
                        future.set_result(msg.value)
                    elif msg.type == "E":
                        if self._error_is_for_other_command(msg.value):
                            _LOGGER.debug("Ignoring error for another command: %s", msg.value)
                        else:
                            future.set_exception(CommandError(msg.value))
                    elif msg.type == "S":
                        _LOGGER.debug("Ignoring unmatched reply %s (waiting for %s)", key, expect)
                if msg.type == "N" and msg.branch and msg.leaf:
                    self._push_count += 1
                    subscription = self._subscriptions.get(msg.branch)
                    if subscription:
                        await subscription()
        except (asyncio.CancelledError, OSError):
            pass
        _LOGGER.debug("Reader finished (connection closed)")

    # ------------------------------------------------------------------
    # connection lifecycle
    # ------------------------------------------------------------------

    async def connect(self) -> None:
        """Connect to the controller and start processing responses."""
        if not self.is_connected():
            self.connect_result = self._loop.create_future()
            self._reconnect_task = asyncio.create_task(
                self._reconnect_handler(self.connect_result)
            )
        return await self.connect_result

    async def disconnect(self) -> None:
        """Disconnect from the Russound controller."""
        self._attempt_reconnection = False
        for task in (self._readback_task, self.connect_task, self._reconnect_task):
            if task and not task.done():
                task.cancel()
                try:
                    await task
                except (asyncio.CancelledError, Exception):
                    pass
        await self._close_transport()

    def is_connected(self) -> bool:
        """Return True if the link is up and set up."""
        return (
            self._connected
            and self.connect_task is not None
            and not self.connect_task.done()
        )

    async def _close_transport(self) -> None:
        writer = self.connection_handler.writer
        self.connection_handler.writer = None
        if writer is not None:
            try:
                writer.close()
                await asyncio.wait_for(writer.wait_closed(), 2)
            except Exception:  # noqa: BLE001
                pass

    async def _reconnect_handler(self, res):
        reconnect_delay = 0.5
        while True:
            self._session_ok = False
            try:
                self.connect_task = asyncio.create_task(self._connect_handler(res))
                await self.connect_task
            except Exception as ex:  # noqa: BLE001
                _LOGGER.error(ex)
            await self.do_state_update_callbacks(CallbackType.CONNECTION)
            if not self._attempt_reconnection:
                _LOGGER.debug("Not reconnecting (initial connection failed or disconnect requested).")
                break
            reconnect_delay = 0.5 if self._session_ok else min(reconnect_delay * 2, 30)
            _LOGGER.warning("Russound link lost; reconnecting in %.1f s", reconnect_delay)
            await asyncio.sleep(reconnect_delay)

    async def _flush_line(self) -> None:
        """Send a bare CR so any junk in the controller's line buffer is discarded."""
        try:
            await self.connection_handler.write(b"\r")
        except Exception:  # noqa: BLE001
            return
        await asyncio.sleep(0.5)

    async def _connect_handler(self, res):
        handler_tasks = set()
        try:
            self._do_state_update = False
            async with asyncio.timeout(self._request_timeout):
                await self.connection_handler.connect()
            handler_tasks.add(
                asyncio.create_task(self.consumer_handler(self.connection_handler))
            )
            self._connected = True
            await self._flush_line()
            self.rio_version = await self._request_retry("VERSION")
            if not is_fw_version_higher(self.rio_version, MINIMUM_API_SUPPORT):
                raise UnsupportedFeatureError(
                    f"Russound RIO API v{self.rio_version} is not supported. The minimum "
                    f"supported version is v{MINIMUM_API_SUPPORT}"
                )
            _LOGGER.info("Connected (Russound RIO v%s)", self.rio_version)
            await self._load_controllers()
            if self._metadata_loaded:
                # Reconnect: restore what the previous session had set up.
                await self._restore_session()
            self._do_state_update = True
            self._attempt_reconnection = True
            self._session_ok = True
            if not res.done():
                res.set_result(True)
            else:
                await self.do_state_update_callbacks(CallbackType.CONNECTION)
            handler_tasks.add(asyncio.create_task(self._keep_alive()))
            await asyncio.wait(handler_tasks, return_when=asyncio.FIRST_COMPLETED)
        except Exception as ex:
            if not res.done():
                res.set_exception(ex)
            _LOGGER.error("Russound connection error: %r", ex)
        finally:
            self._connected = False
            self._do_state_update = False
            pending = self._pending
            if pending and not pending[1].done():
                pending[1].set_exception(RussoundError("Connection closed"))
            for task in handler_tasks:
                if not task.done():
                    task.cancel()
            if handler_tasks:
                await asyncio.wait(handler_tasks)
            await self._close_transport()

    async def _keep_alive(self) -> None:
        """Light keepalive plus a periodic light resync (both modes).

        A controller can reboot while a serial bridge keeps the TCP link up, so
        the socket never drops. It then comes back with every zone off and no
        WATCH subscriptions. Two checks catch that:
        * a missed keepalive followed by an answer rebuilds the session;
        * in WATCH mode, a resync that finds a value no push update explained
          means the subscriptions are gone, so they are renewed.
        """
        next_resync = self._loop.time() + self._resync_interval
        misses = 0
        while True:
            await asyncio.sleep(self._keepalive_interval)
            try:
                if misses:
                    await self.request("VERSION")
                    _LOGGER.warning(
                        "Russound controller answering again; refreshing the session"
                    )
                    await self._refresh_session()
                    next_resync = self._loop.time() + self._resync_interval
                elif self._metadata_loaded and self._loop.time() >= next_resync:
                    pushes = self._push_count
                    changed = await self._resync(full=False)
                    if changed and not self.ha_only and self._push_count == pushes:
                        _LOGGER.warning(
                            "Russound state changed without push updates; "
                            "renewing WATCH subscriptions"
                        )
                        await self._subscribe_all()
                    next_resync = self._loop.time() + self._resync_interval
                else:
                    await self.request("VERSION")
                misses = 0
            except CommandTimeoutError:
                misses += 1
                _LOGGER.warning("Keepalive to the Russound controller timed out (%d)", misses)
                if misses >= 2:
                    break
            except CommandError:
                misses = 0  # an error reply still proves the link is alive
            except RussoundError:
                break
        _LOGGER.debug("Ending keepalive to force a reconnect")

    # ------------------------------------------------------------------
    # controllers / discovery
    # ------------------------------------------------------------------

    async def _load_controller(self, controller_id: int) -> Optional[Controller]:
        device_str = controller_device_str(controller_id)
        try:
            if controller_id == 1:
                controller_type = await self._request_retry(f"GET {device_str}.type")
            else:
                controller_type = await self.get_variable(device_str, "type")
        except CommandError:
            return None
        if not controller_type:
            return None
        controller_type = CONTROLLER_TYPE_FIX_MAP.get(controller_type, controller_type)
        mac_address = None
        try:
            mac_address = await self.get_variable(device_str, "macAddress")
        except CommandError:
            pass
        firmware_version = None
        if is_feature_supported(self.rio_version, FeatureFlag.PROPERTY_FIRMWARE_VERSION):
            try:
                firmware_version = await self.get_variable(device_str, "firmwareVersion")
            except CommandError:
                pass
        return Controller(
            controller_id,
            controller_type,
            self,
            device_str,
            mac_address,
            firmware_version,
            {},
        )

    def _merge_controller(self, new: Controller) -> None:
        """Insert a controller or update it in place, keeping its zones."""
        old = self.controllers.get(new.controller_id)
        if old is None:
            self.controllers[new.controller_id] = new
            return
        old.controller_type = new.controller_type
        old.mac_address = new.mac_address or old.mac_address
        old.firmware_version = new.firmware_version or old.firmware_version

    async def _load_controllers(self) -> None:
        parent = await self._load_controller(1)
        if not parent:
            if 1 in self.controllers:
                _LOGGER.warning("Could not re-read controller 1; keeping the known one")
                return
            raise RussoundError("No primary controller found.")
        self._merge_controller(parent)
        if not is_rnet_capable(parent.controller_type):
            return
        if self._metadata_loaded:
            ids = [cid for cid in self.controllers if cid != 1]
        else:
            ids = list(range(2, MAX_RNET_CONTROLLERS + 1))
        for controller_id in ids:
            try:
                controller = await self._load_controller(controller_id)
            except CommandTimeoutError:
                controller = None
            if controller:
                self._merge_controller(controller)

    async def _discover(self) -> None:
        """Find sources and zones. Retries, skips failures, never forgets."""
        for source_id in range(1, MAX_SOURCE):
            try:
                name = await self._request_retry(f"GET {source_device_str(source_id)}.name")
            except (CommandError, CommandTimeoutError):
                break  # sources are numbered contiguously
            if name:
                self._known_sources.add(source_id)
        for controller_id, controller in list(self.controllers.items()):
            for zone_id in range(1, get_max_zones(controller.controller_type) + 1):
                device_str = zone_device_str(controller_id, zone_id)
                try:
                    name = await self._request_retry(f"GET {device_str}.name")
                except (CommandError, CommandTimeoutError) as ex:
                    _LOGGER.debug("Zone %s not found: %r", device_str, ex)
                    continue
                if name:
                    self._known_zones.add((controller_id, zone_id))
        _LOGGER.info(
            "Russound discovery: %d sources, zones %s",
            len(self._known_sources),
            sorted(self._known_zones),
        )

    async def load_zone_source_metadata(self) -> None:
        """Discover zones and sources and bring their state up to date."""
        self._do_state_update = False
        try:
            await self._discover()
            if not self._known_zones:
                raise RussoundError("No zones found on the Russound controller.")
            await self._setup_state(full=True)
            self._rebuild_sources()
            self._rebuild_zones()
            if not self._metadata_loaded:
                if is_feature_supported(
                    self.rio_version, FeatureFlag.SUPPORT_ZONE_SOURCE_EXCLUSION
                ):
                    _LOGGER.debug("Fetching zone source exclusion.")
                    try:
                        await self._load_zone_source_exclusion()
                    except CommandTimeoutError as ex:
                        _LOGGER.warning("Zone source exclusion incomplete: %r", ex)
                    self._fill_missing_enabled_sources()
                _LOGGER.debug("Fetching source preset metadata.")
                try:
                    await self._load_source_presets()
                except (CommandError, CommandTimeoutError) as ex:
                    _LOGGER.warning("Source presets incomplete: %r", ex)
            self._metadata_loaded = True
            self._rebuild_sources()
            self._rebuild_zones()
        finally:
            self._do_state_update = True
        await self.do_state_update_callbacks(CallbackType.STATE)

    def _fill_missing_enabled_sources(self) -> None:
        """A zone whose exclusion list could not be read gets every source."""
        for controller_id, zone_id in self._known_zones:
            zone_state = self.state.setdefault("C", {}).setdefault(controller_id, {}).setdefault("Z", {}).setdefault(zone_id, {})
            if not zone_state.get("enabled_sources"):
                zone_state["enabled_sources"] = sorted(self._known_sources)

    async def _setup_state(self, full: bool) -> None:
        if self.ha_only:
            await self._resync(full=full, notify=False)
        else:
            await self._subscribe_all()

    async def _restore_session(self) -> None:
        """After a reconnect: re-subscribe (watch) or light resync (ha_only)."""
        try:
            await self._setup_state(full=False)
        except (CommandError, CommandTimeoutError) as ex:
            _LOGGER.warning("Resync after reconnect incomplete: %r", ex)
        self._rebuild_sources()
        self._rebuild_zones()

    async def _refresh_session(self) -> None:
        """Rebuild the session on a live link (the controller may have rebooted)."""
        if not self._metadata_loaded:
            return
        if not self.ha_only:
            await self._subscribe_all()
        await self._resync(full=False, force_notify=True)

    async def _subscribe_all(self) -> None:
        branches = {"System": self._async_handle_system}
        for source_id in self._known_sources:
            branches[source_device_str(source_id)] = self._async_handle_source
        for controller_id, zone_id in self._known_zones:
            branches[zone_device_str(controller_id, zone_id)] = self._async_handle_zone
        for branch, callback in branches.items():
            try:
                await self.subscribe(callback, branch)
            except (CommandError, CommandTimeoutError) as ex:
                _LOGGER.warning("WATCH %s failed: %r", branch, ex)

    async def subscribe(self, callback: Any, branch: str) -> None:
        self._subscriptions[branch] = callback
        await self._request_retry(f"WATCH {branch} ON")

    # ------------------------------------------------------------------
    # ha_only: resync and readback
    # ------------------------------------------------------------------

    async def _read_keys(self, device_str: str, keys) -> None:
        """GET each key with retries. Never aborts on a single bad reply."""
        for key in keys:
            full = f"{device_str}.{key}"
            if full in self._unsupported_keys:
                continue
            errors = 0
            for attempt in range(self._retries):
                try:
                    await self.get_variable(device_str, key)
                    break
                except CommandError:
                    errors += 1
                except CommandTimeoutError:
                    pass
                await asyncio.sleep(0.2 * (attempt + 1))
            else:
                if errors == self._retries:
                    self._unsupported_keys.add(full)
                    _LOGGER.debug("%s not supported; skipping it from now on", full)
                else:
                    _LOGGER.debug("No value for %s this round", full)

    async def _resync(
        self, full: bool, notify: bool = True, force_notify: bool = False
    ) -> bool:
        """Read state back from the controller. Returns True if anything changed."""
        before = repr(self.state)
        if full:
            for source_id in sorted(self._known_sources):
                await self._read_keys(source_device_str(source_id), self.SOURCE_KEYS)
        keys = self.ZONE_FULL_KEYS if full else self.ZONE_FAST_KEYS
        for controller_id, zone_id in sorted(self._known_zones):
            await self._read_keys(zone_device_str(controller_id, zone_id), keys)
        changed = repr(self.state) != before
        if (notify and changed) or force_notify:
            self._rebuild_sources()
            self._rebuild_zones()
            await self.do_state_update_callbacks(CallbackType.STATE)
        return changed

    def schedule_readback(self, device_str: str, extra_key: Optional[str] = None) -> None:
        """After a command, read the zone back so HA shows the real state."""
        if not self.ha_only or not device_str.startswith("C["):
            return
        keys = self._readback.setdefault(device_str, set(self.ZONE_FAST_KEYS))
        if extra_key:
            keys.add(extra_key)
        if self._readback_task is None or self._readback_task.done():
            self._readback_task = asyncio.create_task(self._readback_loop())

    async def _readback_loop(self) -> None:
        await asyncio.sleep(self._readback_delay)
        while self._readback:
            device_str, keys = self._readback.popitem()
            try:
                await self._read_keys(device_str, sorted(keys))
            except RussoundError as ex:
                _LOGGER.debug("Readback of %s failed: %r", device_str, ex)
        self._rebuild_zones()
        await self.do_state_update_callbacks(CallbackType.STATE)

    # ------------------------------------------------------------------
    # state -> objects
    # ------------------------------------------------------------------

    @staticmethod
    def _build(factory, data: dict, safe_keys: tuple, what: str):
        """Build a model object; drop empty / unparseable values instead of failing."""
        clean = {k: v for k, v in data.items() if v is not None and v != ""}
        try:
            return factory(clean)
        except Exception as ex:  # noqa: BLE001
            _LOGGER.debug("%s: full state not parseable (%r); using safe subset", what, ex)
        for subset in ({k: clean[k] for k in safe_keys if k in clean}, {"name": clean.get("name")}):
            try:
                return factory(subset)
            except Exception:  # noqa: BLE001
                continue
        return None

    def _rebuild_sources(self) -> None:
        for source_id in sorted(self._known_sources):
            data = self.state.get("S", {}).get(source_id, {})
            source = self._build(Source.from_dict, data, ("name", "type"), f"source {source_id}")
            if source is None:
                continue
            source.client = self
            self.sources[source_id] = source  # same dict object, updated in place

    def _rebuild_zones(self) -> None:
        """Every known zone always has an object, whatever the controller sent."""
        for controller_id, zone_id in sorted(self._known_zones):
            controller = self.controllers.get(controller_id)
            if controller is None:
                continue
            data = (
                self.state.get("C", {}).get(controller_id, {}).get("Z", {}).get(zone_id, {})
            )
            device_str = zone_device_str(controller_id, zone_id)
            zone = self._build(
                lambda d: ZoneControlSurface.from_state(d, client=self, device_str=device_str),
                data,
                ("name", "status", "volume", "mute", "currentSource", "enabled_sources"),
                f"zone {device_str}",
            )
            if zone is not None:
                controller.zones[zone_id] = zone
            elif zone_id not in controller.zones:
                _LOGGER.warning("Could not build zone %s", device_str)

    async def _async_handle_system(self) -> None:
        if self._do_state_update:
            await self.do_state_update_callbacks()

    async def _async_handle_source(self) -> None:
        self._rebuild_sources()
        if self._do_state_update:
            await self.do_state_update_callbacks()

    async def _async_handle_zone(self) -> None:
        self._rebuild_zones()
        if self._do_state_update:
            await self.do_state_update_callbacks()

    # ----------------------
    # Manual state fixes
    # ----------------------

    async def _load_zone_source_exclusion(self) -> None:
        """Loads whether a source is available to a specific zone."""
        for controller_id, controller in self.controllers.items():
            for zone_id in controller.zones.keys():
                for source_id in list(self.sources.keys()):
                    try:
                        enabled = await self._request_retry(
                            f"GET C[{controller_id}].Z[{zone_id}].S[{source_id}].enabled"
                        )
                    except (CommandError, CommandTimeoutError):
                        continue
                    if enabled == "TRUE":
                        if (
                            "enabled_sources"
                            not in self.state["C"][controller_id]["Z"][zone_id]
                        ):
                            self.state["C"][controller_id]["Z"][zone_id][
                                "enabled_sources"
                            ] = []
                        self.state["C"][controller_id]["Z"][zone_id][
                            "enabled_sources"
                        ].append(source_id)

    async def _load_source_presets(self) -> None:
        """Load presets for tuner-based sources."""
        for source_id, source in list(self.sources.items()):
            if source.type not in PRESET_COMPATIBLE_SOURCES:
                _LOGGER.debug(
                    f"Source {source_id} of type {source.type} does not support presets..."
                )
                continue
            no_preset_key_for_type = False
            for bank in range(1, TOTAL_BANKS + 1):
                for preset in range(1, TOTAL_PRESETS_PER_BANK + 1):
                    try:
                        valid = await self.get_variable(
                            f"S[{source_id}].B[{bank}].P[{preset}]", "valid"
                        )
                    except CommandError:
                        no_preset_key_for_type = True
                        _LOGGER.warning(
                            f"Preset key cannot be found for source type {source.type}. Please open a bug report and share this error..."
                        )
                        break
                    if valid == "TRUE":
                        name = await self.get_variable(
                            f"S[{source_id}].B[{bank}].P[{preset}]", "name"
                        )
                        preset_id = (bank - 1) * 6 + preset
                        if "presets" not in self.state["S"][source_id]:
                            self.state["S"][source_id]["presets"] = {}
                        self.state["S"][source_id]["presets"][preset_id] = name
                if no_preset_key_for_type:
                    break

    @property
    def supported_features(self) -> list[FeatureFlag]:
        """Gets a list of features supported by the controller."""
        flags: list[FeatureFlag] = []
        for key, value in FLAGS_BY_VERSION.items():
            if is_fw_version_higher(self.rio_version, key):
                for flag in value:
                    flags.append(flag)
        return flags


class ZoneControlSurface(Zone):
    """Russound zone with runtime control capabilities."""

    client: RussoundRIOClient = field(
        init=False, repr=False, compare=False, metadata=field_options(serialize="omit")
    )
    device_str: str = field(init=False, metadata=field_options(serialize="omit"))

    @classmethod
    def from_state(
        cls, data: dict[str, Any], *, client: RussoundRIOClient, device_str: str
    ) -> ZoneControlSurface:
        """Creates a zone from RIO state and attach runtime context."""
        zone = cls.from_dict(data)
        zone.client = client
        zone.device_str = device_str
        return zone

    async def send_event(self, event_name, *args) -> str:
        """Send an event to a zone."""
        args = " ".join(str(x) for x in args)
        cmd = f"EVENT {self.device_str}!{event_name} {args}"
        result = await self.client.request(cmd)
        self.client.schedule_readback(self.device_str)
        return result

    def fetch_current_source(self) -> Source:
        """Return the current source as a source object."""
        return self.client.sources[self.current_source]

    async def mute(self) -> str:
        """Mute the zone."""
        return await self.send_event("ZoneMuteOn")

    async def unmute(self) -> str:
        """Unmute the zone."""
        return await self.send_event("ZoneMuteOff")

    async def toggle_mute(self) -> str:
        """Toggle the mute state of the zone."""
        return await self.send_event("KeyRelease", "Mute")

    async def set_volume(self, volume: str) -> str:
        """Set the volume."""
        return await self.send_event("KeyPress", "Volume", volume)

    async def volume_up(self) -> str:
        """Volume up the zone."""
        return await self.send_event("KeyPress", "VolumeUp")

    async def volume_down(self) -> str:
        """Volume down the zone."""
        return await self.send_event("KeyPress", "VolumeDown")

    async def previous(self) -> str:
        """Go to the previous song."""
        return await self.send_event("KeyPress", "Previous")

    async def next(self) -> str:
        """Go to the next song."""
        return await self.send_event("KeyPress", "Next")

    async def stop(self) -> str:
        """Stop the current song."""
        return await self.send_event("KeyPress", "Stop")

    async def pause(self) -> str:
        """Pause the current song."""
        return await self.send_event("KeyPress", "Pause")

    async def play(self) -> str:
        """Play the queued song."""
        return await self.send_event("KeyPress", "Play")

    async def zone_on(self) -> str:
        """Turn on the zone."""
        return await self.send_event("ZoneOn")

    async def zone_off(self) -> str:
        """Turn off the zone."""
        return await self.send_event("ZoneOff")

    async def select_source(self, source: int) -> str:
        """Select a source."""
        return await self.send_event("SelectSource", source)

    async def set_seek_time(self, time: int) -> None:
        """Seek to a position in the currently playing media.

        Args:
            time: Playback position in seconds. Must be between zero and the
                duration of the current track.

        Raises:
            RussoundError: If `time` is negative or exceeds the current track
                duration.
        """
        if time < 0:
            raise RussoundError("Seek time cannot be negative")
        if time > self.fetch_current_source().track_time:
            raise RussoundError("Seek time cannot be greater than current track time")
        await self.send_event("SetSeekTime", time)

    async def set_loudness(self, loudness: bool) -> None:
        """Enable or disable loudness compensation for the zone.

        Args:
            loudness: `True` to enable loudness compensation or `False` to
                disable it.
        """
        await self.client.set_variable(
            self.device_str, "loudness", "ON" if loudness else "OFF"
        )

    async def set_bass(self, bass: int) -> None:
        """Set the bass level for the zone.

        Args:
            bass: Bass level from -10 through 10.

        Raises:
            RussoundError: If `bass` is outside the supported range.
        """
        if bass < -10 or bass > 10:
            raise RussoundError("Bass must be between -10 and 10")
        await self.client.set_variable(self.device_str, "bass", str(bass))

    async def set_treble(self, treble: int) -> None:
        """Set the treble level for the zone.

        Args:
            treble: Treble level from -10 through 10.

        Raises:
            RussoundError: If `treble` is outside the supported range.
        """
        if treble < -10 or treble > 10:
            raise RussoundError("Treble must be between -10 and 10")
        await self.client.set_variable(self.device_str, "treble", str(treble))

    async def set_balance(self, balance: int) -> None:
        """Set the left-right audio balance for the zone.

        Args:
            balance: Balance level from -10 through 10.

        Raises:
            RussoundError: If `balance` is outside the supported range.
        """
        if balance < -10 or balance > 10:
            raise RussoundError("Balance must be between -10 and 10")
        await self.client.set_variable(self.device_str, "balance", str(balance))

    async def set_turn_on_volume(self, turn_on_volume: int) -> None:
        """Set the volume used when the zone is turned on.

        Args:
            turn_on_volume: Turn-on volume from 0 through 50.

        Raises:
            RussoundError: If `turn_on_volume` is outside the supported range.
        """
        if turn_on_volume < 0 or turn_on_volume > 50:
            raise RussoundError("Turn on volume must be between 0 and 50")
        await self.client.set_variable(
            self.device_str, "turnOnVolume", str(turn_on_volume)
        )

    async def restore_preset(self, preset_id: int) -> None:
        """Restore a preset in the zone.

        Args:
            preset_id: Preset identifier from 1 through 36.

        Raises:
            RussoundError: If `preset_id` is outside the supported range.
        """
        if preset_id < 1 or preset_id > 36:
            raise RussoundError("Preset ID must be between 1 and 36")
        await self.send_event("RestorePreset", preset_id)

    async def set_party_mode(self, party_mode: PartyMode) -> None:
        """Set the party mode for the zone.

        Args:
            party_mode: Party mode to apply to the zone.
        """
        await self.send_event("PartyMode", party_mode.value)


@dataclass
class Controller:
    """Data class representing a Russound controller."""

    controller_id: int
    controller_type: str
    client: RussoundRIOClient
    device_str: str
    mac_address: Optional[str]
    firmware_version: Optional[str]
    zones: dict[int, ZoneControlSurface] = field(default_factory=dict)
