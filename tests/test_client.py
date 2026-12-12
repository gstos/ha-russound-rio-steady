"""Client tests against the simulated controller (no Home Assistant needed)."""

from __future__ import annotations

import asyncio
import importlib.util
import pathlib
import sys
import time

import pytest

from fake_rio import FakeRio

# Load the vendored library by path. Putting the component folder on sys.path
# would let its select.py shadow the standard library module.
_PKG = pathlib.Path(__file__).parents[1] / "custom_components/russound_rio/aiorussound_steady"
_spec = importlib.util.spec_from_file_location(
    "aiorussound_steady", _PKG / "__init__.py", submodule_search_locations=[str(_PKG)]
)
lib = importlib.util.module_from_spec(_spec)
sys.modules["aiorussound_steady"] = lib
_spec.loader.exec_module(lib)
from aiorussound_steady.rio import RussoundRIOClient  # noqa: E402
from aiorussound_steady.rio.models import CallbackType  # noqa: E402


def make_client(port: int, ha_only: bool) -> RussoundRIOClient:
    client = RussoundRIOClient(
        lib.RussoundTcpConnectionHandler("127.0.0.1", port),
        ha_only=ha_only,
        request_timeout=1,
        command_spacing=0,
        keepalive_interval=1,
        resync_interval=2,
        readback_delay=0.1,
    )
    client.events = []

    async def on_update(c, kind):
        client.events.append((kind, c.is_connected()))

    client._test_cb = on_update
    return client


async def wait_for(predicate, timeout: float = 10, what: str = "condition") -> None:
    end = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > end:
            raise AssertionError(f"timed out waiting for {what}")
        await asyncio.sleep(0.05)


async def setup(fake: FakeRio, ha_only: bool) -> RussoundRIOClient:
    await fake.start()
    client = make_client(fake.port, ha_only)
    await client.register_state_update_callbacks(client._test_cb)
    await client.connect()
    await client.load_zone_source_metadata()
    return client


def zones(client: RussoundRIOClient):
    return client.controllers[1].zones


async def cut_and_wait(fake: FakeRio, client: RussoundRIOClient) -> None:
    n = len(client.events)
    fake.cut()
    await wait_for(
        lambda: any(k == CallbackType.CONNECTION and up for k, up in client.events[n:]),
        what="reconnect",
    )


def run(coro):
    asyncio.run(asyncio.wait_for(coro, 120))


@pytest.mark.parametrize("ha_only", [False, True], ids=["watch", "ha_only"])
def test_setup_finds_everything(ha_only: bool) -> None:
    async def body():
        fake = FakeRio()
        client = await setup(fake, ha_only)
        try:
            assert sorted(zones(client)) == [1, 2, 3]
            assert [z.name for z in zones(client).values()] == ["Zone 1", "Zone 2", "Zone 3"]
            assert sorted(client.sources) == [1, 2]
            assert all(sorted(z.enabled_sources) == [1, 2] for z in zones(client).values())
            if ha_only:
                assert fake.watch_count() == 0
                assert not any(c.startswith("WATCH") for c in fake.commands)
            else:
                assert fake.watch_count() == 1 + 2 + 3  # System + sources + zones
        finally:
            await client.disconnect()
            await fake.stop()

    run(body())


def test_watch_mode_push_and_resubscribe() -> None:
    async def body():
        fake = FakeRio()
        client = await setup(fake, ha_only=False)
        try:
            fake.external_change("C[1].Z[2]", "volume", "33")
            await wait_for(lambda: zones(client)[2].volume == 33, what="push update")

            await cut_and_wait(fake, client)
            assert sorted(zones(client)) == [1, 2, 3]
            await wait_for(lambda: fake.watch_count() == 6, what="re-subscribe")

            fake.external_change("C[1].Z[3]", "status", "ON")
            await wait_for(lambda: zones(client)[3].status is True, what="push after reconnect")
        finally:
            await client.disconnect()
            await fake.stop()

    run(body())


def test_ha_only_readback_and_resync() -> None:
    async def body():
        fake = FakeRio()
        client = await setup(fake, ha_only=True)
        try:
            await zones(client)[1].set_volume("25")
            await wait_for(lambda: zones(client)[1].volume == 25, what="readback")

            # A change made elsewhere is picked up by the periodic resync.
            fake.external_change("C[1].Z[2]", "volume", "40")
            await wait_for(lambda: zones(client)[2].volume == 40, timeout=8, what="resync")

            await cut_and_wait(fake, client)
            assert sorted(zones(client)) == [1, 2, 3]
            await zones(client)[3].zone_on()
            await wait_for(lambda: zones(client)[3].status is True, what="readback after reconnect")
        finally:
            await client.disconnect()
            await fake.stop()

    run(body())


@pytest.mark.parametrize("ha_only", [False, True], ids=["watch", "ha_only"])
def test_noisy_controller_keeps_all_zones(ha_only: bool) -> None:
    """5 % of replies lost and 5 % stray error lines: setup still finds every
    zone, and a reconnect never forgets one."""

    async def body():
        fake = FakeRio(drop=0.05, junk=0.05)
        client = await setup(fake, ha_only)
        try:
            assert sorted(zones(client)) == [1, 2, 3]
            assert sorted(client.sources) == [1, 2]
            for _ in range(2):
                await cut_and_wait(fake, client)
                assert sorted(zones(client)) == [1, 2, 3]
        finally:
            await client.disconnect()
            await fake.stop()

    run(body())


def test_unreachable_controller_raises_os_error() -> None:
    """Setup against a dead bridge must fail with an OSError/TimeoutError, which
    the integration maps to ConfigEntryNotReady (HA then retries by itself)."""

    async def body():
        server = await asyncio.start_server(lambda r, w: None, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        server.close()
        await server.wait_closed()
        client = make_client(port, ha_only=False)
        try:
            with pytest.raises((OSError, TimeoutError)):
                await client.connect()
        finally:
            await client.disconnect()

    run(body())


async def reboot_and_check(fake: FakeRio, client: RussoundRIOClient, silence: float) -> None:
    """The controller reboots while the link stays up: zone 3 was on, comes back
    off, and (in WATCH mode) push updates must work again."""
    fake.external_change("C[1].Z[3]", "status", "ON")
    await wait_for(lambda: zones(client)[3].status is True, what="zone 3 on")
    connections = sum(1 for k, _ in client.events if k == CallbackType.CONNECTION)

    fake.reboot(silence=silence)
    await wait_for(lambda: zones(client)[3].status is False, timeout=15, what="state after reboot")
    if not client.ha_only:
        await wait_for(lambda: fake.watch_count() == 6, what="re-subscribe after reboot")
        fake.external_change("C[1].Z[2]", "volume", "37")
        await wait_for(lambda: zones(client)[2].volume == 37, what="push after reboot")
    # Recovered on the live link, without a reconnect.
    assert sum(1 for k, _ in client.events if k == CallbackType.CONNECTION) == connections


@pytest.mark.parametrize("ha_only", [False, True], ids=["watch", "ha_only"])
def test_reboot_with_missed_keepalive(ha_only: bool) -> None:
    async def body():
        fake = FakeRio()
        client = await setup(fake, ha_only)
        try:
            await reboot_and_check(fake, client, silence=1.6)
        finally:
            await client.disconnect()
            await fake.stop()

    run(body())


def test_watch_reboot_without_missed_keepalive() -> None:
    """A reboot fast enough to miss no keepalive is caught by the periodic resync."""

    async def body():
        fake = FakeRio()
        client = await setup(fake, ha_only=False)
        try:
            await reboot_and_check(fake, client, silence=0)
        finally:
            await client.disconnect()
            await fake.stop()

    run(body())
