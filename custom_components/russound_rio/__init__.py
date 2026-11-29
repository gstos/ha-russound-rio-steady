"""The russound_rio component."""

import logging

from .aiorussound_steady import RussoundTcpConnectionHandler
from .aiorussound_steady.connection import (
    RussoundConnectionHandler,
    RussoundSerialConnectionHandler,
)
from .aiorussound_steady.rio import RussoundRIOClient
from .aiorussound_steady.rio.models import CallbackType

from homeassistant.config_entries import ConfigEntry
from homeassistant.const import CONF_DEVICE, CONF_HOST, CONF_PORT, CONF_TYPE, Platform
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import ConfigEntryNotReady
from homeassistant.helpers import device_registry as dr
from homeassistant.helpers.device_registry import CONNECTION_NETWORK_MAC

from .const import (
    CONF_BAUDRATE,
    CONF_HA_ONLY,
    DEFAULT_HA_ONLY,
    DOMAIN,
    STEADY_COMMAND_SPACING,
    STEADY_KEEPALIVE_INTERVAL,
    STEADY_REQUEST_TIMEOUT,
    STEADY_RESYNC_INTERVAL,
    RUSSOUND_RIO_EXCEPTIONS,
    TYPE_TCP,
)

PLATFORMS = [Platform.MEDIA_PLAYER, Platform.NUMBER, Platform.SELECT, Platform.SWITCH]

_LOGGER = logging.getLogger(__name__)

type RussoundConfigEntry = ConfigEntry[RussoundRIOClient]


async def async_setup_entry(hass: HomeAssistant, entry: RussoundConfigEntry) -> None:
    """Set up a config entry."""
    handler: RussoundConnectionHandler
    if entry.data[CONF_TYPE] == TYPE_TCP:
        host = entry.data[CONF_HOST]
        port = entry.data[CONF_PORT]
        handler = RussoundTcpConnectionHandler(host, port)
    else:
        device = entry.data[CONF_DEVICE]
        baudrate = entry.data[CONF_BAUDRATE]
        handler = RussoundSerialConnectionHandler(device, baudrate)
    client = RussoundRIOClient(
        handler,
        ha_only=entry.options.get(CONF_HA_ONLY, DEFAULT_HA_ONLY),
        request_timeout=STEADY_REQUEST_TIMEOUT,
        command_spacing=STEADY_COMMAND_SPACING,
        keepalive_interval=STEADY_KEEPALIVE_INTERVAL,
        resync_interval=STEADY_RESYNC_INTERVAL,
    )
    host = entry.data.get(CONF_HOST)
    port = entry.data.get(CONF_PORT)
    device = entry.data.get(CONF_DEVICE)
    baudrate = entry.data.get(CONF_BAUDRATE)

    async def _connection_update_callback(
        _client: RussoundRIOClient, _callback_type: CallbackType
    ) -> None:
        """Call when the device is notified of changes."""
        if _callback_type == CallbackType.CONNECTION:
            if _client.is_connected():
                _LOGGER.warning("Reconnected to device at %s", host or device)
            else:
                _LOGGER.warning("Disconnected from device at %s", host or device)

    await client.register_state_update_callbacks(_connection_update_callback)

    try:
        await client.connect()
        await client.load_zone_source_metadata()
    except RUSSOUND_RIO_EXCEPTIONS as err:
        raise ConfigEntryNotReady(
            translation_domain=DOMAIN,
            translation_key="entry_cannot_connect",
            translation_placeholders={
                "host": host or device,
                "port": port or baudrate,
            },
        ) from err
    entry.runtime_data = client

    device_registry = dr.async_get(hass)

    for controller_id, controller in client.controllers.items():
        _device_identifier = (
            controller.mac_address
            or f"{client.controllers[1].mac_address}-{controller_id}"
        )
        via_device_id: str | None = None
        configuration_url = None
        if controller_id != 1:
            assert client.controllers[1].mac_address
            via_device_id = dr.async_get_device_id_by_identifier(
                hass,
                (DOMAIN, client.controllers[1].mac_address),
                config_entry_id=entry.entry_id,
            )
        if isinstance(client.connection_handler, RussoundTcpConnectionHandler):
            configuration_url = f"http://{client.connection_handler.host}"
        device_info = dr.DeviceInfo(
            identifiers={(DOMAIN, _device_identifier)},
            manufacturer="Russound",
            name=controller.controller_type,
            model=controller.controller_type,
            sw_version=controller.firmware_version,
            via_device_id=via_device_id,
            configuration_url=configuration_url,
        )
        if controller_id == 1:
            assert controller.mac_address
            device_info.connections = {(CONNECTION_NETWORK_MAC, controller.mac_address)}
        device_registry.async_get_or_create_from_info(
            config_entry_id=entry.entry_id, device_info=device_info
        )

    await hass.config_entries.async_forward_entry_setups(entry, PLATFORMS)


async def async_unload_entry(hass: HomeAssistant, entry: RussoundConfigEntry) -> None:
    """Unload a config entry."""
    await hass.config_entries.async_unload_platforms_or_raise(entry, PLATFORMS)
    await entry.runtime_data.disconnect()


async def async_migrate_entry(
    hass: HomeAssistant, config_entry: RussoundConfigEntry
) -> None:
    """Migrate old entry."""

    if config_entry.version == 1:
        (
            hass.config_entries.async_update_entry(
                config_entry,
                data={
                    CONF_TYPE: TYPE_TCP,
                    **config_entry.data,
                },
                version=2,
            ),
        )

    _LOGGER.debug(
        "Migration to configuration version %s successful", config_entry.version
    )
