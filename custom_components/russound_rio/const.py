"""Constants used for Russound RIO."""

import asyncio

from .aiorussound_steady import CommandError, RussoundError

DOMAIN = "russound_rio"

RUSSOUND_MEDIA_TYPE_PRESET = "preset"

SELECT_SOURCE_DELAY = 0.5

RUSSOUND_RIO_EXCEPTIONS = (
    CommandError,
    RussoundError,
    # Any socket error (refused, host unreachable, reset, ...) means "not ready
    # yet": HA then retries setup on its own instead of giving up.
    OSError,
    TimeoutError,
    asyncio.CancelledError,
)

CONF_BAUDRATE = "baudrate"
CONF_ZONE_SOURCE_EXCLUSION = "zone_source_exclusion"
TYPE_TCP = "tcp"
TYPE_SERIAL = "serial"
DEFAULT_BAUDRATE = 19200
DEFAULT_PORT = 9621

# --- steady client settings ---------------------------------------------------
# Option CONF_HA_ONLY ("Home Assistant is the only controller"): no WATCH
# subscriptions; after each command the zone is read back, and a light resync
# runs every STEADY_RESYNC_INTERVAL s. Off by default (WATCH push updates), so
# changes made from keypads or the Russound app show up immediately.
CONF_HA_ONLY = "ha_only"
DEFAULT_HA_ONLY = False
STEADY_COMMAND_SPACING = 0.1  # s between commands to the controller
STEADY_REQUEST_TIMEOUT = 5.0  # s to wait for each reply
STEADY_KEEPALIVE_INTERVAL = 60  # s
STEADY_RESYNC_INTERVAL = 300  # s
