# Russound RIO (Steady)

A drop-in replacement for Home Assistant's built-in **Russound RIO** integration,
made for controllers that answer slowly or drop the odd reply, such as the
**MCA-C3 / MCA-C5**, and for links through RS-232 or a serial-to-network bridge.

With the built-in integration on such a setup, rooms disappear after a hiccup and
only come back once you delete and re-add the integration. This version keeps
every zone, reconnects without help and resyncs itself.

It replaces the built-in integration (same `russound_rio` domain), so existing
entries, entities and automations keep working.

## What it changes

The built-in integration uses the [aiorussound](https://github.com/noahhusby/aiorussound)
library. This component bundles a modified copy of aiorussound 5.0.2 with these changes:

| Built-in (aiorussound 5.0.2) | Steady |
|---|---|
| Replies are matched to requests in order, so one lost or stray line shifts every answer after it | One request at a time; each reply is checked against the key it answers; a timeout per request; a short gap between commands |
| Zone discovery stops at the first error, so the remaining rooms vanish | Each zone is retried and skipped on failure; zones and sources already found are never forgotten |
| A reconnect replaces the controller with an empty one, so all zones are lost | The controller is updated in place and the zones stay |
| After a reconnect nothing is re-subscribed and entities stay unavailable | Every reconnect restores the session (WATCH subscriptions or a resync) and marks entities available again |
| On disconnect the socket stays open | The socket is closed, so single-client serial bridges free their slot |
| A controller reboot behind a serial bridge (the link stays up) goes unnoticed: stale state, no more push updates | A missed keepalive or a resync that finds unexplained changes rebuilds the session; a light resync runs every 5 minutes in both modes |

### Option: "Home Assistant is the only controller"

Settings → Devices & services → Russound RIO → **Configure**.

- **Off (default):** WATCH push updates, as in the built-in integration. Changes
  made from keypads or the Russound app show up immediately. A light resync every
  5 minutes checks that the push updates are still flowing.
- **On:** for setups where nothing else changes the amplifier. No WATCH
  subscriptions, so the controller has much less to send. Each command is followed
  by a readback of that zone, and a light resync (power, volume, mute, source)
  runs every 5 minutes. This mode is gentler on slow controllers.

## Install

### HACS

1. HACS → ⋮ → **Custom repositories** → add `https://github.com/gstos/ha-russound-rio-steady`
   with type **Integration**.
2. Install **Russound RIO (Steady)** and restart Home Assistant.
3. If Russound RIO is not set up yet, add it from Settings → Devices & services.

### Manual

Copy `custom_components/russound_rio` into your Home Assistant
`config/custom_components/` folder and restart.

After a restart, the log shows the usual warning that a custom integration is
in use. To go back to the built-in integration, remove the component (or the
folder) and restart.

## Connection notes

- **Network:** the controller's RIO port (TCP 9621).
- **RS-232:** 19200 8N1, either through a USB adapter (type "serial") or a
  serial-to-network bridge (type "TCP", with the bridge's address and data port;
  for a Global Caché iTach IP2SL that is port 4999). Set the bridge to the same
  baud rate as the controller.
- Some controllers lock up after a while and stop answering on every port. No
  software can fix that; a power cycle can. A smart plug with an automation
  ("Russound entities unavailable for 5 minutes → power cycle") handles it.

## Compatibility

- Built from the Home Assistant **2026.11.3** version of the integration. Later
  Home Assistant releases may change the built-in integration; this one stays as
  it is until it is updated here.
- Tested with an MCA-C5 (firmware 07.04.00, RIO 01.08.00) over RS-232 through a
  Global Caché iTach IP2SL. Other RIO controllers should work; reports are welcome.

## Tests

`tests/` runs the client against a simulated RIO controller, in both modes and
with 5 % of replies dropped and 5 % stray error lines:

```sh
pip install pytest mashumaro orjson serialx
python -m pytest tests
```

## Credits and licence

Based on the Home Assistant `russound_rio` integration (Apache-2.0, Home Assistant
contributors) and [aiorussound](https://github.com/noahhusby/aiorussound) by Noah
Husby (MIT). See [NOTICE](NOTICE). This project is under the Apache License 2.0;
the bundled `aiorussound_steady` keeps its MIT licence.

Not affiliated with Russound or the Home Assistant project.
