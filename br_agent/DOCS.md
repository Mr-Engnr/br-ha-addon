# Black Rock site agent

## What it does
It listens to this Home Assistant for state changes and sends the readings of the entities Black Rock has linked
to devices to the monitoring server, over HTTPS, outbound only. Nothing connects into the building. It never calls a
service or changes a state in Home Assistant, unless `allow_commands` is on (below). If the internet drops, readings are kept on the box (up to 200 MB) and
sent in order when it is back. Every minute it sends a heartbeat; the server shows the building as "Hub offline"
when three minutes pass without one.

## Settings
| Option | Value |
|---|---|
| Server address (`server_url`) | `https://` and the server name only, as given by Black Rock Electric. No path at the end. |
| Site credential (`site_credential`) | The building's agent token from Black Rock Electric. Paste it exactly; it cannot be shown again, so ask for a new one if it is lost. |
| Home Assistant address (`ha_url`) | Leave `http://supervisor/core`. The add-on then talks to this Home Assistant through the Supervisor and needs no token, whatever port Home Assistant is served on (8123, 80, 443). |
| Home Assistant token (`ha_token`) | Leave empty unless `ha_url` was changed; then a long-lived access token of a Home Assistant user (Profile, Security, Long-lived access tokens). |
| Allow open and close from the portal (`allow_commands`) | Off by default. Turn on only for a building where Black Rock should be able to open or close a valve or switch from the portal (0.3.3). The agent then asks the server for commands every few seconds, over the same outbound connection, and calls only open, close, on or off on the entity the portal names. A command older than 60 seconds is never run. Turning it off stops all commands at once. |

## Checking it works
Open the add-on's **Log** tab. Within a minute you should see `connected to Home Assistant <version> at
ws://supervisor/core/websocket (auth: Supervisor token, no long-lived token needed)` and no `portal rejected the agent
token` line. The first line of the log says `auth: supervisor` (no token to keep) or `auth: ha_token` (the long-lived
token from the Configuration tab is in use). Black Rock sees the building as "Hub ok" on their Overview within a minute.

| Log line | Meaning |
|---|---|
| `portal rejected the agent token (401)` | The site credential is mistyped or was revoked. Nothing is sent until it is fixed; readings are kept. |
| `HA rejected the token` | `ha_token` is wrong (only when `ha_url` was changed). |
| `FATAL: ha_url is …, which the Supervisor token cannot open` | `ha_url` was changed without an `ha_token`: set it back to `http://supervisor/core`. |
| `device registry not sent` | The Black Rock server is older than this add-on: readings work; one-click linking waits for the server update. |
| `portal unreachable (...), N batches buffered` | No internet, or the server address is wrong. Readings are kept and sent later. |
| `commands from the portal are allowed on this hub` | `allow_commands` is on: Open and Close in the portal can reach this building. |
| `command 12: calling switch.turn_off on switch.x (pressed in the portal)` | A person pressed Close; the next line says `done` or `failed` with what the entity reads. |
| `heartbeat failed` | Same as above, for the heartbeat. Goes away on its own when the connection is back. |

## Updating
Install the new version from the add-on store (or copy the new folder over the old one and press **Rebuild**). The
buffer and the settings are kept.
