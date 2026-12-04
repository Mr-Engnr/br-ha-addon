# Changelog

## 0.3.6

- Check-ins: every 5 minutes the hub tells the portal when Home Assistant last heard from each linked sensor, even when
  its value did not change. A dry leak sensor or a closed valve now shows "Connected" instead of going grey after a few
  hours, and a meter whose values stop changing shows "No new readings from Home Assistant". Read only: nothing is
  stored as a reading and no service is called.

## 0.3.5

- Valve and switch commands: when Home Assistant does not answer the call within 10 seconds, the hub keeps watching
  the device for the whole 30 seconds. A device that moves is reported done. If nothing happened, the hub drops the
  stalled connection to Home Assistant, connects again, and the portal says "Try again".
- The hub pings Home Assistant every minute and connects again when there is no answer within 10 seconds.

## 0.3.4

- Identify (release-full-22): when a person presses Identify in the portal (Add device or Relink), the agent sends
  every sensor's state with the time Home Assistant last saw it change, then each change, for about three minutes.
  The portal then shows the device that was just triggered first. Read only: no readings stored, no service called.

## 0.3.3
- Manual valve and switch control from the portal (release-full-21), off unless the new option allow_commands is
  turned on. With it on, the agent asks the monitoring server for commands every few seconds over its own outbound
  HTTPS (no port is opened), runs only open / close (valve, cover) or on / off (switch) on the entity the portal names,
  never a command older than 60 seconds, waits up to 30 seconds for the entity to report its new state and sends that
  state back. Nothing runs by itself: every command is a person pressing Open or Close in the portal.
- The heartbeat says whether allow_commands is on; the state of each controlled entity is forwarded so the portal can
  show Open or Closed.

## 0.3.2
- New sensor found: each entity's current state goes with the inventory, and the live value of a new sensor that is
  not linked yet (the portal's "watch" list) is forwarded while it waits on the portal's New list. Those values are
  shown only, never kept as readings.
- The inventory is sent again about 20 seconds after Home Assistant's entity or device registry changes (a sensor or
  an integration added), so a new sensor shows up in the portal without restarting the add-on.
- The heartbeat carries the Home Assistant version, shown on the portal's site setup page.

## 0.3.1
- The add-on finds the Supervisor token by itself on Home Assistant OS (s6-overlay v3 keeps it in
  /run/s6/container_environment): no long-lived token needed with the default ha_url. ha_token stays as an optional
  override. The start log says which one is used ("auth: supervisor" or "auth: ha_token").
- WebSocket address: ws://supervisor/core/websocket through the Supervisor (any Home Assistant port: 8123, 80, 443);
  /api/websocket on a Home Assistant reached directly, with or without a port in ha_url.
- Sends the Home Assistant device registry (device, manufacturer, model, area) and each entity's device, device class
  and unit, for one-click linking in the portal. Older portals ignore it.

## 0.3.0
- First add-on packaging of the site agent (amd64 and aarch64). Options: server_url, site_credential, ha_url
  (default http://supervisor/core, no token needed), ha_token. Buffer in /data, kept across restarts and updates.
- The agent logs one line with its version and addresses at start (no secrets).
