"""Black Rock site agent.

Runs on the site's Protectli next to Home Assistant.
  HA WebSocket (local) --> agent --> HTTPS POST (outbound only) --> BR Portal
No ports are opened. The portal never connects in.

0.3.3: manual valve and switch control, only when the add-on option allow_commands is on (off by default). The agent
asks the portal for commands over the same outbound HTTPS every few seconds, runs only the six open / close / on / off
services on switch, valve and cover entities, never a command whose 60 s are up, reads the new state back for up to
30 s and reports it. It never starts anything by itself.

0.3.5: a service call Home Assistant does not answer within 10 s is not given up at once: the hub keeps watching the entity
for the whole 30 s read-back (a valve that moved is reported done), and if nothing happened it drops the stalled Home Assistant
connection and connects again, and says "Try again". A ping every 60 s finds a connection that stopped answering.

0.3.6: check-ins (BUG-293). A sensor that does not change (a dry leak sensor, a closed valve) sends no reading, so the
portal could not tell "steady" from "gone". Every few minutes (CHECKIN_SECONDS, 300) the agent reads every state from
Home Assistant and puts, for each linked entity, Home Assistant's last_reported (the integration gave a value, changed
or not) and last_changed on the next heartbeat ("seen"). Read only: no reading is stored from it. A Home Assistant
older than 2024.3 has no last_reported: last_updated is sent instead.

0.3.4: Identify. When a person presses Identify in the portal, the heartbeat (or the command poll) says how many seconds
are left; the agent then sends every entity's state with Home Assistant's last_changed, then each change, every 2 s,
until the window ends. Read only: states, never readings and never a service call.
"""
import asyncio
import itertools
import logging
import os
import random
import signal
import time
from datetime import datetime, timedelta, timezone

import aiohttp

from .buffer import Buffer
from .logsafe import install as install_log_redaction

VERSION = "0.3.6"
log = logging.getLogger("agent")

HA_URL = os.environ.get("HA_URL", "http://homeassistant.local:8123").rstrip("/")
HA_TOKEN = os.environ.get("HA_TOKEN", "")
# where HA_TOKEN came from, for the start line: "supervisor" (the add-on's own token, nothing to manage),
# "ha_token" (a long-lived token set by hand) or "env" (the plain Docker / compose install)
HA_AUTH = os.environ.get("HA_AUTH", "env")
PORTAL_URL = os.environ.get("PORTAL_URL", "").rstrip("/")
AGENT_TOKEN = os.environ.get("AGENT_TOKEN", "")
BUFFER_PATH = os.environ.get("BUFFER_PATH", "/data/agent_buffer.db")
FLUSH_S = float(os.environ.get("FLUSH_SECONDS", "5"))
HEARTBEAT_S = float(os.environ.get("HEARTBEAT_SECONDS", "60"))
BUFFER_MAX_MB = float(os.environ.get("BUFFER_MAX_MB", "200"))      # G7: cap on the buffer file
CLOCK_OFFSET_S = float(os.environ.get("CLOCK_OFFSET_S", "0"))       # dev/test only: pretend the hub clock is off
REGISTRY_REFRESH_S = 20.0             # 0.3.2: wait after an HA registry change before sending the inventory again
# 0.3.3: manual valve and switch control. Off unless the add-on option allow_commands is on.
ALLOW_COMMANDS = os.environ.get("ALLOW_COMMANDS", "false").strip().lower() == "true"
IDENTIFY_SEND_S = 2.0                 # 0.3.4: during Identify, changed states go out this often
IDENTIFY_HEARTBEAT_S = 5.0            # 0.3.4: and the heartbeat comes this often (the window's end or extension)
COMMAND_POLL_S = 3.0                  # the portal answers with its own poll_s (3 s with a controllable device, else 10 s)
READBACK_S = 30.0                     # how long to wait for the entity to report its new state (from the call)
CHECKIN_S = float(os.environ.get("CHECKIN_SECONDS", "300"))   # 0.3.6: linked entities' last_reported this often
HA_PING_S = 60.0                      # 0.3.5: ping Home Assistant this often while connected
HA_PONG_S = 10.0                      # and drop the connection when the pong does not come within this
CALL_TIMEOUT_S = 10.0                 # Home Assistant must answer the service call within this
# The only services ever called, per entity domain, and the state each must lead to.
SERVICES = {"switch": {"turn_on": "on", "turn_off": "off"},
            "valve": {"open_valve": "open", "close_valve": "closed"},
            "cover": {"open_cover": "open", "close_cover": "closed"}}
REJECTED = (400, 413, 422)          # the portal refused this batch for good: move it aside, send the next (G3)


def ws_url(ha_url: str) -> str:
    """Home Assistant's WebSocket address for its base URL. Through the Supervisor's proxy (http://supervisor/core) it
    is /core/websocket; a Home Assistant reached directly is /api/websocket on whatever port it is served (8123, 80
    with no port in the URL, 443 behind https)."""
    base = ha_url.rstrip("/")
    scheme, rest = base.split("://", 1) if "://" in base else ("http", base)
    ws = {"http": "ws", "https": "wss"}.get(scheme.lower(), scheme)
    path = "/websocket" if rest.rstrip("/").endswith("/core") and rest.split("/", 1)[0] == "supervisor" else "/api/websocket"
    return f"{ws}://{rest}{path}"


def inventory(states: list[dict], entity_reg: dict[str, dict], devices: dict[str, dict], areas: dict[str, str]):
    """(entities, devices) for the portal. Each entity carries its HA device; the device_class comes from the state's
    attributes, else from the entity registry (device_class set by the user, else the integration's). Devices: only
    the ones some reported entity belongs to, with the area's name (the device's area, else its first entity's)."""
    ents, used = [], {}
    for s in states:
        a, r = s.get("attributes", {}), entity_reg.get(s["entity_id"], {})
        dev = r.get("device_id")
        ents.append({
            "entity_id": s["entity_id"], "friendly_name": a.get("friendly_name"), "unit": a.get("unit_of_measurement"),
            "device_class": a.get("device_class") or r.get("device_class") or r.get("original_device_class"),
            "integration": r.get("platform"), "device_id": dev,
            "state": None if s.get("state") is None else str(s["state"])[:255],   # 0.3.2: the "New" list shows it
        })
        if dev and dev in devices and dev not in used:
            used[dev] = r.get("area_id")
    devs = []
    for dev, ent_area in used.items():
        d = devices[dev]
        devs.append({"device_id": dev, "name": d.get("name_by_user") or d.get("name"), "manufacturer": d.get("manufacturer"),
                     "model": d.get("model"), "area": areas.get(d.get("area_id") or ent_area or "")})
    return ents, devs


class Backoff:
    """Wait 5 s, then double up to 60 s, +/-20 % jitter so hubs do not all retry together; reset on success (G6).
    The cap stays well under the 3 min hub-offline rule, so a healthy hub is never shown offline after an outage."""
    def __init__(self, base: float = 5.0, cap: float = 60.0, jitter: float = 0.2, rand=random.random):
        self.base, self.cap, self.jitter, self.rand = base, cap, jitter, rand
        self.n = 0

    def next(self) -> float:
        wait = min(self.base * 2 ** self.n, self.cap)
        self.n += 1
        return wait * (1 + self.jitter * (2 * self.rand() - 1))

    def reset(self) -> None:
        self.n = 0


class Agent:
    def __init__(self, portal_url: str = PORTAL_URL, token: str = AGENT_TOKEN, buffer_path: str = BUFFER_PATH,
                 buffer_max_bytes: int | None = int(BUFFER_MAX_MB * 1024 * 1024), sleep=asyncio.sleep, rand=random.random,
                 allow_commands: bool = ALLOW_COMMANDS, readback_s: float = READBACK_S):
        self.portal_url = portal_url.rstrip("/")
        self.buffer = Buffer(buffer_path)
        self.buffer_max_bytes = buffer_max_bytes
        self.allow = self.buffer.load_allowlist()
        self.watch: set[str] = set()      # 0.3.2: new, unlinked sensors whose live value the portal shows (not stored)
        self.control: set[str] = set()    # 0.3.3: entities Open / Close moves; their state goes to the portal
        self.states: dict[str, str] = {}  # 0.3.3: the latest state of every HA entity (read back after a command)
        self.calls: dict[int, asyncio.Future] = {}   # 0.3.3: service calls waiting for Home Assistant's answer
        self.allow_commands, self.readback_s = allow_commands, readback_s
        self.call_timeout_s = CALL_TIMEOUT_S             # 0.3.5: tests shorten it
        self.ha_version: str | None = None
        self.inventory_ids: set[int] = set()
        self._registry_refresh: asyncio.Task | None = None
        self.queue: asyncio.Queue[dict] = asyncio.Queue()
        self.ws = None
        self.ids = itertools.count(1)
        self.snapshot_ids: set[int] = set()
        self.registry_ids: set[int] = set()
        self.device_ids: set[int] = set()
        self.area_ids: set[int] = set()
        self.entity_reg: dict[str, dict] = {}      # entity_id -> HA entity registry row (platform, device_id, ...)
        self.devices: dict[str, dict] = {}         # HA device id -> device registry row
        self.areas: dict[str, str] = {}            # HA area id -> name
        self.portal_headers = {"Authorization": f"Bearer {token}"}
        self.sleep = sleep
        # one backoff per loop, same policy; the sender's failures must not stretch the heartbeat's wait
        self.backoff, self.hb_backoff = Backoff(rand=rand), Backoff(rand=rand)
        self.dropped_since = 0            # batches dropped by the cap, not yet reported on a heartbeat
        self._auth_logged = -1e9
        # 0.3.4 Identify: until when (monotonic) every entity's state goes to the portal, and what waits to go
        self.identify_until = 0.0
        self.identify_out: dict[str, dict] = {}
        # 0.3.6 check-ins: the get_states asked for them, and the newest per entity waiting for the next heartbeat
        self.checkin_ids: set[int] = set()
        self.seen: dict[str, dict] = {}

    # ---------- portal side (outbound HTTPS) ----------
    async def post(self, session, path, payload):
        """One portal call, classified: ("ok", json) / ("auth", None) / ("rejected", text) / ("retry", why)."""
        try:
            async with session.post(f"{self.portal_url}{path}", json=payload, headers=self.portal_headers,
                                    timeout=aiohttp.ClientTimeout(total=15)) as r:
                if r.status == 401:
                    return "auth", None
                if r.status in REJECTED:
                    return "rejected", f"HTTP {r.status}: {(await r.text())[:500]}"
                if r.status >= 400:                  # 5xx, 429, ...: the portal's problem, try again later
                    return "retry", f"HTTP {r.status}"
                return "ok", await r.json()
        except (aiohttp.ClientError, asyncio.TimeoutError) as e:
            return "retry", str(e) or type(e).__name__

    def auth_problem(self):
        """401: a config problem, not data. Nothing is sent, the buffer is kept, and it is said loudly once a minute."""
        now = time.monotonic()
        if now - self._auth_logged >= 60:
            self._auth_logged = now
            log.error("portal rejected the agent token (401): nothing is sent until AGENT_TOKEN is fixed; "
                      "%d batches waiting in the buffer", self.buffer.count())

    async def heartbeat_once(self, session) -> float:
        """One heartbeat with the hub's clock and the batches dropped since the last one. Returns the wait before the next."""
        hub_time = datetime.now(timezone.utc) + timedelta(seconds=CLOCK_OFFSET_S)
        dropped = self.dropped_since
        seen = dict(self.seen)                    # 0.3.6: check-ins gathered since the last heartbeat
        payload = {"agent_version": VERSION, "hub_time": hub_time.isoformat(), "dropped_batches": dropped,
                   "ha_version": self.ha_version, "commands": self.allow_commands}
        if seen:
            payload["seen"] = list(seen.values())
        kind, res = await self.post(session, "/api/agent/v1/heartbeat", payload)
        if kind == "ok":
            self.dropped_since -= dropped         # reported; anything dropped meanwhile goes on the next one
            for eid, row in seen.items():         # sent; a newer check-in that came meanwhile stays for the next one
                if self.seen.get(eid) is row:
                    del self.seen[eid]
            self.hb_backoff.reset()
            new = set(res["entities"])
            added = new - self.allow
            self.allow = new
            self.buffer.save_allowlist(new)
            watch = set(res.get("watch") or [])        # an older portal sends none
            new_watch = watch - self.watch
            self.watch = watch
            control = set(res.get("control") or [])    # 0.3.3
            new_watch |= control - self.control
            self.control = control
            if added:
                log.info("newly linked entities: %s", sorted(added))
            if added or new_watch:
                await self.request_snapshot()   # send their current value right away
            await self.identify_window(res.get("identify"))
            return IDENTIFY_HEARTBEAT_S if self.identifying() else HEARTBEAT_S
        if kind == "auth":
            self.auth_problem()
            return HEARTBEAT_S
        if kind == "rejected":
            log.error("heartbeat rejected by the portal (%s): agent too old?", res[:200])
            return HEARTBEAT_S
        wait = self.hb_backoff.next()
        log.warning("heartbeat failed: %s (retry in %.0f s)", res, wait)
        return wait

    async def heartbeat_loop(self, session):
        while True:
            await self.sleep(await self.heartbeat_once(session))

    def enqueue(self):
        """Queue -> buffer (durable first), then keep the buffer under its cap."""
        batch = []
        while not self.queue.empty():
            batch.append(self.queue.get_nowait())
        if batch:
            self.buffer.add(batch)
            dropped = self.buffer.trim(self.buffer_max_bytes)
            if dropped:
                self.dropped_since += dropped
                log.warning("buffer over %.0f MB: dropped the %d oldest batches (newest kept), %d pending",
                            (self.buffer_max_bytes or 0) / 1048576, dropped, self.buffer.count())

    async def flush_once(self, session):
        """Send the oldest batches in order. A batch the portal refuses (4xx) moves aside; 401 stops sending
        and keeps everything; 5xx or no network keeps it and backs off (G3, G6)."""
        self.enqueue()
        for row_id, readings in self.buffer.oldest():
            kind, res = await self.post(session, "/api/agent/v1/readings", {"readings": readings})
            if kind == "ok":
                self.buffer.done(row_id)
                self.backoff.reset()
                if res.get("rejected"):
                    log.warning("portal rejected %d of %d readings in a batch: %s",
                                len(res["rejected"]), len(readings), res["rejected"][:3])
            elif kind == "rejected":
                self.buffer.reject(row_id, res)
                log.error("batch %d refused by the portal, moved to rejected (%d readings): %s", row_id, len(readings), res[:200])
            elif kind == "auth":
                self.auth_problem()
                return
            else:
                wait = self.backoff.next()
                log.info("portal unreachable (%s), %d batches buffered, retry in %.0f s", res, self.buffer.count(), wait)
                await self.sleep(wait)
                return

    async def sender_loop(self, session):
        while True:
            await self.sleep(FLUSH_S)
            await self.flush_once(session)

    # ---------- 0.3.4: Identify (which sensor did the technician just trigger?) ----------
    def identifying(self) -> bool:
        return time.monotonic() < self.identify_until

    async def identify_window(self, seconds) -> None:
        """The portal's Identify window (seconds left, from the heartbeat or the command poll). A new window sends
        every entity's state once (HA keeps last_changed, so a sensor triggered just before is still seen)."""
        try:
            left = float(seconds or 0)
        except (TypeError, ValueError):
            left = 0.0
        if left <= 0:
            self.identify_until = 0.0
            return
        starting = not self.identifying()
        self.identify_until = time.monotonic() + left
        if starting:
            log.info("identify: sending every sensor's state for %.0f s", left)
            await self.request_snapshot()

    async def identify_once(self, session) -> None:
        """Send the states gathered since the last call (one per entity, the newest). Kept for the next try on failure."""
        if not self.identify_out:
            return
        batch, self.identify_out = list(self.identify_out.values()), {}
        kind, res = await self.post(session, "/api/agent/v1/states", {"states": batch})
        if kind == "ok":
            await self.identify_window(res.get("identify"))
        elif kind == "retry":
            for s in batch:
                self.identify_out.setdefault(s["entity_id"], s)
        elif kind == "auth":
            self.auth_problem()

    async def identify_loop(self, session):
        while True:
            await self.sleep(IDENTIFY_SEND_S)
            await self.identify_once(session)

    # ---------- Home Assistant side (local WebSocket) ----------
    def offer(self, state: dict):
        self.states[state["entity_id"]] = state.get("state")       # 0.3.3: read back after a command
        if self.identifying() and state.get("last_changed"):        # 0.3.4: Identify sends every entity
            self.identify_out[state["entity_id"]] = {"entity_id": state["entity_id"], "state": state.get("state"),
                                                     "last_changed": state["last_changed"]}
        if state["entity_id"] in self.allow or state["entity_id"] in self.watch or state["entity_id"] in self.control:
            self.queue.put_nowait({
                "entity_id": state["entity_id"],
                "ts": state["last_changed"],
                "state": state["state"],
                "unit": state.get("attributes", {}).get("unit_of_measurement"),
            })

    # ---------- 0.3.6: check-ins (a steady sensor is still there) ----------
    def checkin(self, states: list[dict]) -> int:
        """From a get_states answer: each linked entity's last_reported (else last_updated) and last_changed, kept for the
        next heartbeat. Only linked and controlled entities; never a reading. Returns how many were kept."""
        n = 0
        for s in states:
            eid = s.get("entity_id")
            if eid not in self.allow and eid not in self.control:
                continue
            reported = s.get("last_reported") or s.get("last_updated") or s.get("last_changed")
            if not reported:
                continue
            self.seen[eid] = {"entity_id": eid, "reported_at": reported, "changed_at": s.get("last_changed"),
                              "state": None if s.get("state") is None else str(s["state"])[:64]}
            n += 1
        return n

    async def request_checkin(self):
        """Ask Home Assistant for every state; the answer becomes check-ins (see checkin)."""
        if self.ws is not None and not self.ws.closed and (self.allow or self.control):
            i = next(self.ids)
            self.checkin_ids.add(i)
            await self.ws.send_json({"id": i, "type": "get_states"})

    async def checkin_loop(self):
        while True:
            await self.sleep(CHECKIN_S)
            try:
                await self.request_checkin()
            except (aiohttp.ClientError, ConnectionError, RuntimeError) as e:
                log.info("check-in not asked (%s): Home Assistant connection is being replaced", e)

    async def request_snapshot(self, inventory: bool = False):
        """All current states. With inventory, the answer is also sent to the portal as the HA inventory."""
        if self.ws is not None and not self.ws.closed:
            i = next(self.ids)
            self.snapshot_ids.add(i)
            if inventory:
                self.inventory_ids.add(i)
            await self.ws.send_json({"id": i, "type": "get_states"})

    async def refresh_registries(self):
        """Areas, devices and entities again, then the states with the inventory (HA answers in order)."""
        if self.ws is None or self.ws.closed:
            return
        for ids, kind in ((self.area_ids, "config/area_registry/list"), (self.device_ids, "config/device_registry/list"),
                          (self.registry_ids, "config/entity_registry/list")):
            i = next(self.ids)
            ids.add(i)
            await self.ws.send_json({"id": i, "type": kind})

    def schedule_registry_refresh(self, delay: float = REGISTRY_REFRESH_S):
        """Several registry events in a row (a new integration adds many entities) give one refresh, after delay."""
        if self._registry_refresh is not None and not self._registry_refresh.done():
            return

        async def later():
            await self.sleep(delay)
            await self.refresh_registries()
        self._registry_refresh = asyncio.ensure_future(later())

    async def push_inventory(self, session, states):
        """Every entity HA has (with its device), then the HA devices those belong to (agent 0.3.1). A portal older
        than the device registry answers 404 on /devices: nothing breaks, the per-point Link keeps working."""
        items, devs = inventory(states, self.entity_reg, self.devices, self.areas)
        await self.post(session, "/api/agent/v1/entities", items)
        if devs:
            kind, res = await self.post(session, "/api/agent/v1/devices", devs)
            if kind != "ok":
                log.info("device registry not sent (%s): the portal may be older than agent %s", res or kind, VERSION)

    async def handle(self, session, data: dict):
        """One message from Home Assistant."""
        mid = data.get("id")
        if mid in self.calls:                          # 0.3.3: Home Assistant's answer to a service call
            fut = self.calls.pop(mid)
            if not fut.done():
                fut.set_result(data)
            return
        if data.get("type") == "event":
            if data["event"].get("event_type") in ("entity_registry_updated", "device_registry_updated"):
                self.schedule_registry_refresh()      # a sensor was added in HA: the portal's "New" list learns of it
                return
            new = data["event"]["data"].get("new_state")
            if new:
                self.offer(new)
        elif mid in self.area_ids:
            self.area_ids.discard(mid)
            if data.get("success"):
                self.areas = {a["area_id"]: a.get("name") for a in data["result"]}
        elif mid in self.device_ids:
            self.device_ids.discard(mid)
            if data.get("success"):
                self.devices = {d["id"]: d for d in data["result"] if d.get("entry_type") != "service"}
        elif mid in self.registry_ids:
            self.registry_ids.discard(mid)
            if data.get("success"):
                self.entity_reg = {e["entity_id"]: e for e in data["result"]}
            await self.request_snapshot(inventory=True)   # the registries are in (HA answers in order): states next
        elif mid in self.checkin_ids:              # 0.3.6: check-ins only, nothing offered as a reading
            self.checkin_ids.discard(mid)
            if data.get("success"):
                self.checkin(data["result"])
        elif mid in self.snapshot_ids and data.get("success"):
            self.snapshot_ids.discard(mid)
            states = data["result"]
            if mid in self.inventory_ids:
                self.inventory_ids.discard(mid)
                await self.push_inventory(session, states)
            for s in states:
                self.offer(s)

    async def ha_loop(self, session, ha_url: str | None = None, ha_token: str | None = None):
        backoff = 1
        url = ws_url(ha_url or HA_URL)
        token = HA_TOKEN if ha_token is None else ha_token
        while True:
            try:
                async with session.ws_connect(url, heartbeat=30) as ws:
                    if (await ws.receive_json())["type"] != "auth_required":
                        raise RuntimeError("unexpected HA greeting")
                    await ws.send_json({"type": "auth", "access_token": token})
                    auth = await ws.receive_json()
                    if auth["type"] != "auth_ok":
                        log.error("HA rejected the token (%s): %s", HA_AUTH, auth.get("message"))
                        await self.sleep(60)
                        continue
                    log.info("connected to Home Assistant %s at %s (auth: %s)", auth.get("ha_version"), url,
                             {"supervisor": "Supervisor token, no long-lived token needed",
                              "ha_token": "long-lived token from the ha_token option"}.get(HA_AUTH, "HA_TOKEN"))
                    self.ws, backoff = ws, 1

                    self.ha_version = auth.get("ha_version")
                    # areas, devices, entities, in that order (HA answers in order), then the states snapshot
                    await self.refresh_registries()
                    await ws.send_json({"id": next(self.ids), "type": "subscribe_events",
                                        "event_type": "state_changed"})
                    for ev in ("entity_registry_updated", "device_registry_updated"):    # 0.3.2: sensors added later
                        await ws.send_json({"id": next(self.ids), "type": "subscribe_events", "event_type": ev})

                    pinger = asyncio.ensure_future(self.ha_ping_loop(ws))     # 0.3.5: find a stalled connection
                    try:
                        async for msg in ws:
                            if msg.type != aiohttp.WSMsgType.TEXT:
                                continue
                            await self.handle(session, msg.json())
                    finally:
                        pinger.cancel()
            except (aiohttp.ClientError, asyncio.TimeoutError, RuntimeError, KeyError) as e:
                log.warning("HA connection lost: %s (retry in %ss)", e, backoff)
            self.ws = None
            await self.sleep(backoff)
            backoff = min(backoff * 2, 60)

    async def ha_ping_loop(self, ws, every: float = HA_PING_S, wait: float = HA_PONG_S):
        """0.3.5: Home Assistant's own ping, every minute. No pong in 10 s: the connection is stalled (the socket is open
        but nothing answers), so close it and let ha_loop connect again."""
        while not ws.closed:
            await asyncio.sleep(every)
            i = next(self.ids)
            fut = asyncio.get_event_loop().create_future()
            self.calls[i] = fut
            try:
                await ws.send_json({"id": i, "type": "ping"})
                await asyncio.wait_for(fut, wait)
            except (asyncio.TimeoutError, aiohttp.ClientError, RuntimeError, ConnectionError):
                await self.reconnect_ha("Home Assistant did not answer a ping")
                return
            finally:
                self.calls.pop(i, None)

    async def reconnect_ha(self, why: str):
        """0.3.5: close the Home Assistant connection; ha_loop connects again by itself (its usual backoff)."""
        ws = self.ws
        log.warning("%s: reconnecting to Home Assistant", why)
        if ws is not None and not ws.closed:
            try:
                await ws.close()
            except Exception:      # noqa: BLE001 (a broken socket may fail to close; it is dropped either way)
                pass

    # ---------- 0.3.3: manual valve and switch control (asked for, never started here) ----------
    async def commands_once(self, session) -> float:
        """Ask the portal for commands, run each, and return the wait before asking again."""
        kind, res = await self.post(session, "/api/agent/v1/commands/next", {"agent_version": VERSION})
        if kind == "ok":
            await self.identify_window(res.get("identify"))          # 0.3.4: Identify reaches a polling hub sooner
            for c in res.get("commands") or []:
                await self.run_command(session, c)
            return float(res.get("poll_s") or COMMAND_POLL_S)
        if kind == "auth":
            self.auth_problem()
            return 60.0
        return 30.0                    # portal away, or older than api 1.12 (no commands route): ask again later

    async def command_loop(self, session):
        if not self.allow_commands:
            log.info("commands from the portal are off on this hub (allow_commands is off): read only")
            return
        log.info("commands from the portal are allowed on this hub (allow_commands is on)")
        while True:
            await self.sleep(await self.commands_once(session))

    def check_command(self, c: dict) -> str | None:
        """Why this command must not run, or None. Only the six services of SERVICES, on an entity of their own domain,
        leading to the state the portal expects."""
        domain, _, svc = str(c.get("service", "")).partition(".")
        entity = str(c.get("entity_id", ""))
        if SERVICES.get(domain, {}).get(svc) is None or entity.split(".", 1)[0] != domain:
            return f"refused by the hub: {c.get('service')} on {entity} is not an open, close, on or off service"
        if SERVICES[domain][svc] != c.get("expect_state"):
            return "refused by the hub: the expected state does not match the service"
        return None

    async def call_service(self, domain: str, service: str, entity: str) -> dict:
        """One Home Assistant service call over the WebSocket; HA's answer (success true or false)."""
        i = next(self.ids)
        fut = asyncio.get_event_loop().create_future()
        self.calls[i] = fut
        await self.ws.send_json({"id": i, "type": "call_service", "domain": domain, "service": service,
                                 "target": {"entity_id": entity}})
        try:
            return await asyncio.wait_for(fut, self.call_timeout_s)
        finally:
            self.calls.pop(i, None)

    async def run_command(self, session, c: dict):
        """Run one command and report what the entity reads after it. Never a late one: the portal gives the seconds
        left, and a command whose time is up here is reported as not run."""
        deadline = time.monotonic() + float(c.get("seconds_left") or 0)
        cid, entity, expect = c.get("id"), str(c.get("entity_id", "")), c.get("expect_state")

        async def report(ok: bool, error: str | None = None):
            state = self.states.get(entity)
            await self.post(session, f"/api/agent/v1/commands/{cid}/result", {"ok": ok, "state": state, "error": error})
            log.info("command %s: %s, %s reads %s", cid, "done" if ok else f"failed ({error})", entity, state)

        why = self.check_command(c)
        if why:
            log.error("command %s %s", cid, why)
            return await report(False, why)
        if time.monotonic() >= deadline:
            return await report(False, "its 60 seconds were up before the hub could run it: not run")
        if self.ws is None or self.ws.closed:
            return await report(False, "Home Assistant is not connected to the hub: not run")
        domain, _, svc = c["service"].partition(".")
        log.info("command %s: calling %s on %s (pressed in the portal)", cid, c["service"], entity)
        end = time.monotonic() + self.readback_s          # 0.3.5: the whole watch counts from the call
        answered = True
        try:
            ans = await self.call_service(domain, svc, entity)
        except asyncio.TimeoutError:
            # 0.3.5: no answer in 10 s is not a failure yet: a slow Z-Wave device can still move. Keep watching.
            answered, ans = False, {"success": True}
            log.warning("command %s: Home Assistant did not answer the call in %.0f s; watching %s until %.0f s",
                        cid, self.call_timeout_s, entity, self.readback_s)
        if not ans.get("success"):
            return await report(False, f"Home Assistant refused it: {(ans.get('error') or {}).get('message') or 'no reason given'}")
        while self.states.get(entity) != expect and time.monotonic() < end:
            await asyncio.sleep(0.25)
        ok = self.states.get(entity) == expect
        if ok:
            return await report(True, None)
        if not answered:
            # it never answered and nothing moved: the connection to Home Assistant is stalled. Connect again.
            await self.reconnect_ha(f"command {cid}: no answer and no change in {self.readback_s:.0f} s")
            return await report(False, f"Home Assistant did not answer in {self.readback_s:.0f} s and the device did not move. "
                                       "The hub has reconnected to Home Assistant. Try again.")
        await report(False, f"it still reads {self.states.get(entity)} after {self.readback_s:.0f} s")

    async def clock_offset_warning_loop(self):
        """CLOCK_OFFSET_S fakes a wrong hub clock for tests; on a real site it would hide the truth."""
        while CLOCK_OFFSET_S:
            log.warning("CLOCK_OFFSET_S is set (%g s). Test-only setting. Remove it on real sites.", CLOCK_OFFSET_S)
            await self.sleep(600)

    async def run(self):
        # one line at start so a support call can read the setup from the log: addresses only, never the tokens
        log.info("agent %s starting: Home Assistant %s (auth: %s), portal %s, buffer %s (%d batches waiting), heartbeat every %.0f s, "
                 "commands %s", VERSION, HA_URL, HA_AUTH, self.portal_url or "(PORTAL_URL not set)", self.buffer.path,
                 self.buffer.count(), HEARTBEAT_S, "allowed" if self.allow_commands else "off")
        if not self.portal_url or not self.portal_headers["Authorization"].removeprefix("Bearer ").strip():
            log.error("PORTAL_URL or AGENT_TOKEN is empty: nothing can be sent until both are set")
        async with aiohttp.ClientSession() as session:
            await asyncio.gather(self.heartbeat_loop(session), self.sender_loop(session),
                                 self.ha_loop(session), self.clock_offset_warning_loop(), self.command_loop(session),
                                 self.identify_loop(session), self.checkin_loop())


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    install_log_redaction()     # no tokens, passwords or email addresses in the log
    loop = asyncio.new_event_loop()
    task = loop.create_task(Agent().run())
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, task.cancel)
        except NotImplementedError:   # Windows: no loop signal handlers, Ctrl+C raises KeyboardInterrupt instead
            break
    try:
        loop.run_until_complete(task)
    except (asyncio.CancelledError, KeyboardInterrupt):
        log.info("agent stopped")


if __name__ == "__main__":
    main()
