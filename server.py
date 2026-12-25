"""Development signalling server for a browser LAN file-transfer proof of concept.

Only room presence and tightly-scoped WebRTC signalling are relayed here.
File metadata and bytes travel only on the WebRTC data channel.
"""
from __future__ import annotations

import asyncio
import ipaddress
import json
import os
import re
import secrets
import time
from collections import defaultdict, deque
from dataclasses import dataclass, field
from pathlib import Path

from aiohttp import WSMsgType, web

ROOT = Path(__file__).resolve().parent
CODE_RE = re.compile(r"^[A-Z0-9]{4,16}$")
# The ICE candidate type is the token after the address and port, not
# any later appearance of "typ host" in attacker-controlled extensions.
HOST_CANDIDATE_RE = re.compile(
    r"\Acandidate:\S+[ \t]+\d+[ \t]+\S+[ \t]+\d+[ \t]+\S+[ \t]+\d+"
    r"[ \t]+typ[ \t]+host(?=[ \t]|\Z)"
)
MAX_ONLINE_MEMBERS = 10
MAX_OFFLINE_MEMBERS = 100  # keep recent resumable sessions, bound long-lived room history
MAX_MESSAGE_BYTES = 65536
SUGGEST_RATE_LIMIT = 60  # per client IP per rolling minute; not an anti-guessing control
WS_UPGRADE_RATE_LIMIT = 60  # per client IP per minute, before WebSocket upgrade
WS_ENTRY_TIMEOUT_SECONDS = 20  # close idle sockets that never enter a room
JOIN_RATE_LIMIT = 15  # admitted room operations per IP per rolling minute
WS_MESSAGE_RATE_LIMIT = 120  # per connection per rolling minute
IP_MESSAGE_RATE_LIMIT = WS_MESSAGE_RATE_LIMIT * MAX_ONLINE_MEMBERS  # shared NAT budget
# Per-process ceilings protect the shared signalling service without changing
# its room protocol or reducing the existing shared-NAT allowances.
MAX_ACTIVE_WEBSOCKETS = 128
MAX_PENDING_WEBSOCKETS = 32
MAX_ACTIVE_ROOMS = 64
MAX_RATE_KEYS = 1024  # per rate map; never evict a live counter to admit a new key


def client_rate_key(request):
    # Render's trusted Cloudflare ingress overwrites CF-Connecting-IP.
    # Do not trust X-Forwarded-For, whose caller-provided entries are spoofable.
    # Local/direct servers must ignore all proxy headers.
    if request.app["trust_render_proxy"]:
        candidate = request.headers.get("CF-Connecting-IP", "").strip()
        if candidate:
            try:
                return str(ipaddress.ip_address(candidate))
            except ValueError:
                pass
    return request.remote or "unknown"


@dataclass
class Member:
    id: str
    token: str
    name: str
    ws: web.WebSocketResponse | None = None
    generation: str = field(default_factory=lambda: secrets.token_urlsafe(8))
    offline_since: float | None = None


@dataclass
class Room:
    code: str
    created_at: float
    members: dict[str, Member] = field(default_factory=dict)

    def online(self):
        return [member for member in self.members.values() if member.ws is not None and not member.ws.closed]


class RoomRegistry:
    def __init__(self, clock=time.monotonic, max_rooms=MAX_ACTIVE_ROOMS):
        self.rooms: dict[str, Room] = {}
        self.clock = clock
        self.max_rooms = max_rooms

    def validate_code(self, code):
        if not isinstance(code, str):
            raise ValueError("房间码必须是 4–16 位字母或数字")
        code = code.strip().upper()
        if not CODE_RE.fullmatch(code):
            raise ValueError("房间码必须是 4–16 位字母或数字")
        return code

    def sweep(self):
        for code, room in list(self.rooms.items()):
            if not room.online():
                del self.rooms[code]

    def suggest_code(self):
        self.sweep()
        # Avoid allocating the entire 10,000-code space on each public GET.
        # Rejection sampling still chooses uniformly among unused codes.
        for _ in range(64):
            code = f"{secrets.randbelow(10000):04d}"
            if code not in self.rooms:
                return code
        # If nearly all codes are busy, fall back to the complete free set.
        available = [f"{n:04d}" for n in range(10000) if f"{n:04d}" not in self.rooms]
        if not available:
            raise ValueError("四位随机码已用完")
        return secrets.choice(available)

    def enter(self, code, name, ws, id_=None, token=None):
        """Use the code as the room key: first entrant creates, others join.

        Existing member identity is resumed when a valid session token is sent.
        No empty room is left behind if the name or capacity check fails.
        """
        self.sweep()
        code = self.validate_code(code)
        room = self.rooms.get(code)
        if room is not None and isinstance(id_, str) and isinstance(token, str):
            try:
                resumed_room, member = self.resume(code, id_, token, ws)
                return resumed_room, member, False
            except ValueError:
                pass  # Re-enter without the old identity; entry needs no approval.
        created = room is None
        if created:
            if len(self.rooms) >= self.max_rooms:
                raise ValueError("房间操作过于频繁")
            room = Room(code=code, created_at=self.clock())
        member = self.add_member(room, name, ws)
        if created:
            self.rooms[code] = room
        return room, member, created

    def add_member(self, room, name, ws):
        if len(room.online()) >= MAX_ONLINE_MEMBERS:
            raise ValueError("房间在线设备已达到上限")
        if not isinstance(name, str) or not 1 <= len(name.strip()) <= 40:
            raise ValueError("设备名称长度应为 1–40 字符")
        member = Member(id=secrets.token_urlsafe(12), token=secrets.token_urlsafe(32), name=name.strip(), ws=ws)
        room.members[member.id] = member
        return member

    def resume(self, code, id_, token, ws):
        self.sweep()
        room = self.rooms.get(self.validate_code(code))
        if room is None:
            raise ValueError("房间已关闭")
        member = room.members.get(id_)
        if member is None or not isinstance(token, str) or not secrets.compare_digest(member.token, token):
            raise ValueError("会话无法恢复")
        # An authenticated refresh replaces its old socket instead of creating
        # a duplicate device. Count a replacing member only once for capacity.
        if (member.ws is None or member.ws.closed) and len(room.online()) >= MAX_ONLINE_MEMBERS:
            raise ValueError("房间在线设备已达到上限")
        member.ws = ws
        member.offline_since = None
        member.generation = secrets.token_urlsafe(8)
        return room, member

    def leave(self, room, member, ws):
        if member.ws is not ws:
            return
        member.ws = None
        member.offline_since = self.clock()
        # An empty room is immediately released. The identity check prevents a
        # stale close callback from deleting a newly created same-code room.
        if not room.online():
            if self.rooms.get(room.code) is room:
                del self.rooms[room.code]
            return
        # A long-lived room must not retain every device that ever joined.
        # Keep the most recently disconnected identities for normal resume;
        # never evict an online member or a socket awaiting its close callback.
        offline = [m for m in room.members.values() if m.ws is None]
        if len(offline) > MAX_OFFLINE_MEMBERS:
            offline.sort(key=lambda m: m.offline_since)
            for old in offline[:len(offline) - MAX_OFFLINE_MEMBERS]:
                del room.members[old.id]


async def send(ws, payload):
    if ws is None or ws.closed:
        return False
    try:
        await ws.send_json(payload)
        return True
    except (ConnectionResetError, RuntimeError):
        # A socket can close between checking and writing; do not pretend the
        # offer/answer/ICE message was delivered successfully.
        return False


async def announce(room, payload, except_id=None):
    for other in room.online():
        if other.id != except_id:
            await send(other.ws, payload)


def prune_rate_counters(app, now):
    """Do not retain inactive per-IP request counters indefinitely."""
    for rates in (app["rate"], app["join_rate"], app["suggest_rate"], app["ws_upgrade_rate"]):
        for ip, attempts in list(rates.items()):
            while attempts and now - attempts[0] > 60:
                attempts.popleft()
            if not attempts:
                del rates[ip]


def rate_window(app, kind, ip, now):
    rates = app[kind]
    if ip not in rates and len(rates) >= app["max_rate_keys"]:
        # Reclaim expired entries, but bound the full-map scan frequency.
        if now - app["last_rate_prune"] >= 5:
            prune_rate_counters(app, now)
            app["last_rate_prune"] = now
        if len(rates) >= app["max_rate_keys"]:
            return None
    attempts = rates[ip]
    while attempts and now - attempts[0] > 60:
        attempts.popleft()
    return attempts


async def sweep_rooms(app):
    last_prune = time.monotonic()
    try:
        while True:
            await asyncio.sleep(5)
            app["registry"].sweep()
            now = time.monotonic()
            if now - last_prune >= 60:
                prune_rate_counters(app, now)
                last_prune = app["last_rate_prune"] = now
    except asyncio.CancelledError:
        pass


async def task_context(app):
    task = asyncio.create_task(sweep_rooms(app))
    yield
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


def log_socket_close(ws, replaced, last_ack_at, *, policy_close=False):
    """One privacy-reduced event per admitted socket that reaches teardown.

    A timeout exception is not proof of why the client stopped responding.
    Never log exception text, close reason, credentials, addresses or IDs.
    """
    code = ws.close_code
    error = ws.exception()
    # The peer can acknowledge a server policy close with 1000.
    # Keep closeCode as observed; classify the server's intent separately.
    if policy_close:
        cause = "policy-close"
    elif replaced or code == 4001:
        cause = "session-replaced"
    elif isinstance(error, (asyncio.TimeoutError, TimeoutError)):
        cause = "transport-timeout"
    elif code == 1008:
        cause = "policy-close"
    elif error is not None:
        cause = "transport-error"
    elif code in (1000, 1001):
        cause = "normal-close"
    elif code in (None, 1006):
        cause = "abnormal-close"
    else:
        cause = "other-close"
    event = {
        "event": "signal-socket-close",
        "cause": cause,
        "closeCode": code if code in (None, 1000, 1001, 1002, 1003, 1005, 1006,
                                      1007, 1008, 1009, 1010, 1011, 1012, 1013, 1014, 1015, 4001)
                     else "other",
        "secondsSinceAckSent": (None if last_ack_at is None
                                else max(0, round(time.monotonic() - last_ack_at))),
    }
    # A missing or closed output stream must not skip room cleanup.
    try:
        print(json.dumps(event, separators=(",", ":")), flush=True)
    except (OSError, ValueError):
        pass


async def ws_handler(request):
    origin = request.headers.get("Origin")
    expected = request.app["origin"] or f"{request.scheme}://{request.host}"
    if origin != expected:
        raise web.HTTPForbidden(text="WebSocket origin rejected")
    # These are operational limits, not a complete public-service abuse defence.
    ip = client_rate_key(request)
    # Reject handshake floods before allocating a long-lived WebSocket.
    app = request.app
    slots = app["ws_slots"]
    if slots["active"] >= app["max_active_ws"] or slots["pending"] >= app["max_pending_ws"]:
        raise web.HTTPTooManyRequests(
            text="连接请求过于频繁，请稍后重试", headers={"Retry-After": "60"})
    now = time.monotonic()
    upgrades = rate_window(app, "ws_upgrade_rate", ip, now)
    if upgrades is None or len(upgrades) >= WS_UPGRADE_RATE_LIMIT:
        raise web.HTTPTooManyRequests(
            text="连接请求过于频繁，请稍后重试", headers={"Retry-After": "60"})
    upgrades.append(now)
    ws = web.WebSocketResponse(max_msg_size=MAX_MESSAGE_BYTES, heartbeat=25)
    # Reserve without an intervening await, including sockets still upgrading.
    slots["active"] += 1
    slots["pending"] += 1
    pending = True

    def joined():
        nonlocal pending
        if pending:
            slots["pending"] -= 1
            pending = False

    try:
        return await ws_session(request, ip, ws, joined)
    finally:
        try:
            if ws.prepared and not ws.closed:
                await ws.close()
        finally:
            joined()
            slots["active"] -= 1


async def ws_session(request, ip, ws, joined):
    registry = request.app["registry"]
    await ws.prepare(request)
    # An upgraded socket without a successful room entry has no useful work.
    # Close it after a short deadline even if the client keeps it idle.
    entry_timeout = asyncio.get_running_loop().call_later(
        WS_ENTRY_TIMEOUT_SECONDS,
        lambda: asyncio.create_task(ws.close(code=1008, message=b"Room entry timeout")))
    room = None
    member = None
    last_ack_at = None
    policy_close = False
    connection_traffic = deque()

    try:
        async for msg in ws:
            if msg.type in (WSMsgType.CLOSE, WSMsgType.CLOSED, WSMsgType.ERROR):
                break
            now = time.monotonic()
            traffic = rate_window(request.app, "rate", ip, now)
            # One device cannot exhaust its neighbours' allowance by itself.
            # Keep an aggregate per-IP ceiling as well, including rejected binary
            # application frames, and never grow a counter beyond its limit.
            while connection_traffic and now - connection_traffic[0] > 60:
                connection_traffic.popleft()
            if (traffic is None or len(connection_traffic) >= WS_MESSAGE_RATE_LIMIT or
                    len(traffic) >= IP_MESSAGE_RATE_LIMIT):
                await send(ws, {"type": "error", "message": "请求过于频繁，请稍后重试"})
                policy_close = True
                await ws.close(code=1008)
                break
            connection_traffic.append(now)
            traffic.append(now)
            if msg.type != WSMsgType.TEXT:
                await send(ws, {"type": "error", "message": "仅支持 JSON 信令消息"})
                continue
            try:
                data = json.loads(msg.data)
                if not isinstance(data, dict):
                    raise ValueError("信令消息格式无效")
                kind = data.get("type")
                if member is not None and member.ws is not ws:
                    # The same authenticated device has already resumed elsewhere.
                    await ws.close(code=4001, message=b"Session replaced")
                    break
                if kind == "enter":
                    if room is not None:
                        raise ValueError("请先离开当前房间")
                    attempts = rate_window(request.app, "join_rate", ip, now)
                    if attempts is None or len(attempts) >= JOIN_RATE_LIMIT:
                        raise ValueError("房间操作过于频繁")
                    # Rejected over-budget operations do not grow the deque or
                    # indefinitely extend the existing rolling admission window.
                    attempts.append(now)
                    code = registry.validate_code(data.get("code"))
                    prior_room = registry.rooms.get(code)
                    prior = (prior_room.members.get(data["id"]) if prior_room and
                             isinstance(data.get("id"), str) else None)
                    old_ws = prior.ws if prior else None
                    old_generation = prior.generation if prior else None
                    new_room, new_member, created = registry.enter(
                        code, data.get("name"), ws, data.get("id"), data.get("token"))
                    room, member = new_room, new_member
                    entry_timeout.cancel()
                    joined()
                    resumed = prior is member
                    if resumed:
                        # Reset old RTC peer objects before the new socket begins
                        # offering. This also covers reconnecting after a brief gap.
                        await announce(room, {"type": "peer-offline", "id": member.id,
                                              "generation": old_generation}, member.id)
                        if old_ws is not None and old_ws is not ws and not old_ws.closed:
                            asyncio.create_task(old_ws.close(code=4001, message=b"Session replaced"))
                    peers = [{"id": p.id, "name": p.name, "generation": p.generation}
                             for p in room.online() if p.id != member.id]
                    # Existing members must hear peer-online before the newcomer can
                    # receive welcome and send an ICE offer. Otherwise an early offer
                    # can reach a browser before its peer object exists and be dropped.
                    # The existing member's WebSocket preserves this message order.
                    await announce(room, {"type": "peer-online", "id": member.id,
                                          "generation": member.generation, "name": member.name,
                                          "resumed": resumed}, member.id)
                    await send(ws, {"type": "welcome", "code": room.code, "id": member.id,
                                    "generation": member.generation, "token": member.token,
                                    "name": member.name, "peers": peers, "created": created})
                elif kind == "keepalive":
                    # Application-level liveness response only. No room metadata,
                    # member credentials or file content is echoed.
                    if not room or not member:
                        raise ValueError("尚未加入房间")
                    seq = data.get("seq")
                    if (set(data) != {"type", "seq"} or type(seq) is not int or
                            not 1 <= seq <= 2147483647):
                        raise ValueError("心跳消息格式无效")
                    if await send(ws, {"type": "keepalive-ack", "seq": seq}):
                        last_ack_at = time.monotonic()
                elif kind == "rename":
                    if not room or not member:
                        raise ValueError("尚未加入房间")
                    name = data.get("name")
                    if not isinstance(name, str) or not 1 <= len(name.strip()) <= 40:
                        raise ValueError("设备名称无效")
                    member.name = name.strip()
                    await announce(room, {"type": "peer-name", "id": member.id, "name": member.name}, member.id)
                elif kind == "signal":
                    if not room or not member:
                        raise ValueError("尚未加入房间")
                    target = room.members.get(data.get("to"))
                    signal = data.get("signal")
                    target_generation = data.get("toGeneration")
                    if (not target or target.ws is None or target.ws.closed or
                            target.id == member.id or not isinstance(target_generation, str) or
                            target.generation != target_generation):
                        await send(ws, {"type": "peer-unavailable", "id": data.get("to"),
                                        "generation": target_generation})
                        continue
                    if not isinstance(signal, dict) or signal.get("type") not in (
                            "offer", "answer", "candidate", "retry"):
                        raise ValueError("不允许的信令消息类型")
                    # No SDP/candidate cross-type fields can be relayed as opaque
                    # extras. Keep the existing ICE rounds and payload schema.
                    allowed = {"type", "attempt"}
                    if signal["type"] in ("offer", "answer"):
                        allowed.add("sdp")
                    elif signal["type"] == "candidate":
                        allowed.add("candidate")
                    if set(signal) - allowed:
                        raise ValueError("信令消息包含多余字段")
                    attempt = signal.get("attempt")
                    if attempt is not None and (type(attempt) is not int or not 0 <= attempt <= 4):
                        raise ValueError("ICE 协商轮次无效")
                    if signal["type"] == "retry":
                        if type(attempt) is not int or attempt < 1 or set(signal) != {"type", "attempt"}:
                            raise ValueError("重试请求格式无效")
                    elif signal["type"] in ("offer", "answer"):
                        if not isinstance(signal.get("sdp"), str) or len(signal["sdp"]) > 45000:
                            raise ValueError("SDP 格式不正确")
                    else:
                        candidate = signal.get("candidate")
                        if not isinstance(candidate, dict):
                            raise ValueError("ICE 候选信息格式无效")
                        if set(candidate) - {"candidate", "sdpMid", "sdpMLineIndex", "usernameFragment"}:
                            raise ValueError("ICE 候选信息包含多余字段")
                        raw = candidate.get("candidate")
                        if (not isinstance(raw, str) or len(raw) > 4096 or
                                (raw != "" and (not HOST_CANDIDATE_RE.match(raw) or
                                                "\r" in raw or "\n" in raw))):
                            raise ValueError("仅允许 host ICE 候选或候选收集结束标记")
                        if candidate.get("sdpMid") is not None and (not isinstance(candidate["sdpMid"], str) or len(candidate["sdpMid"]) > 64):
                            raise ValueError("sdpMid 无效")
                        if candidate.get("sdpMLineIndex") is not None and (type(candidate["sdpMLineIndex"]) is not int or not 0 <= candidate["sdpMLineIndex"] <= 64):
                            raise ValueError("sdpMLineIndex 无效")
                        if candidate.get("usernameFragment") is not None and (not isinstance(candidate["usernameFragment"], str) or len(candidate["usernameFragment"]) > 256):
                            raise ValueError("ICE 用户片段无效")
                    delivered = await send(target.ws, {"type": "signal", "from": member.id,
                                                       "fromGeneration": member.generation, "signal": signal})
                    if not delivered:
                        await send(ws, {"type": "peer-unavailable", "id": target.id,
                                        "generation": target_generation})
                else:
                    raise ValueError("未知的信令命令")
            except (ValueError, TypeError, json.JSONDecodeError) as exc:
                await send(ws, {"type": "error", "message": str(exc)})

    finally:
        entry_timeout.cancel()
        # Only admitted sockets emit one privacy-reduced teardown event.
        # Logging failure must never skip membership or outer slot cleanup.
        try:
            if room and member:
                log_socket_close(ws, member.ws is not ws, last_ack_at, policy_close=policy_close)
        finally:
            if room and member and member.ws is ws:
                # An old socket replaced during resume must not announce that the
                # newly resumed incarnation is offline.
                registry.leave(room, member, ws)
                await announce(room, {"type": "peer-offline", "id": member.id,
                                      "generation": member.generation}, member.id)
    return ws


async def home(_):
    return web.FileResponse(ROOT / "public" / "index.html")


async def suggest_code(request):
    # This public endpoint is otherwise cheap to flood even after optimizing
    # code sampling. Keep the limit generous for shared-IP/browser use.
    now = time.monotonic()
    attempts = rate_window(request.app, "suggest_rate", client_rate_key(request), now)
    if attempts is None or len(attempts) >= SUGGEST_RATE_LIMIT:
        raise web.HTTPTooManyRequests(
            text="请求过于频繁，请稍后重试", headers={"Retry-After": "60"})
    attempts.append(now)
    try:
        return web.json_response({"code": request.app["registry"].suggest_code()})
    except ValueError as exc:
        raise web.HTTPServiceUnavailable(text=str(exc)) from exc


async def assets(request):
    path = request.match_info["filename"]
    if path not in {"app.js", "styles.css", "route-policy.js", "device-name.js", "room-code.js", "checksum.js", "stream-protocol.js", "stream-receive.js", "lucide.svg", "lucide-LICENSE.txt"}:
        raise web.HTTPNotFound()
    return web.FileResponse(ROOT / "public" / path)


async def checksum_vendor_assets(request):
    path = request.match_info["filename"]
    # Only the pinned checksum modules and their license, not a generic
    # directory or user-supplied file, are served.
    if path not in {"core.mjs", "shared.mjs", "LICENSE.txt"}:
        raise web.HTTPNotFound()
    response = web.FileResponse(ROOT / "public" / "vendor" / "js-sha256" / path)
    if path.endswith(".mjs"):
        response.content_type = "text/javascript"
    return response


@web.middleware
async def secure_headers(request, handler):
    response = await handler(request)
    response.headers.update({
        "X-Content-Type-Options": "nosniff",
        "Referrer-Policy": "no-referrer",
        "Cache-Control": "no-store",
        "Content-Security-Policy": ("default-src 'self'; script-src 'self'; style-src 'self'; connect-src 'self' ws: wss:; "
                                    "img-src 'self' blob: data:; object-src 'none'; base-uri 'none'; frame-ancestors 'none'"),
    })
    return response


def create_app(registry=None, origin=None, trust_render_proxy=False, *,
               max_active_ws=MAX_ACTIVE_WEBSOCKETS, max_pending_ws=MAX_PENDING_WEBSOCKETS,
               max_rooms=MAX_ACTIVE_ROOMS, max_rate_keys=MAX_RATE_KEYS):
    if min(max_active_ws, max_pending_ws, max_rooms, max_rate_keys) < 1 or max_pending_ws > max_active_ws:
        raise ValueError("Invalid signalling resource limits")
    app = web.Application(middlewares=[secure_headers], client_max_size=MAX_MESSAGE_BYTES)
    app["registry"] = registry or RoomRegistry(max_rooms=max_rooms)
    app["max_active_ws"] = max_active_ws
    app["max_pending_ws"] = max_pending_ws
    app["max_rate_keys"] = max_rate_keys
    app["ws_slots"] = {"active": 0, "pending": 0}
    app["last_rate_prune"] = time.monotonic()
    app["origin"] = origin
    app["trust_render_proxy"] = trust_render_proxy
    app["rate"] = defaultdict(deque)
    app["join_rate"] = defaultdict(deque)
    app["suggest_rate"] = defaultdict(deque)
    app["ws_upgrade_rate"] = defaultdict(deque)
    app.router.add_get("/", home)
    app.router.add_get("/static/{filename}", assets)
    app.router.add_get("/static/vendor/js-sha256/{filename}", checksum_vendor_assets)
    app.router.add_get("/api/suggest-code", suggest_code)
    app.router.add_get("/health", lambda _: web.json_response({"ok": True, "service": "signal-only"}))
    app.router.add_get("/ws", ws_handler)
    app.cleanup_ctx.append(task_context)
    return app


if __name__ == "__main__":
    # Bind only to localhost by default. Production should use trusted HTTPS reverse proxy.
    public_origin = os.getenv("PUBLIC_ORIGIN") or os.getenv("RENDER_EXTERNAL_URL")
    web.run_app(create_app(origin=public_origin, trust_render_proxy=bool(os.getenv("RENDER_EXTERNAL_URL")),
                           max_active_ws=int(os.getenv("SAMEWAVE_MAX_ACTIVE_WEBSOCKETS", MAX_ACTIVE_WEBSOCKETS)),
                           max_pending_ws=int(os.getenv("SAMEWAVE_MAX_PENDING_WEBSOCKETS", MAX_PENDING_WEBSOCKETS)),
                           max_rooms=int(os.getenv("SAMEWAVE_MAX_ACTIVE_ROOMS", MAX_ACTIVE_ROOMS)),
                           max_rate_keys=int(os.getenv("SAMEWAVE_MAX_RATE_KEYS", MAX_RATE_KEYS))),
                host=os.getenv("HOST", "127.0.0.1"),
                port=int(os.getenv("PORT", "8765")))
