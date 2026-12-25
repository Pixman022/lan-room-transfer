import asyncio
import json
import time
import unittest
from types import SimpleNamespace
from collections import deque
from unittest.mock import patch

from aiohttp import WSServerHandshakeError, WSMsgType
from aiohttp.test_utils import AioHTTPTestCase, TestClient, TestServer

from server import RoomRegistry, SUGGEST_RATE_LIMIT, JOIN_RATE_LIMIT, client_rate_key, create_app, prune_rate_counters, send, log_socket_close


class ClosedSocketTests(unittest.IsolatedAsyncioTestCase):
    async def test_send_ignores_transport_closed_during_write(self):
        class ClosingWebSocket:
            closed = False
            async def send_json(self, _):
                raise ConnectionResetError('Cannot write to closing transport')
        await send(ClosingWebSocket(), {'type': 'peer-offline'})


class SocketCloseDiagnosticTests(unittest.TestCase):
    def test_policy_close_preserves_observed_reply_code(self):
        ws = SimpleNamespace(close_code=1000, exception=lambda: None)
        with patch("server.print", create=True) as output:
            log_socket_close(ws, False, None, policy_close=True)
        event = json.loads(output.call_args.args[0])
        self.assertEqual(event["cause"], "policy-close")
        self.assertEqual(event["closeCode"], 1000)

    def test_fixed_close_categories_and_no_sensitive_exception_text(self):
        cases = [
            (1006, TimeoutError("private-pairing-token"), False, "transport-timeout"),
            (1006, ConnectionResetError("192.0.2.10"), False, "transport-error"),
            (1006, None, False, "abnormal-close"),
            (1000, None, False, "normal-close"),
            (1008, None, False, "policy-close"),
            (4001, None, False, "session-replaced"),
            (1006, TimeoutError("old-session-token"), True, "session-replaced"),
            (4321, None, False, "other-close"),
        ]
        for code, error, replaced, expected in cases:
            with self.subTest(cause=expected):
                ws = SimpleNamespace(close_code=code, exception=lambda: error)
                with patch("server.print", create=True) as output, patch("server.time.monotonic", return_value=120):
                    log_socket_close(ws, replaced, 100)
                output.assert_called_once()
                event = json.loads(output.call_args.args[0])
                self.assertEqual(event, {
                    "event": "signal-socket-close",
                    "cause": expected,
                    "closeCode": "other" if code == 4321 else code,
                    "secondsSinceAckSent": 20,
                })
                self.assertEqual(output.call_args.kwargs, {"flush": True})


class RateClientIpTests(unittest.TestCase):
    def test_direct_mode_ignores_spoofed_proxy_headers(self):
        request = SimpleNamespace(
            app=create_app(), remote="192.0.2.10",
            headers={"CF-Connecting-IP": "198.51.100.20",
                     "X-Forwarded-For": "203.0.113.99"},
        )
        self.assertEqual(client_rate_key(request), "192.0.2.10")

    def test_render_uses_only_valid_cloudflare_ip(self):
        request = SimpleNamespace(
            app=create_app(trust_render_proxy=True), remote="192.0.2.10",
            headers={"CF-Connecting-IP": "198.51.100.20",
                     "X-Forwarded-For": "203.0.113.99"},
        )
        self.assertEqual(client_rate_key(request), "198.51.100.20")
        request.headers["CF-Connecting-IP"] = "2001:db8::abcd"
        self.assertEqual(client_rate_key(request), "2001:db8::abcd")
        for malformed in ("not-an-ip", "198.51.100.20, 203.0.113.99", ""):
            request.headers["CF-Connecting-IP"] = malformed
            self.assertEqual(client_rate_key(request), "192.0.2.10")


class RateCounterTests(unittest.TestCase):
    def test_expired_clients_are_reclaimed_and_active_windows_stay(self):
        app = create_app()
        for kind in ("rate", "join_rate", "suggest_rate", "ws_upgrade_rate"):
            app[kind]["stale"] = deque([1.0])
            app[kind]["active"] = deque([150.0])
            app[kind]["mixed"] = deque([1.0, 150.0])
        prune_rate_counters(app, 160.0)
        for kind in ("rate", "join_rate", "suggest_rate", "ws_upgrade_rate"):
            self.assertNotIn("stale", app[kind])
            self.assertEqual(list(app[kind]["active"]), [150.0])
            self.assertEqual(list(app[kind]["mixed"]), [150.0])


class RoomUnitTests(unittest.TestCase):
    def test_first_enter_creates_following_enter_joins_and_code_is_reusable(self):
        rooms = RoomRegistry()
        class StubWs:
            closed = False
        room, first, created = rooms.enter("home2026", "Laptop", StubWs())
        self.assertTrue(created)
        self.assertEqual(room.code, "HOME2026")
        same_room, second, created = rooms.enter("Home2026", "Phone", StubWs())
        self.assertIs(same_room, room)
        self.assertFalse(created)
        self.assertNotEqual(first.id, second.id)
        rooms.leave(room, first, first.ws)
        self.assertIs(rooms.rooms["HOME2026"], room)
        rooms.leave(room, second, second.ws)
        self.assertNotIn("HOME2026", rooms.rooms)
        new_room, replacement, created = rooms.enter("HOME2026", "New laptop", StubWs())
        self.assertTrue(created)
        self.assertIsNot(new_room, room)
        self.assertNotIn(second.id, new_room.members)
        self.assertIn(replacement.id, new_room.members)

    def test_suggested_random_code_is_unused_but_does_not_reserve(self):
        now = [900.0]
        rooms = RoomRegistry(clock=lambda: now[0])
        class StubWs:
            closed = False
        code = rooms.suggest_code()
        self.assertRegex(code, r"^\d{4}$")
        self.assertNotIn(code, rooms.rooms)
        room, _, created = rooms.enter(code, "PC", StubWs())
        self.assertTrue(created)
        self.assertNotEqual(rooms.suggest_code(), code)
        now[0] += 301
        joined, _, created = rooms.enter(code, "Phone", StubWs())
        self.assertIs(joined, room)
        self.assertFalse(created)

    def test_suggest_code_samples_free_code_without_scanning_all_10000(self):
        rooms = RoomRegistry()
        class StubWs:
            closed = False
        rooms.enter("0001", "PC", StubWs())
        with patch("server.secrets.randbelow", side_effect=[1, 23]) as draw, \
             patch("server.secrets.choice") as scan_choice:
            self.assertEqual(rooms.suggest_code(), "0023")
            self.assertEqual(draw.call_count, 2)
            scan_choice.assert_not_called()
        self.assertEqual(len(rooms.rooms), 1, "suggestions must never reserve a code")

    def test_suggest_code_dense_fallback_and_exhaustion(self):
        rooms = RoomRegistry()
        class LiveRoom:
            def online(self):
                return [True]
        rooms.rooms = {f"{n:04d}": LiveRoom() for n in range(10000) if n != 42}
        with patch("server.secrets.randbelow", return_value=0), \
             patch("server.secrets.choice", return_value="0042") as choose:
            self.assertEqual(rooms.suggest_code(), "0042")
            choose.assert_called_once_with(["0042"])
        rooms.rooms["0042"] = LiveRoom()
        with patch("server.secrets.randbelow", return_value=0), \
             self.assertRaisesRegex(ValueError, "四位随机码已用完"):
            rooms.suggest_code()

    def test_failed_enter_does_not_leave_empty_room(self):
        rooms = RoomRegistry()
        with self.assertRaisesRegex(ValueError, "设备名称"):
            rooms.enter("1234", "", object())
        self.assertNotIn("1234", rooms.rooms)

    def test_owner_departure_does_not_end_room_but_last_departure_closes_it(self):
        rooms = RoomRegistry()
        class StubWs:
            closed = False
        ws_a, ws_b = StubWs(), StubWs()
        room, a, _ = rooms.enter("ROOM2026", "Creator", ws_a)
        _, b, _ = rooms.enter("ROOM2026", "Member", ws_b)
        rooms.leave(room, a, ws_a)
        self.assertEqual([m.name for m in room.online()], ["Member"])
        self.assertIn("ROOM2026", rooms.rooms)
        rooms.leave(room, b, ws_b)
        self.assertNotIn("ROOM2026", rooms.rooms)

    def test_authenticated_refresh_reuses_member_and_replaces_socket(self):
        rooms = RoomRegistry()
        class StubWs:
            closed = False
        old_ws, new_ws = StubWs(), StubWs()
        room, original, _ = rooms.enter("ABCD", "Phone", old_ws)
        old_generation = original.generation
        resumed, same_member, created = rooms.enter(
            "ABCD", "Phone", new_ws, original.id, original.token)
        self.assertIs(resumed, room)
        self.assertIs(same_member, original)
        self.assertFalse(created)
        self.assertNotEqual(same_member.generation, old_generation)
        self.assertEqual(len(room.online()), 1)
        rooms.leave(room, original, old_ws)
        self.assertIs(original.ws, new_ws)
        self.assertIs(rooms.rooms["ABCD"], room)

    def test_closed_socket_sweep_releases_room_and_stale_leave_cannot_remove_replacement(self):
        rooms = RoomRegistry()
        class StubWs:
            closed = False
        old_ws = StubWs()
        old_room, old_member, _ = rooms.enter("CODE2026", "Old", old_ws)
        old_ws.closed = True
        rooms.sweep()
        self.assertNotIn("CODE2026", rooms.rooms)
        replacement_room, _, created = rooms.enter("CODE2026", "New", StubWs())
        self.assertTrue(created)
        self.assertIsNot(replacement_room, old_room)
        rooms.leave(old_room, old_member, old_ws)
        self.assertIs(rooms.rooms["CODE2026"], replacement_room)

    def test_long_lived_room_bounds_offline_members_without_evicting_online(self):
        now = [100.0]
        rooms = RoomRegistry(clock=lambda: now[0])
        class StubWs:
            closed = False
        room, anchor, _ = rooms.enter("BOUNDED26", "Anchor", StubWs())
        _, first, _ = rooms.enter("BOUNDED26", "First", StubWs())
        _, second, _ = rooms.enter("BOUNDED26", "Second", StubWs())
        with patch("server.MAX_OFFLINE_MEMBERS", 2):
            # Disconnect order differs from creation order.
            rooms.leave(room, second, second.ws)
            now[0] += 1
            rooms.leave(room, first, first.ws)
            now[0] += 1
            _, recent, _ = rooms.enter("BOUNDED26", "Recent", StubWs())
            rooms.leave(room, recent, recent.ws)
            self.assertEqual(set(room.members), {anchor.id, first.id, recent.id})
            self.assertEqual(room.online(), [anchor])
            # A recently disconnected identity still resumes normally.
            _, resumed, created = rooms.enter(
                "BOUNDED26", "First", StubWs(), first.id, first.token)
            self.assertIs(resumed, first)
            self.assertFalse(created)
            self.assertEqual(len(room.online()), 2)
            # An evicted token follows the established fresh-member fallback.
            _, replacement, created = rooms.enter(
                "BOUNDED26", "Second", StubWs(), second.id, second.token)
            self.assertFalse(created)
            self.assertNotEqual(replacement.id, second.id)
            for i in range(20):
                now[0] += 1
                _, transient, _ = rooms.enter("BOUNDED26", "Visitor", StubWs())
                rooms.leave(room, transient, transient.ws)
                self.assertLessEqual(len(room.members), len(room.online()) + 2)
            self.assertEqual(set(m.id for m in room.online()),
                             {anchor.id, first.id, replacement.id})
            rooms.leave(room, first, first.ws)
            rooms.leave(room, replacement, replacement.ws)
            rooms.leave(room, anchor, anchor.ws)
            self.assertNotIn("BOUNDED26", rooms.rooms)

    def test_invalid_codes(self):
        rooms = RoomRegistry()
        for code in ("abc", "with-space", "a" * 17, "a_4c", None):
            with self.subTest(code=code), self.assertRaises(ValueError):
                rooms.validate_code(code)



class WebSocketAdmissionTests(AioHTTPTestCase):
    async def get_application(self):
        return create_app()

    async def test_unjoined_socket_expires_but_joined_socket_stays_open(self):
        origin = {"Origin": str(self.server.make_url("/"))[:-1]}
        with patch("server.WS_ENTRY_TIMEOUT_SECONDS", 0.05):
            idle = await self.client.ws_connect("/ws", headers=origin)
        expired = await idle.receive(timeout=2)
        self.assertIn(expired.type, (WSMsgType.CLOSE, WSMsgType.CLOSED))
        self.assertEqual(idle.close_code, 1008)
        await idle.close()

        with patch("server.WS_ENTRY_TIMEOUT_SECONDS", 0.05):
            joined = await self.client.ws_connect("/ws", headers=origin)
        await joined.send_json({"type": "enter", "code": "UPGRADE26", "name": "Device"})
        self.assertEqual((await joined.receive_json(timeout=2))["type"], "welcome")
        await asyncio.sleep(0.10)
        self.assertFalse(joined.closed, "room entry must cancel the handshake deadline")
        await joined.send_json({"type": "keepalive", "seq": 1})
        self.assertEqual(await joined.receive_json(timeout=2), {"type": "keepalive-ack", "seq": 1})
        await joined.close()

    async def test_upgrade_rate_is_bounded_before_socket_allocation(self):
        origin = {"Origin": str(self.server.make_url("/"))[:-1]}
        with patch("server.WS_UPGRADE_RATE_LIMIT", 2):
            a = await self.client.ws_connect("/ws", headers=origin)
            b = await self.client.ws_connect("/ws", headers=origin)
            with self.assertRaises(WSServerHandshakeError) as raised:
                await self.client.ws_connect("/ws", headers=origin)
            self.assertEqual(raised.exception.status, 429)
            self.assertEqual(len(self.app["ws_upgrade_rate"]), 1)
            self.assertEqual(len(next(iter(self.app["ws_upgrade_rate"].values()))), 2)
            self.assertEqual((await self.client.get("/health")).status, 200)
            await a.close()
            await b.close()
            # Existing connections can close normally; old attempts roll off.
            key = next(iter(self.app["ws_upgrade_rate"]))
            self.app["ws_upgrade_rate"][key] = deque([time.monotonic() - 61])
            next_socket = await self.client.ws_connect("/ws", headers=origin)
            self.assertEqual(len(self.app["ws_upgrade_rate"][key]), 1)
            await next_socket.close()


    async def test_connection_budget_counts_binary_and_preserves_neighbour(self):
        origin = {"Origin": str(self.server.make_url("/"))[:-1]}
        a = await self.client.ws_connect("/ws", headers=origin)
        b = await self.client.ws_connect("/ws", headers=origin)
        try:
            with patch("server.WS_MESSAGE_RATE_LIMIT", 3), patch("server.print", create=True) as output:
                for ws, name in ((a, "A"), (b, "B")):
                    await ws.send_json({"type": "enter", "code": "NATLIMIT", "name": name})
                    self.assertEqual((await ws.receive_json(timeout=2))["type"], "welcome")
                self.assertEqual((await a.receive_json(timeout=2))["type"], "peer-online")
                for _ in range(2):
                    await a.send_bytes(b"not a signal")
                    self.assertIn("JSON", (await a.receive_json(timeout=2))["message"])
                await a.send_bytes(b"over budget")
                self.assertIn("过于频繁", (await a.receive_json(timeout=2))["message"])
                self.assertIn((await a.receive(timeout=2)).type, (WSMsgType.CLOSE, WSMsgType.CLOSED))
                self.assertEqual(a.close_code, 1008)
                self.assertEqual((await b.receive_json(timeout=2))["type"], "peer-offline")
                output.assert_called_once()
                self.assertEqual(json.loads(output.call_args.args[0])["cause"], "policy-close")
                await b.send_json({"type": "keepalive", "seq": 1})
                self.assertEqual(await b.receive_json(timeout=2),
                                 {"type": "keepalive-ack", "seq": 1})
                self.assertEqual(len(self.app["registry"].rooms["NATLIMIT"].online()), 1)
        finally:
            await a.close()
            await b.close()

    async def test_ten_devices_on_one_ip_can_complete_signalling_mesh(self):
        origin = {"Origin": str(self.server.make_url("/"))[:-1]}
        sockets, infos = [], []
        try:
            for i in range(10):
                ws = await self.client.ws_connect("/ws", headers=origin)
                sockets.append(ws)
                await ws.send_json({"type": "enter", "code": "NATMESH26", "name": f"Device {i}"})
                welcome = await ws.receive_json(timeout=2)
                self.assertEqual(welcome["type"], "welcome")
                self.assertEqual(len(welcome["peers"]), i)
                infos.append(welcome)
                for other in sockets[:-1]:
                    self.assertEqual((await other.receive_json(timeout=2))["type"], "peer-online")
            # One offer/answer and two host candidates plus end-of-candidates
            # per direction of all 45 pairs, using real local WebSockets.
            # This is signalling-only; not proof of physical WebRTC success.
            for i in range(10):
                for j in range(i + 1, 10):
                    for source, target, kind in ((i, j, "offer"), (j, i, "answer")):
                        signals = [
                            {"type": kind, "attempt": 1, "sdp": "test-sdp"},
                            {"type": "candidate", "attempt": 1, "candidate": {
                                "candidate": "candidate:1 1 udp 2122260223 192.168.1.10 5000 typ host"}},
                            {"type": "candidate", "attempt": 1, "candidate": {
                                "candidate": "candidate:2 1 udp 2122260222 192.168.1.11 5001 typ host"}},
                            {"type": "candidate", "attempt": 1, "candidate": {"candidate": ""}},
                        ]
                        for signal in signals:
                            await sockets[source].send_json({
                                "type": "signal", "to": infos[target]["id"],
                                "toGeneration": infos[target]["generation"], "signal": signal})
                            msg = await sockets[target].receive_json(timeout=2)
                            self.assertEqual(msg["type"], "signal")
                            self.assertEqual(msg["from"], infos[source]["id"])
                            self.assertEqual(msg["signal"], signal)
            for ws in sockets:
                for seq in range(1, 4):
                    await ws.send_json({"type": "keepalive", "seq": seq})
                    self.assertEqual(await ws.receive_json(timeout=2),
                                     {"type": "keepalive-ack", "seq": seq})
            room = self.app["registry"].rooms["NATMESH26"]
            self.assertEqual(len(room.online()), 10)
            # Reject an eleventh identity without perturbing the active mesh.
            extra = await self.client.ws_connect("/ws", headers=origin)
            try:
                await extra.send_json({"type": "enter", "code": room.code, "name": "Extra"})
                self.assertIn("上限", (await extra.receive_json(timeout=2))["message"])
            finally:
                await extra.close()
            self.assertEqual(len(room.online()), 10)

            # Authenticated socket replacement is allowed at full capacity.
            # Every survivor must see exactly old-generation offline then
            # new-generation online. A stale target must never reach the new socket.
            for slot in (0, 9):
                old, before = sockets[slot], infos[slot]
                fresh = await self.client.ws_connect("/ws", headers=origin)
                sockets[slot] = fresh
                try:
                    await fresh.send_json({"type":"enter", "code":room.code, "name":before["name"],
                                           "id":before["id"], "token":before["token"]})
                    after = await fresh.receive_json(timeout=2)
                    self.assertEqual(after["type"], "welcome")
                    self.assertEqual(after["id"], before["id"])
                    self.assertEqual(after["token"], before["token"])
                    self.assertNotEqual(after["generation"], before["generation"])
                    self.assertEqual(len(after["peers"]), 9)
                    for index, other in enumerate(sockets):
                        if index == slot:
                            continue
                        self.assertEqual(await other.receive_json(timeout=2),
                            {"type":"peer-offline","id":before["id"],"generation":before["generation"]})
                        online = await other.receive_json(timeout=2)
                        self.assertEqual(online["type"], "peer-online")
                        self.assertEqual(online["id"], after["id"])
                        self.assertEqual(online["generation"], after["generation"])
                    self.assertIn((await old.receive(timeout=2)).type,(WSMsgType.CLOSE,WSMsgType.CLOSED))
                    self.assertEqual(old.close_code,4001)
                    other = sockets[(slot + 1) % 10]
                    await other.send_json({"type":"signal","to":before["id"],
                        "toGeneration":before["generation"],"signal":{"type":"offer","attempt":1,"sdp":"stale"}})
                    self.assertEqual((await other.receive_json(timeout=2))["type"],"peer-unavailable")
                    infos[slot] = after
                    # Rebuild all nine signalling pairs for this replacement.
                    for index, other in enumerate(sockets):
                        if index == slot:
                            continue
                        for source, target, kind in ((slot,index,"offer"),(index,slot,"answer")):
                            signal = {"type":kind,"attempt":1,"sdp":"replacement-sdp"}
                            await sockets[source].send_json({"type":"signal","to":infos[target]["id"],
                                "toGeneration":infos[target]["generation"],"signal":signal})
                            delivered = await sockets[target].receive_json(timeout=2)
                            self.assertEqual(delivered["type"],"signal")
                            self.assertEqual(delivered["fromGeneration"],infos[source]["generation"])
                            self.assertEqual(delivered["signal"],signal)
                    self.assertEqual(len(room.online()),10)
                    self.assertEqual(len(room.members),10)
                finally:
                    await old.close()
            # A subsequent disconnected identity can resume while the other
            # nine members remain; no fresh identity or duplicated membership.
            before = infos[0]
            await sockets[0].close()
            for other in sockets[1:]:
                self.assertEqual(await other.receive_json(timeout=2),
                    {"type":"peer-offline","id":before["id"],"generation":before["generation"]})
            self.assertEqual(len(room.online()),9)
            resumed = await self.client.ws_connect("/ws", headers=origin)
            sockets[0] = resumed
            await resumed.send_json({"type":"enter","code":room.code,"name":before["name"],
                "id":before["id"],"token":before["token"]})
            after = await resumed.receive_json(timeout=2)
            self.assertEqual(after["type"],"welcome")
            self.assertEqual(after["id"],before["id"])
            self.assertNotEqual(after["generation"],before["generation"])
            for other in sockets[1:]:
                # Resume always announces the previous generation offline
                # before publishing the replacement, even if the old socket
                # was already closed. The duplicate old notice is idempotent.
                self.assertEqual(await other.receive_json(timeout=2),
                    {"type":"peer-offline","id":before["id"],"generation":before["generation"]})
                online=await other.receive_json(timeout=2)
                self.assertEqual(online["type"],"peer-online")
                self.assertEqual(online["generation"],after["generation"])
            self.assertEqual(len(room.online()),10)
            self.assertEqual(len(room.members),10)
            self.assertEqual(len(next(iter(self.app["join_rate"].values()))),14)
            # All surviving connections remain responsive within unchanged
            # per-connection and aggregate same-IP budgets.
            for ws in sockets:
                await ws.send_json({"type":"keepalive","seq":4})
                self.assertEqual(await ws.receive_json(timeout=2),{"type":"keepalive-ack","seq":4})
            self.assertEqual((await self.client.get("/health")).status,200)
            print("PASS: 10-device local signalling mesh, capacity, replacement, generation isolation and resume")
        finally:
            for ws in sockets:
                await ws.close()


class RoomLifecycleIntegrationTests(AioHTTPTestCase):
    async def get_application(self):
        self.registry = RoomRegistry()
        return create_app(registry=self.registry)

    async def enter(self, code, name, previous=None):
        origin = {"Origin": str(self.server.make_url("/"))[:-1]}
        ws = await self.client.ws_connect("/ws", headers=origin)
        payload = {"type": "enter", "code": code, "name": name}
        if previous:
            payload.update(id=previous["id"], token=previous["token"])
        await ws.send_json(payload)
        welcome = await ws.receive_json(timeout=2)
        self.assertEqual(welcome["type"], "welcome")
        return ws, welcome

    async def until(self, predicate):
        # WebSocket close callbacks run asynchronously. Wait for teardown,
        # rather than assuming the close handler has already completed.
        for _ in range(100):
            if predicate():
                return
            await asyncio.sleep(0.01)
        self.fail("WebSocket teardown did not reach the expected room state")

    async def test_unadmitted_socket_close_never_logs_room_liveness(self):
        origin = {"Origin": str(self.server.make_url("/"))[:-1]}
        with patch("server.print", create=True) as output:
            unjoined = await self.client.ws_connect("/ws", headers=origin)
            await unjoined.send_json({"type": "keepalive", "seq": 1})
            self.assertEqual((await unjoined.receive_json(timeout=2))["type"], "error")
            await unjoined.close()

            with patch("server.WS_ENTRY_TIMEOUT_SECONDS", 0.05):
                idle = await self.client.ws_connect("/ws", headers=origin)
            self.assertIn((await idle.receive(timeout=2)).type, (WSMsgType.CLOSE, WSMsgType.CLOSED))
            await idle.close()
            output.assert_not_called()
            self.assertFalse(self.registry.rooms)

            joined, _ = await self.enter("CLOSELOG", "Device")
            await joined.close()
            await self.until(lambda: output.call_count >= 1)
            output.assert_called_once()
            self.assertEqual(json.loads(output.call_args.args[0])["event"], "signal-socket-close")

    async def test_log_write_failure_preserves_peer_cleanup(self):
        code = "CLOSELOG"
        a, _ = await self.enter(code, "A")
        b, info = await self.enter(code, "B")
        self.assertEqual((await a.receive_json(timeout=2))["type"], "peer-online")
        member = self.registry.rooms[code].members[info["id"]]
        with patch("server.print", create=True, side_effect=BrokenPipeError) as output:
            await b.close()
            await self.until(lambda: output.call_count == 1)
            self.assertIsNone(member.ws)
            self.assertIsNotNone(member.offline_since)
            self.assertEqual(await a.receive_json(timeout=2), {
                "type": "peer-offline", "id": info["id"], "generation": info["generation"],
            })
            await a.close()
            await self.until(lambda: code not in self.registry.rooms)
            self.assertEqual(output.call_count, 2)

    async def test_joined_socket_close_records_only_redacted_liveness(self):
        with patch("server.print", create=True) as output:
            ws, welcome = await self.enter("SENSITIVE123", "Private Device")
            await ws.send_json({"type": "keepalive", "seq": 1})
            self.assertEqual(await ws.receive_json(timeout=2), {"type": "keepalive-ack", "seq": 1})
            await ws.close()
            await self.until(lambda: output.call_count == 1)
            raw = output.call_args.args[0]
            event = json.loads(raw)
            self.assertEqual(event["event"], "signal-socket-close")
            self.assertEqual(event["cause"], "normal-close")
            self.assertEqual(event["closeCode"], 1000)
            self.assertIsInstance(event["secondsSinceAckSent"], int)
            for secret in ("SENSITIVE123", "Private Device", welcome["id"], welcome["token"], welcome["generation"]):
                self.assertNotIn(secret, raw)

    async def test_creator_leaves_and_last_disconnect_releases_room_immediately(self):
        code = "TESTROOM26"
        a, a_info = await self.enter(code, "Creator")
        self.assertTrue(a_info["created"])
        b, b_info = await self.enter(code, "Member B")
        self.assertFalse(b_info["created"])
        self.assertEqual((await a.receive_json(timeout=2))["type"], "peer-online")
        c, c_info = await self.enter(code, "Member C")
        self.assertFalse(c_info["created"])
        self.assertEqual(len(c_info["peers"]), 2)
        self.assertEqual((await a.receive_json(timeout=2))["type"], "peer-online")
        self.assertEqual((await b.receive_json(timeout=2))["type"], "peer-online")
        room = self.registry.rooms[code]
        self.assertEqual(len(room.online()), 3)

        # Original creator can leave and B/C still communicate.
        await a.close()
        self.assertEqual((await b.receive_json(timeout=2))["type"], "peer-offline")
        self.assertEqual((await c.receive_json(timeout=2))["type"], "peer-offline")
        self.assertEqual(len(room.online()), 2)
        self.assertIs(self.registry.rooms[code], room)
        await b.send_json({"type": "signal", "to": c_info["id"],
                           "toGeneration": c_info["generation"],
                           "signal": {"type": "offer", "attempt": 1, "sdp": "test-offer"}})
        forwarded = await c.receive_json(timeout=2)
        self.assertEqual(forwarded["type"], "signal")
        self.assertEqual(forwarded["from"], b_info["id"])
        self.assertEqual(forwarded["signal"]["sdp"], "test-offer")

        await b.close()
        self.assertEqual((await c.receive_json(timeout=2))["type"], "peer-offline")
        self.assertIs(self.registry.rooms[code], room)
        await c.close()
        await self.until(lambda: code not in self.registry.rooms)

        # Re-entering the same code immediately creates a fresh room, even if
        # the browser offers a once-valid member session from the closed room.
        fresh, new_info = await self.enter(code, "Member B", b_info)
        self.assertTrue(new_info["created"])
        self.assertNotEqual(new_info["id"], b_info["id"])
        self.assertEqual(new_info["peers"], [])
        new_room = self.registry.rooms[code]
        self.assertIsNot(new_room, room)

        # While someone remains online, another former member can join. The
        # old room token must not revive a member ID from the destroyed room.
        rejoined, rejoined_info = await self.enter(code, "Creator", a_info)
        self.assertFalse(rejoined_info["created"])
        self.assertNotEqual(rejoined_info["id"], a_info["id"])
        self.assertEqual(len(rejoined_info["peers"]), 1)
        self.assertIs(self.registry.rooms[code], new_room)
        self.assertEqual((await fresh.receive_json(timeout=2))["type"], "peer-online")
        await fresh.close()
        await self.until(lambda: len(new_room.online()) == 1)
        self.assertIs(self.registry.rooms[code], new_room)
        await rejoined.close()
        await self.until(lambda: code not in self.registry.rooms)


class SignallingTests(AioHTTPTestCase):
    async def get_application(self):
        return create_app()

    async def test_keepalive_ack_is_signal_only_and_rejects_invalid_messages(self):
        origin = {"Origin": str(self.server.make_url("/"))[:-1]}
        ws = await self.client.ws_connect("/ws", headers=origin)
        await ws.send_json({"type": "enter", "code": "IDLER06", "name": "Single A"})
        welcome = await ws.receive_json(timeout=2)
        self.assertEqual(welcome["type"], "welcome")
        await ws.send_json({"type": "keepalive", "seq": 1})
        self.assertEqual(await ws.receive_json(timeout=2), {"type": "keepalive-ack", "seq": 1})
        await ws.send_json({"type": "keepalive", "seq": -1})
        self.assertEqual((await ws.receive_json(timeout=2))["type"], "error")
        await ws.send_json({"type": "keepalive", "seq": 2, "fileBytes": "must-not-allow"})
        self.assertEqual((await ws.receive_json(timeout=2))["type"], "error")
        await ws.close()

    async def test_room_members_signal_only_and_disconnect(self):
        origin = {"Origin": str(self.server.make_url("/"))[:-1]}
        a = await self.client.ws_connect("/ws", headers=origin)
        await a.send_json({"type": "enter", "code": "HELLO2026", "name": "Laptop"})
        welcome_a = await a.receive_json()
        self.assertEqual(welcome_a["code"], "HELLO2026")
        self.assertEqual(welcome_a["peers"], [])
        self.assertTrue(welcome_a["created"])
        b = await self.client.ws_connect("/ws", headers=origin)
        await b.send_json({"type": "enter", "code": "hello2026", "name": "Phone"})
        welcome_b = await b.receive_json()
        self.assertEqual(welcome_b["peers"][0]["name"], "Laptop")
        self.assertFalse(welcome_b["created"])
        self.assertEqual((await a.receive_json())["type"], "peer-online")
        await a.send_json({"type": "signal", "to": welcome_b["id"], "toGeneration": welcome_b["generation"],
                           "signal": {"type": "file-chunk", "data": "file bytes"}})
        error = await a.receive_json()
        self.assertEqual(error["type"], "error")
        await a.send_json({"type": "signal", "to": welcome_b["id"], "toGeneration": welcome_b["generation"],
                           "signal": {"type": "offer", "sdp": "fake sdp"}})
        forwarded = await b.receive_json()
        self.assertEqual(forwarded["type"], "signal")
        self.assertEqual(forwarded["from"], welcome_a["id"])
        await b.close()
        self.assertEqual((await a.receive_json())["type"], "peer-offline")
        await a.close()

    async def test_peer_online_precedes_welcome_and_immediate_first_offer(self):
        # The joining browser immediately offers after welcome. Ensure that an
        # already-present browser has received its peer-online notification
        # before the server can forward that offer on the same WebSocket.
        origin = {"Origin": str(self.server.make_url("/"))[:-1]}
        phone = await self.client.ws_connect("/ws", headers=origin)
        await phone.send_json({"type": "enter", "code": "FIRSTOFFER", "name": "Phone"})
        phone_welcome = await phone.receive_json()

        calls = []
        async def recorded_send(ws, payload):
            if payload.get("type") in ("peer-online", "welcome"):
                calls.append(payload["type"])
            return await send(ws, payload)

        pc = await self.client.ws_connect("/ws", headers=origin)
        with patch("server.send", new=recorded_send):
            await pc.send_json({"type": "enter", "code": "FIRSTOFFER", "name": "PC"})
            pc_welcome = await pc.receive_json()
            await pc.send_json({
                "type": "signal", "to": phone_welcome["id"],
                "toGeneration": phone_welcome["generation"],
                "signal": {"type": "offer", "attempt": 1, "sdp": "first-offer"},
            })
            presence = await phone.receive_json()
            offer = await phone.receive_json()

        self.assertEqual(calls, ["peer-online", "welcome"])
        self.assertEqual(presence["type"], "peer-online")
        self.assertEqual(presence["id"], pc_welcome["id"])
        self.assertEqual(presence["generation"], pc_welcome["generation"])
        self.assertEqual(offer["type"], "signal")
        self.assertEqual(offer["from"], pc_welcome["id"])
        self.assertEqual(offer["signal"]["sdp"], "first-offer")
        await pc.close()
        await phone.close()

    async def test_rapid_refresh_replaces_socket_and_rejects_stale_generation(self):
        origin = {"Origin": str(self.server.make_url("/"))[:-1]}
        a = await self.client.ws_connect("/ws", headers=origin)
        await a.send_json({"type": "enter", "code": "REJOIN", "name": "A"})
        a_join = await a.receive_json()
        b = await self.client.ws_connect("/ws", headers=origin)
        await b.send_json({"type": "enter", "code": "REJOIN", "name": "B"})
        first_b = await b.receive_json()
        original_online = await a.receive_json()
        self.assertEqual(original_online["type"], "peer-online")
        self.assertEqual(original_online["generation"], first_b["generation"])
        self.assertIs(original_online["resumed"], False)

        # The replacement arrives before the old websocket has fully closed.
        new_b = await self.client.ws_connect("/ws", headers=origin)
        await new_b.send_json({"type": "enter", "code": "REJOIN", "name": "B",
                               "id": first_b["id"], "token": first_b["token"]})
        offline = await a.receive_json()
        self.assertEqual(offline, {"type": "peer-offline", "id": first_b["id"],
                                   "generation": first_b["generation"]})
        resumed = await new_b.receive_json()
        self.assertEqual(resumed["id"], first_b["id"])
        self.assertNotEqual(resumed["generation"], first_b["generation"])
        online = await a.receive_json()
        self.assertEqual(online["type"], "peer-online")
        self.assertEqual(online["generation"], resumed["generation"])
        self.assertIs(online["resumed"], True)
        await asyncio.sleep(0.04)
        members = self.app["registry"].rooms["REJOIN"].online()
        self.assertEqual(len(members), 2)
        self.assertEqual({m.id for m in members}, {a_join["id"], first_b["id"]})

        # An old ICE/SDP target cannot contaminate the replacement socket.
        await a.send_json({"type": "signal", "to": first_b["id"],
                           "toGeneration": first_b["generation"],
                           "signal": {"type": "offer", "sdp": "stale"}})
        denied = await a.receive_json()
        self.assertEqual(denied["type"], "peer-unavailable")
        self.assertEqual(denied["generation"], first_b["generation"])

        await a.send_json({"type": "signal", "to": first_b["id"],
                           "toGeneration": resumed["generation"],
                           "signal": {"type": "offer", "sdp": "new"}})
        forwarded = await new_b.receive_json()
        self.assertEqual(forwarded["type"], "signal")
        self.assertEqual(forwarded["fromGeneration"], a_join["generation"])
        self.assertEqual(forwarded["signal"]["sdp"], "new")
        await a.close()
        await new_b.close()
        await b.close()

    async def test_device_rename_broadcast_preserves_member_identity(self):
        origin = {"Origin": str(self.server.make_url("/"))[:-1]}
        a = await self.client.ws_connect("/ws", headers=origin)
        await a.send_json({"type": "enter", "code": "TESTNAME", "name": "Default-A"})
        first = await a.receive_json()
        self.assertEqual(first["name"], "Default-A")
        b = await self.client.ws_connect("/ws", headers=origin)
        await b.send_json({"type": "enter", "code": "TESTNAME", "name": "Default-B"})
        await b.receive_json()
        await a.receive_json()  # peer-online
        await a.send_json({"type": "rename", "name": "Laptop-New"})
        notification = await b.receive_json()
        self.assertEqual(notification, {"type": "peer-name", "id": first["id"], "name": "Laptop-New"})
        c = await self.client.ws_connect("/ws", headers=origin)
        await c.send_json({"type": "enter", "code": "TESTNAME", "name": "Device-C"})
        joined = await c.receive_json()
        self.assertIn({"id": first["id"], "name": "Laptop-New",
                       "generation": first["generation"]}, joined["peers"])
        await a.close()
        await b.close()
        await c.close()

    async def test_ice_end_of_candidates_is_forwarded_without_enabling_relay(self):
        origin = {"Origin": str(self.server.make_url("/"))[:-1]}
        a = await self.client.ws_connect("/ws", headers=origin)
        await a.send_json({"type": "enter", "code": "EOCROOM", "name": "A"})
        await a.receive_json()
        b = await self.client.ws_connect("/ws", headers=origin)
        await b.send_json({"type": "enter", "code": "EOCROOM", "name": "B"})
        b_welcome = await b.receive_json()
        await a.receive_json()  # peer-online
        await a.send_json({"type": "signal", "to": b_welcome["id"], "toGeneration": b_welcome["generation"], "signal": {
            "type": "candidate", "candidate": {"candidate": "", "sdpMid": "0", "sdpMLineIndex": 0}}})
        forwarded = await b.receive_json()
        self.assertEqual(forwarded["signal"]["candidate"]["candidate"], "")
        # Valid host candidates may end with "typ host" (no trailing space),
        # and include mDNS/IPv6 addresses, TCP transport and ICE extensions.
        host = "candidate:1 1 udp 100 192.168.1.5 5555 typ host"
        valid = (
            host,
            host + " generation 0",
            "candidate:2 1 UDP 2113937151 abc123.local 58555 typ host network-id 1",
            "candidate:3 1 udp 100 2001:db8::1 5555 typ host",
            "candidate:4 1 tcp 1518280447 device.local 9 typ host tcptype passive",
        )
        for raw in valid:
            await a.send_json({"type": "signal", "to": b_welcome["id"], "toGeneration": b_welcome["generation"], "signal": {
                "type": "candidate", "candidate": {"candidate": raw, "sdpMid": "0"}}})
            self.assertEqual((await b.receive_json())["signal"]["candidate"]["candidate"], raw)

        # An unrelated later "typ host" token must not camouflage the actual
        # non-host candidate type or a missing candidate grammar prefix.
        invalid = (
            "candidate:1 1 udp 1 203.0.113.1 11111 typ srflx",
            "candidate:1 1 udp 1 203.0.113.1 11111 typ relay raddr 0.0.0.0 rport 9 typ host",
            "candidate:1 1 udp 1 203.0.113.1 11111 typ srflx generation 0 typ host",
            "candidate:1 1 udp 1 203.0.113.1 11111 typ host-extra",
            "candidate:1 1 typ host 203.0.113.1 11111 typ relay",
            host + " generation 0\n",
            host + "\r\n",
        )
        for raw in invalid:
            await a.send_json({"type": "signal", "to": b_welcome["id"], "toGeneration": b_welcome["generation"], "signal": {
                "type": "candidate", "candidate": {"candidate": raw, "sdpMid": "0"}}})
            self.assertEqual((await a.receive_json(timeout=2))["type"], "error")

        # A valid final candidate must be the next message received by B:
        # otherwise a forbidden candidate leaked into the forwarded queue.
        await a.send_json({"type": "signal", "to": b_welcome["id"], "toGeneration": b_welcome["generation"], "signal": {
            "type": "candidate", "candidate": {"candidate": host, "sdpMid": "0"}}})
        self.assertEqual((await b.receive_json(timeout=2))["signal"]["candidate"]["candidate"], host)
        await a.close()
        await b.close()

    async def test_cross_type_signal_fields_are_rejected_without_relay(self):
        origin = {"Origin": str(self.server.make_url("/"))[:-1]}
        a = await self.client.ws_connect("/ws", headers=origin)
        await a.send_json({"type": "enter", "code": "STRICTSIGNAL", "name": "A"})
        a_welcome = await a.receive_json()
        b = await self.client.ws_connect("/ws", headers=origin)
        await b.send_json({"type": "enter", "code": "STRICTSIGNAL", "name": "B"})
        b_welcome = await b.receive_json()
        await a.receive_json()  # peer-online

        invalid = (
            {"type": "offer", "attempt": 1, "sdp": "v=0", "candidate": {"candidate": ""}},
            {"type": "answer", "attempt": 1, "sdp": "v=0", "candidate": "extra payload"},
            {"type": "candidate", "attempt": 1, "candidate": {"candidate": ""}, "sdp": "extra payload"},
        )
        for payload in invalid:
            with self.subTest(kind=payload["type"]):
                await a.send_json({"type": "signal", "to": b_welcome["id"],
                                   "toGeneration": b_welcome["generation"], "signal": payload})
                error = await a.receive_json(timeout=2)
                self.assertEqual(error["type"], "error")
                self.assertIn("多余字段", error["message"])

        # If any forbidden payload was relayed, it would appear before this
        # valid offer in B's WebSocket queue.
        valid = {"type": "offer", "attempt": 1, "sdp": "v=0"}
        await a.send_json({"type": "signal", "to": b_welcome["id"],
                           "toGeneration": b_welcome["generation"], "signal": valid})
        forwarded = await b.receive_json(timeout=2)
        self.assertEqual(forwarded["type"], "signal")
        self.assertEqual(forwarded["from"], a_welcome["id"])
        self.assertEqual(forwarded["signal"], valid)
        await a.close()
        await b.close()

    async def test_stalled_ice_retry_signalling_and_attempt_rejection(self):
        origin = {"Origin": str(self.server.make_url("/"))[:-1]}
        a = await self.client.ws_connect("/ws", headers=origin)
        await a.send_json({"type": "enter", "code": "ICERETRY", "name": "A"})
        a_welcome = await a.receive_json()
        b = await self.client.ws_connect("/ws", headers=origin)
        await b.send_json({"type": "enter", "code": "ICERETRY", "name": "B"})
        b_welcome = await b.receive_json()
        await a.receive_json()  # peer-online

        await b.send_json({"type": "signal", "to": a_welcome["id"],
                           "toGeneration": a_welcome["generation"],
                           "signal": {"type": "retry", "attempt": 1}})
        forwarded = await a.receive_json()
        self.assertEqual(forwarded["type"], "signal")
        self.assertEqual(forwarded["fromGeneration"], b_welcome["generation"])
        self.assertEqual(forwarded["signal"], {"type": "retry", "attempt": 1})

        await a.send_json({"type": "signal", "to": b_welcome["id"],
                           "toGeneration": b_welcome["generation"],
                           "signal": {"type": "offer", "attempt": 2, "sdp": "retry-sdp"}})
        forwarded = await b.receive_json()
        self.assertEqual(forwarded["signal"]["attempt"], 2)

        # The fourth attempt reverses offerer/answerer roles, but still carries
        # only an ICE retry or host-only SDP/candidates through signalling.
        await a.send_json({"type": "signal", "to": b_welcome["id"],
                           "toGeneration": b_welcome["generation"],
                           "signal": {"type": "retry", "attempt": 4}})
        forwarded = await b.receive_json()
        self.assertEqual(forwarded["signal"], {"type": "retry", "attempt": 4})
        await b.send_json({"type": "signal", "to": a_welcome["id"],
                           "toGeneration": a_welcome["generation"],
                           "signal": {"type": "offer", "attempt": 4, "sdp": "reverse-offer"}})
        forwarded = await a.receive_json()
        self.assertEqual(forwarded["signal"]["attempt"], 4)

        for payload in (
            {"type": "retry", "attempt": -1},
            {"type": "retry", "attempt": True},
            {"type": "retry", "attempt": 5},
            {"type": "offer", "attempt": 5, "sdp": "invalid"},
            {"type": "retry", "attempt": 1, "sdp": "extra"},
        ):
            await a.send_json({"type": "signal", "to": b_welcome["id"],
                               "toGeneration": b_welcome["generation"], "signal": payload})
            self.assertEqual((await a.receive_json())["type"], "error")
        await a.close()
        await b.close()

    async def test_checksum_module_is_served(self):
        response = await self.client.get("/static/checksum.js")
        self.assertEqual(response.status, 200)
        self.assertIn("verifySha256", await response.text())

    async def test_pinned_checksum_vendor_modules_are_served_with_safe_mime(self):
        prefix = "/static/vendor/js-sha256/"
        for name in ("core.mjs", "shared.mjs"):
            response = await self.client.get(prefix + name)
            self.assertEqual(response.status, 200)
            self.assertEqual(response.content_type, "text/javascript")
            self.assertEqual(response.headers["X-Content-Type-Options"], "nosniff")
            self.assertIn("script-src 'self'", response.headers["Content-Security-Policy"])
            self.assertIn("export", await response.text())
        license_response = await self.client.get(prefix + "LICENSE.txt")
        self.assertEqual(license_response.status, 200)
        self.assertIn("MIT License", await license_response.text())
        self.assertEqual((await self.client.get(prefix + "not-allowed.js")).status, 404)

    async def test_stream_modules_served_same_origin(self):
        response = await self.client.get("/static/stream-protocol.js")
        self.assertEqual(response.status, 200)
        self.assertIn("createStreamSendWindow", await response.text())
        response = await self.client.get("/static/stream-receive.js")
        self.assertEqual(response.status, 200)
        self.assertIn("createStreamReceiver", await response.text())

    async def test_device_name_module_is_served(self):
        response = await self.client.get("/static/device-name.js")
        self.assertEqual(response.status, 200)
        self.assertIn("generateDeviceName", await response.text())

    async def test_public_room_code_suggestion_has_a_rolling_ip_limit(self):
        for _ in range(SUGGEST_RATE_LIMIT):
            response = await self.client.get("/api/suggest-code")
            self.assertEqual(response.status, 200)
        blocked = await self.client.get("/api/suggest-code")
        self.assertEqual(blocked.status, 429)
        self.assertEqual(blocked.headers["Retry-After"], "60")
        self.assertEqual(len(self.app["registry"].rooms), 0,
                         "suggestions never reserve a room")
        health = await self.client.get("/health")
        self.assertEqual(health.status, 200)

        # Expiring the previous window must allow a fresh suggestion.
        attempts = next(iter(self.app["suggest_rate"].values()))
        attempts.clear()
        attempts.append(time.monotonic() - 61)
        resumed = await self.client.get("/api/suggest-code")
        self.assertEqual(resumed.status, 200)

    async def test_room_code_suggestion_is_not_occupied_and_module_is_served(self):
        first = await self.client.get("/api/suggest-code")
        self.assertEqual(first.status, 200)
        code = (await first.json())["code"]
        self.assertRegex(code, r"^\d{4}$")
        self.assertNotIn(code, self.app["registry"].rooms)
        module = await self.client.get("/static/room-code.js")
        self.assertEqual(module.status, 200)
        self.assertIn("generateRandomRoomCode", await module.text())

    async def test_simultaneous_enter_same_code_stays_one_room(self):
        origin = {"Origin": str(self.server.make_url("/"))[:-1]}
        a = await self.client.ws_connect("/ws", headers=origin)
        b = await self.client.ws_connect("/ws", headers=origin)
        await asyncio.gather(
            a.send_json({"type": "enter", "code": "4488", "name": "A"}),
            b.send_json({"type": "enter", "code": "4488", "name": "B"}),
        )
        responses = []
        for ws in (a, b):
            for _ in range(2):
                msg = await ws.receive_json(timeout=2)
                if msg["type"] == "welcome":
                    responses.append(msg)
                    break
        self.assertEqual(sorted(response["created"] for response in responses), [False, True])
        self.assertEqual(len(self.app["registry"].rooms), 1)
        self.assertEqual(len(self.app["registry"].rooms["4488"].online()), 2)
        await a.close()
        await b.close()

    async def test_no_binary_relay_and_host_candidate_only(self):
        origin = {"Origin": str(self.server.make_url("/"))[:-1]}
        a = await self.client.ws_connect("/ws", headers=origin)
        await a.send_json({"type": "enter", "code": "ROOM9999", "name": "PC"})
        await a.receive_json()
        await a.send_bytes(b"This is a file byte payload")
        self.assertEqual((await a.receive_json())["type"], "error")
        await a.send_json({"type": "signal", "to": "missing", "toGeneration": "old",
                           "signal": {"type": "offer", "sdp": "abc"}})
        unavailable = await a.receive_json()
        self.assertEqual(unavailable["type"], "peer-unavailable")
        self.assertEqual(unavailable["id"], "missing")
        await a.close()

    async def test_new_room_after_last_disconnect_and_origin_rejection(self):
        origin = {"Origin": str(self.server.make_url("/"))[:-1]}
        a = await self.client.ws_connect("/ws", headers=origin)
        await a.send_json({"type": "enter", "code": "5832", "name": "PC"})
        original = await a.receive_json()
        await a.close()
        for _ in range(100):
            if "5832" not in self.app["registry"].rooms:
                break
            await asyncio.sleep(0.01)
        self.assertNotIn("5832", self.app["registry"].rooms)
        rejoined = await self.client.ws_connect("/ws", headers=origin)
        await rejoined.send_json({"type": "enter", "code": original["code"], "name": "PC",
                                  "id": original["id"], "token": original["token"]})
        response = await rejoined.receive_json()
        self.assertEqual(response["type"], "welcome")
        self.assertNotEqual(response["id"], original["id"])
        self.assertTrue(response["created"])
        await rejoined.close()
        bad = await self.client.get("/ws", headers={"Origin": "https://attacker.example"})
        self.assertEqual(bad.status, 403)


class RenderClientIpRateIntegrationTests(AioHTTPTestCase):
    async def get_application(self):
        return create_app(trust_render_proxy=True)

    async def test_separate_visitors_do_not_share_suggestion_limit(self):
        a = {"CF-Connecting-IP": "198.51.100.10", "X-Forwarded-For": "203.0.113.99"}
        b = {"CF-Connecting-IP": "198.51.100.11", "X-Forwarded-For": "203.0.113.99"}
        for _ in range(SUGGEST_RATE_LIMIT):
            self.assertEqual((await self.client.get("/api/suggest-code", headers=a)).status, 200)
        self.assertEqual((await self.client.get("/api/suggest-code", headers=a)).status, 429)
        self.assertEqual((await self.client.get("/api/suggest-code", headers=b)).status, 200)
        self.assertEqual(len(self.app["suggest_rate"]["198.51.100.10"]), SUGGEST_RATE_LIMIT)
        self.assertEqual(len(self.app["suggest_rate"]["198.51.100.11"]), 1)
        self.assertNotIn("203.0.113.99", self.app["suggest_rate"],
                         "spoofable X-Forwarded-For must not become a rate key")


    async def test_render_websocket_join_rate_is_per_visitor_not_forwarded_for(self):
        origin = {"Origin": str(self.server.make_url("/"))[:-1]}
        a = {**origin, "CF-Connecting-IP": "198.51.100.10",
             "X-Forwarded-For": "203.0.113.99"}
        b = {**origin, "CF-Connecting-IP": "198.51.100.11",
             "X-Forwarded-For": "203.0.113.99"}
        # Same reverse-proxy socket and spoofable XFF; A's repeated joins
        # must not consume B's independent rate budget.
        for _ in range(15):
            ws = await self.client.ws_connect("/ws", headers=a)
            await ws.send_json({"type": "enter", "code": "PROXYRATE", "name": "A"})
            self.assertEqual((await ws.receive_json(timeout=2))["type"], "welcome")
            await ws.close()
        blocked = await self.client.ws_connect("/ws", headers=a)
        await blocked.send_json({"type": "enter", "code": "PROXYRATE", "name": "A"})
        response = await blocked.receive_json(timeout=2)
        self.assertEqual(response["type"], "error")
        self.assertIn("过于频繁", response["message"])
        # Additional rejected enter attempts cannot inflate the room
        # admission deque or extend the rolling window.
        for _ in range(8):
            await blocked.send_json({"type":"enter","code":"PROXYRATE","name":"A"})
            self.assertIn("过于频繁",(await blocked.receive_json(timeout=2))["message"])
        self.assertEqual(len(self.app["join_rate"]["198.51.100.10"]), JOIN_RATE_LIMIT)
        await blocked.close()

        independent = await self.client.ws_connect("/ws", headers=b)
        await independent.send_json({"type": "enter", "code": "PROXYRATE", "name": "B"})
        self.assertEqual((await independent.receive_json(timeout=2))["type"], "welcome")
        await independent.close()
        self.assertEqual(len(self.app["join_rate"]["198.51.100.10"]), JOIN_RATE_LIMIT)
        self.assertEqual(len(self.app["join_rate"]["198.51.100.11"]), 1)
        self.assertNotIn("203.0.113.99", self.app["join_rate"])
        # Explicitly age admitted entries, not the rejected requests.
        self.app["join_rate"]["198.51.100.10"] = deque([time.monotonic() - 61] * JOIN_RATE_LIMIT)
        recovered = await self.client.ws_connect("/ws",headers=a)
        await recovered.send_json({"type":"enter","code":"PROXYRATE","name":"A"})
        self.assertEqual((await recovered.receive_json(timeout=2))["type"],"welcome")
        self.assertEqual(len(self.app["join_rate"]["198.51.100.10"]),1)
        await recovered.close()

    async def test_render_aggregate_message_budget_is_bounded_and_per_ip(self):
        origin = {"Origin": str(self.server.make_url("/"))[:-1]}
        ip_a, ip_b = "198.51.100.10", "198.51.100.11"
        sockets = []
        try:
            with patch("server.IP_MESSAGE_RATE_LIMIT", 4):
                for ip, code in ((ip_a, "BUDGETA"), (ip_a, "BUDGETB"), (ip_b, "BUDGETC")):
                    ws = await self.client.ws_connect("/ws", headers={**origin, "CF-Connecting-IP": ip})
                    sockets.append(ws)
                    await ws.send_json({"type": "enter", "code": code, "name": "Device"})
                    self.assertEqual((await ws.receive_json(timeout=2))["type"], "welcome")
                first, second, independent = sockets
                for ws in (first, second):
                    await ws.send_json({"type": "keepalive", "seq": 1})
                    self.assertEqual(await ws.receive_json(timeout=2),
                                     {"type": "keepalive-ack", "seq": 1})
                for ws in (first, second):
                    await ws.send_json({"type": "keepalive", "seq": 2})
                    self.assertIn("过于频繁", (await ws.receive_json(timeout=2))["message"])
                    self.assertIn((await ws.receive(timeout=2)).type,
                                  (WSMsgType.CLOSE, WSMsgType.CLOSED))
                self.assertEqual(len(self.app["rate"][ip_a]), 4)
                await independent.send_json({"type": "keepalive", "seq": 1})
                self.assertEqual(await independent.receive_json(timeout=2),
                                 {"type": "keepalive-ack", "seq": 1})
                # Old aggregate entries expire instead of permanently blocking the IP.
                self.app["rate"][ip_a] = deque([time.monotonic() - 61])
                recovered = await self.client.ws_connect("/ws", headers={**origin, "CF-Connecting-IP": ip_a})
                sockets.append(recovered)
                await recovered.send_json({"type": "enter", "code": "BUDGETD", "name": "Recovered"})
                self.assertEqual((await recovered.receive_json(timeout=2))["type"], "welcome")
                self.assertEqual(len(self.app["rate"][ip_a]), 1)
        finally:
            for ws in sockets:
                await ws.close()

    async def test_render_websocket_upgrade_rate_is_per_visitor(self):
        origin = {"Origin": str(self.server.make_url("/"))[:-1]}
        a = {**origin, "CF-Connecting-IP": "198.51.100.10",
             "X-Forwarded-For": "203.0.113.99"}
        b = {**origin, "CF-Connecting-IP": "198.51.100.11",
             "X-Forwarded-For": "203.0.113.99"}
        with patch("server.WS_UPGRADE_RATE_LIMIT", 2):
            first = await self.client.ws_connect("/ws", headers=a)
            second = await self.client.ws_connect("/ws", headers=a)
            with self.assertRaises(WSServerHandshakeError) as rejected:
                await self.client.ws_connect("/ws", headers=a)
            self.assertEqual(rejected.exception.status, 429)
            separate = await self.client.ws_connect("/ws", headers=b)
            self.assertFalse(separate.closed)
            await first.close()
            await second.close()
            await separate.close()
        self.assertEqual(len(self.app["ws_upgrade_rate"]["198.51.100.10"]), 2)
        self.assertEqual(len(self.app["ws_upgrade_rate"]["198.51.100.11"]), 1)
        self.assertNotIn("203.0.113.99", self.app["ws_upgrade_rate"])


if __name__ == "__main__":
    unittest.main()


class FreshServiceInstanceTests(unittest.IsolatedAsyncioTestCase):
    async def test_fresh_instance_does_not_restore_previous_room_credentials(self):
        # Two real local aiohttp service instances with independent registries.
        # This models process-local state loss; not hosted Render restart timing.
        async with TestClient(TestServer(create_app())) as first:
            origin = {"Origin":str(first.make_url("/"))[:-1]}
            ws = await first.ws_connect("/ws",headers=origin)
            await ws.send_json({"type":"enter","code":"RESTART26","name":"Device"})
            before = await ws.receive_json(timeout=2)
            self.assertEqual(before["type"],"welcome")
            self.assertTrue(before["created"])
            await ws.close()
        async with TestClient(TestServer(create_app())) as second:
            origin = {"Origin":str(second.make_url("/"))[:-1]}
            ws = await second.ws_connect("/ws",headers=origin)
            await ws.send_json({"type":"enter","code":before["code"],"name":"Device",
                "id":before["id"],"token":before["token"]})
            after = await ws.receive_json(timeout=2)
            self.assertEqual(after["type"],"welcome")
            self.assertTrue(after["created"])
            self.assertEqual(after["peers"],[])
            for field in ("id","token","generation"):
                self.assertNotEqual(before[field],after[field])
            self.assertEqual((await second.get("/health")).status,200)
            await ws.close()
