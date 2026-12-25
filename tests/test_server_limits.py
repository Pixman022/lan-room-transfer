"""Bounded process-resource tests. All connections are local aiohttp fixtures."""
import asyncio
import time
import unittest
import json
from collections import deque
from types import SimpleNamespace
from unittest.mock import patch

from aiohttp import WSMsgType, WSServerHandshakeError
from aiohttp.test_utils import TestClient, TestServer
from server import RoomRegistry, create_app, ws_handler


class RoomCapacityTests(unittest.TestCase):
    def test_cap_blocks_only_new_rooms_and_preserves_resume(self):
        class Socket:
            closed = False

        registry = RoomRegistry()
        registry.max_rooms = 1
        room, a, _ = registry.enter("ROOMONE", "A", Socket())
        # An independent room cannot consume another slot while full.
        with self.assertRaises(ValueError):
            registry.enter("ROOMTWO", "B", Socket())
        room_b, b, created = registry.enter("ROOMONE", "B", Socket())
        self.assertIs(room_b, room)
        self.assertFalse(created)
        old_b = b.ws
        _, same_b, _ = registry.enter("ROOMONE", "B", Socket(), b.id, b.token)
        self.assertIs(same_b, b)
        registry.leave(room, b, old_b)
        self.assertEqual(len(room.online()), 2)
        # A stale resume token follows the existing fresh-member path, not a
        # resurrected identity, and cannot bypass a new-room capacity check.
        _, fresh, _ = registry.enter("ROOMONE", "Fresh", Socket(), b.id, "invalid")
        self.assertNotEqual(fresh.id, b.id)
        with self.assertRaises(ValueError):
            registry.enter("ROOMTWO", "Fresh", Socket(), b.id, b.token)
        for member in (a, b, fresh):
            registry.leave(room, member, member.ws)
        resumed, _, created = registry.enter("ROOMTWO", "Fresh", Socket(), b.id, b.token)
        self.assertTrue(created)
        self.assertEqual(resumed.code, "ROOMTWO")
        self.assertEqual(len(registry.rooms), 1)


class GlobalSocketCapacityTests(unittest.IsolatedAsyncioTestCase):
    async def wait_slots(self, app, active, pending):
        for _ in range(100):
            if app["ws_slots"] == {"active": active, "pending": pending}:
                return
            await asyncio.sleep(0.01)
        self.assertEqual(app["ws_slots"], {"active": active, "pending": pending})

    async def test_pending_and_active_caps_reclaim_slots_and_preserve_room(self):
        app = create_app(trust_render_proxy=True)
        app["max_active_ws"], app["max_pending_ws"] = 3, 1
        async with TestClient(TestServer(app)) as client:
            origin = str(client.make_url("/"))[:-1]

            async def connect(index):
                return await client.ws_connect("/ws", headers={
                    "Origin": origin, "CF-Connecting-IP": f"198.51.100.{index}"})

            async def denied(index):
                with self.assertRaises(WSServerHandshakeError) as error:
                    await connect(index)
                self.assertEqual(error.exception.status, 429)

            # Concurrent reservations must not exceed the pending ceiling.
            results = await asyncio.gather(connect(1), connect(2), return_exceptions=True)
            sockets = [item for item in results if not isinstance(item, Exception)]
            try:
                self.assertEqual(len(sockets), 1)
                errors = [item for item in results if isinstance(item, Exception)]
                self.assertEqual(len(errors), 1)
                self.assertIsInstance(errors[0], WSServerHandshakeError)
                self.assertEqual(errors[0].status, 429)
                a = sockets[0]
                await a.send_json({"type": "enter", "code": "GLOBAL", "name": "A"})
                self.assertEqual((await a.receive_json(timeout=2))["type"], "welcome")
                await self.wait_slots(app, 1, 0)
                b = await connect(3)
                sockets.append(b)
                await denied(4)
                await b.send_json({"type": "enter", "code": "GLOBAL", "name": "B"})
                b_welcome = await b.receive_json(timeout=2)
                self.assertEqual(b_welcome["type"], "welcome")
                self.assertEqual((await a.receive_json(timeout=2))["type"], "peer-online")
                c = await connect(5)
                sockets.append(c)
                await c.send_json({"type": "enter", "code": "OTHER", "name": "C"})
                self.assertEqual((await c.receive_json(timeout=2))["type"], "welcome")
                await self.wait_slots(app, 3, 0)
                await denied(6)
                # The already admitted sockets continue normally at the cap.
                await a.send_json({"type": "keepalive", "seq": 1})
                self.assertEqual(await a.receive_json(timeout=2), {"type": "keepalive-ack", "seq": 1})
                self.assertEqual((await client.get("/health")).status, 200)
                await b.close()
                self.assertEqual((await a.receive_json(timeout=2))["type"], "peer-offline")
                await self.wait_slots(app, 2, 0)
                b_new = await connect(7)
                sockets.append(b_new)
                await b_new.send_json({"type": "enter", "code": "GLOBAL", "name": "B",
                                       "id": b_welcome["id"], "token": b_welcome["token"]})
                # Resume announces old generation offline, then new generation online.
                resumed = await b_new.receive_json(timeout=2)
                self.assertEqual(resumed["type"], "welcome")
                self.assertEqual(resumed["id"], b_welcome["id"])
                self.assertNotEqual(resumed["generation"], b_welcome["generation"])
                self.assertEqual((await a.receive_json(timeout=2))["type"], "peer-offline")
                self.assertEqual((await a.receive_json(timeout=2))["type"], "peer-online")
                await self.wait_slots(app, 3, 0)
            finally:
                for socket in sockets:
                    await socket.close()
            await self.wait_slots(app, 0, 0)

    async def test_invalid_origin_invalid_entry_and_timeout_reclaim(self):
        app = create_app()
        app["max_active_ws"], app["max_pending_ws"] = 1, 1
        async with TestClient(TestServer(app)) as client:
            origin = str(client.make_url("/"))[:-1]
            with self.assertRaises(WSServerHandshakeError) as error:
                await client.ws_connect("/ws", headers={"Origin": "https://invalid.example"})
            self.assertEqual(error.exception.status, 403)
            with patch("server.WS_ENTRY_TIMEOUT_SECONDS", 0.15):
                a = await client.ws_connect("/ws", headers={"Origin": origin})
            try:
                await a.send_json({"type": "enter", "code": "-", "name": "A"})
                self.assertEqual((await a.receive_json(timeout=2))["type"], "error")
                with self.assertRaises(WSServerHandshakeError):
                    await client.ws_connect("/ws", headers={"Origin": origin})
                expired = await a.receive(timeout=2)
                self.assertIn(expired.type, (WSMsgType.CLOSE, WSMsgType.CLOSED))
            finally:
                await a.close()
            await self.wait_slots(app, 0, 0)
            # Explicit close before entry must reclaim the same reservation too.
            b = await client.ws_connect("/ws", headers={"Origin": origin})
            await b.close()
            await self.wait_slots(app, 0, 0)


    async def test_prepare_failure_and_handler_cancellation_reclaim(self):
        app = create_app()
        app["max_active_ws"], app["max_pending_ws"] = 1, 1
        async with TestClient(TestServer(app)) as client:
            origin = str(client.make_url("/"))[:-1]
            response = await client.get("/ws", headers={"Origin": origin})
            self.assertEqual(response.status, 400)
            response.release()
            await self.wait_slots(app, 0, 0)
        # Cancellation between reservation and handshake completion also
        # reclaims both slots, even though neither Socket nor room existed.
        app = create_app(origin="https://test.example")
        app["max_active_ws"], app["max_pending_ws"] = 1, 1
        request = SimpleNamespace(app=app, headers={"Origin": "https://test.example"},
                                  remote="192.0.2.11")
        entered = asyncio.Event()
        async def pending_session(*_):
            entered.set()
            await asyncio.Event().wait()
        with patch("server.ws_session", side_effect=pending_session):
            running = asyncio.create_task(ws_handler(request))
            await asyncio.wait_for(entered.wait(), timeout=2)
            self.assertEqual(app["ws_slots"], {"active": 1, "pending": 1})
            running.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await running
        await self.wait_slots(app, 0, 0)


    async def test_admitted_handler_cancellation_releases_room_member_and_timer(self):
        # Force cancellation after a member is admitted without using a
        # production socket or relying on aiohttp's transport shutdown timing.
        app = create_app(origin="https://test.example")
        request = SimpleNamespace(app=app, headers={"Origin": "https://test.example"},
                                  remote="192.0.2.11")
        received = asyncio.Event()

        class FixtureSocket:
            prepared = False
            closed = False
            close_code = None
            def exception(self):
                return None
            async def prepare(self, _):
                self.prepared = True
            async def close(self, **_):
                self.closed = True
            async def send_json(self, message):
                if message["type"] == "welcome":
                    received.set()
            async def __aiter__(self):
                yield SimpleNamespace(type=WSMsgType.TEXT, data=json.dumps(
                    {"type": "enter", "code": "CANCELLED", "name": "Fixture"}))
                await asyncio.Event().wait()

        ws = FixtureSocket()
        with patch("server.web.WebSocketResponse", return_value=ws), patch("server.print", create=True) as output:
            task = asyncio.create_task(ws_handler(request))
            await asyncio.wait_for(received.wait(), timeout=2)
            self.assertEqual(app["ws_slots"], {"active": 1, "pending": 0})
            self.assertIn("CANCELLED", app["registry"].rooms)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            output.assert_called_once()
            self.assertEqual(json.loads(output.call_args.args[0]), {
                "event": "signal-socket-close", "cause": "abnormal-close",
                "closeCode": None, "secondsSinceAckSent": None,
            })
        self.assertTrue(ws.closed)
        self.assertNotIn("CANCELLED", app["registry"].rooms)
        await self.wait_slots(app, 0, 0)

    async def test_join_and_message_rate_key_caps_deny_without_allocating(self):
        app = create_app(trust_render_proxy=True)
        app["max_rate_keys"] = 1
        async with TestClient(TestServer(app)) as client:
            origin = str(client.make_url("/"))[:-1]
            headers = {"Origin": origin, "CF-Connecting-IP": "198.51.100.20"}
            for kind in ("join_rate", "rate"):
                # Set a synthetic active window for a different visitor.
                app[kind]["198.51.100.21"] = deque([time.monotonic()])
                ws = await client.ws_connect("/ws", headers=headers)
                await ws.send_json({"type": "enter", "code": "NEWROOM", "name": "A"})
                error = await ws.receive_json(timeout=2)
                self.assertEqual(error["type"], "error")
                self.assertEqual(set(app[kind]), {"198.51.100.21"})
                self.assertEqual(len(app["registry"].rooms), 0)
                await ws.close()
                await self.wait_slots(app, 0, 0)
                app["rate"].clear()
                app["join_rate"].clear()


    async def test_capacity_denial_no_log_and_failed_admitted_log_reclaims_slot(self):
        app = create_app(max_active_ws=1, max_pending_ws=1)
        async with TestClient(TestServer(app)) as client:
            origin = {"Origin": str(client.make_url("/"))[:-1]}
            with patch("server.print", create=True, side_effect=BrokenPipeError) as output:
                a = await client.ws_connect("/ws", headers=origin)
                await self.wait_slots(app, 1, 1)
                with self.assertRaises(WSServerHandshakeError) as denied:
                    await client.ws_connect("/ws", headers=origin)
                self.assertEqual(denied.exception.status, 429)
                output.assert_not_called()
                await a.send_json({"type": "enter", "code": "PRIVATE", "name": "Private Fixture"})
                welcome = await a.receive_json(timeout=2)
                self.assertEqual(welcome["type"], "welcome")
                await self.wait_slots(app, 1, 0)
                with self.assertRaises(WSServerHandshakeError) as denied:
                    await client.ws_connect("/ws", headers=origin)
                self.assertEqual(denied.exception.status, 429)
                output.assert_not_called()
                await a.send_json({"type": "keepalive", "seq": 1})
                self.assertEqual(await a.receive_json(timeout=2), {"type": "keepalive-ack", "seq": 1})
                await a.close()
                await self.wait_slots(app, 0, 0)
                self.assertNotIn("PRIVATE", app["registry"].rooms)
                output.assert_called_once()
                raw = output.call_args.args[0]
                event = json.loads(raw)
                self.assertEqual(set(event), {"event", "cause", "closeCode", "secondsSinceAckSent"})
                self.assertEqual(event["event"], "signal-socket-close")
                self.assertEqual(event["cause"], "normal-close")
                self.assertIsInstance(event["secondsSinceAckSent"], int)
                for private in ("PRIVATE", "Private Fixture", welcome["id"], welcome["token"], welcome["generation"]):
                    self.assertNotIn(private, raw)
                # Despite logging failure, a new room can now consume the released slot.
                new = await client.ws_connect("/ws", headers=origin)
                await new.send_json({"type": "enter", "code": "PRIVATE", "name": "New"})
                self.assertTrue((await new.receive_json(timeout=2))["created"])
                await new.close()
                await self.wait_slots(app, 0, 0)
                self.assertEqual(output.call_count, 2)

    async def test_admitted_replacement_at_capacity_logs_old_once_keeps_new_member(self):
        app = create_app(max_active_ws=2, max_pending_ws=1, max_rooms=1)
        async with TestClient(TestServer(app)) as client:
            origin = {"Origin": str(client.make_url("/"))[:-1]}
            with patch("server.print", create=True) as output:
                old = await client.ws_connect("/ws", headers=origin)
                await old.send_json({"type": "enter", "code": "REPLACE", "name": "A"})
                before = await old.receive_json(timeout=2)
                self.assertEqual(before["type"], "welcome")
                new = await client.ws_connect("/ws", headers=origin)
                await new.send_json({"type": "enter", "code": "REPLACE", "name": "A",
                                     "id": before["id"], "token": before["token"]})
                after = await new.receive_json(timeout=2)
                self.assertEqual(after["id"], before["id"])
                self.assertNotEqual(after["generation"], before["generation"])
                self.assertIn((await old.receive(timeout=2)).type, (WSMsgType.CLOSE, WSMsgType.CLOSED))
                await old.close()
                await self.wait_slots(app, 1, 0)
                output.assert_called_once()
                self.assertEqual(json.loads(output.call_args.args[0])["cause"], "session-replaced")
                self.assertEqual(len(app["registry"].rooms["REPLACE"].online()), 1)
                await new.send_json({"type": "keepalive", "seq": 1})
                self.assertEqual(await new.receive_json(timeout=2), {"type": "keepalive-ack", "seq": 1})
                await new.close()
                await self.wait_slots(app, 0, 0)
                self.assertNotIn("REPLACE", app["registry"].rooms)
                self.assertEqual(output.call_count, 2)
                self.assertEqual(json.loads(output.call_args.args[0])["cause"], "normal-close")

    async def test_rate_key_cap_retains_live_counters_and_reclaims_expired(self):
        app = create_app(trust_render_proxy=True)
        app["max_rate_keys"] = 2
        async with TestClient(TestServer(app)) as client:
            a = {"CF-Connecting-IP": "198.51.100.10"}
            b = {"CF-Connecting-IP": "198.51.100.11"}
            c = {"CF-Connecting-IP": "198.51.100.12"}
            self.assertEqual((await client.get("/api/suggest-code", headers=a)).status, 200)
            self.assertEqual((await client.get("/api/suggest-code", headers=b)).status, 200)
            self.assertEqual((await client.get("/api/suggest-code", headers=c)).status, 429)
            self.assertEqual(set(app["suggest_rate"]), {a["CF-Connecting-IP"], b["CF-Connecting-IP"]})
            self.assertEqual((await client.get("/api/suggest-code", headers=a)).status, 200)
            self.assertEqual(len(app["suggest_rate"][a["CF-Connecting-IP"]]), 2)
            # Simulate time passing for one key; no live counter is evicted.
            app["suggest_rate"][b["CF-Connecting-IP"]] = deque([time.monotonic() - 61])
            app["last_rate_prune"] = time.monotonic() - 6
            self.assertEqual((await client.get("/api/suggest-code", headers=c)).status, 200)
            self.assertEqual(set(app["suggest_rate"]), {a["CF-Connecting-IP"], c["CF-Connecting-IP"]})
            self.assertEqual(len(app["suggest_rate"][a["CF-Connecting-IP"]]), 2)
