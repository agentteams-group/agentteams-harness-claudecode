import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Condition, Lock
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

from claude_assistant_topics import private_admission, purge, room_key


class TopicTests(unittest.TestCase):
    def setUp(self):
        self.room, self.own, self.user = "!topic:h", "@assistant:h", "@user:h"
        self.member = {"role": "manager", "personalRoomId": "!main:h", "matrixUserId": self.own}
        self.record = {"member": self.member}
        self.matrix = Mock()
        self.events = [{"type": "m.room.create", "sender": self.own, "state_key": ""},
                       {"type": "room.meta", "sender": self.own, "state_key": "",
                        "content": {"roomKind": "assistant_topic", "conversationId": "topic",
                                    "ownerId": self.user, "assistantId": self.own}}]
        self.events.extend({"type": "m.room.member", "state_key": m, "content": {"membership": "join"}}
                           for m in (self.own, self.user))
        self.matrix.request.return_value = self.events
        self.dm = {"dm": {"policy": "allowlist", "allowFrom": ["@admin:h"]}}

    def route(self, sender):
        admitted = Mock(return_value={"sender": sender})
        route = private_admission(self.matrix, self.record, {}, admitted)
        result = route({"sender": sender, "type": "m.room.message"}, self.room, {}, self.member,
                       set(), self.dm, {})
        if result:
            args = admitted.call_args.args
            self.assertEqual(args[2][self.room], "personal")
            self.assertEqual(args[5]["dm"]["allowFrom"], [self.user])
        return result

    def test_resume_and_authority(self):
        self.assertEqual(self.route(self.user)["_private_owner"], self.user)
        self.assertEqual(self.dm["dm"]["allowFrom"], ["@admin:h"])
        self.assertIsNone(self.route("@other:h"))
        self.events[0]["sender"] = self.user
        self.assertIsNone(self.route(self.user))
        self.events[0]["sender"] = self.own
        self.events[1]["sender"] = self.user
        self.assertIsNone(self.route(self.user))
        self.events[1]["sender"] = self.own
        self.events.append({"type": "m.room.member", "state_key": "@other:h", "content": {"membership": "join"}})
        self.assertIsNone(self.route(self.user))

    def test_team_leader(self):
        self.member["role"] = "team_leader"
        self.dm["dm"]["allowFrom"] = [self.user]
        self.assertEqual(self.route(self.user)["_private_owner"], self.user)
        self.assertIsNone(self.route("@other:h"))

    def test_cleanup_with_retry_and_fence(self):
        control = SimpleNamespace(condition=Condition(), busy={self.room}, jobs={}, finished={})
        scope = json.dumps([self.own, "manager", None, self.room, None])
        other = json.dumps([self.own, "manager", None, "!another:h", None])
        with TemporaryDirectory() as root:
            state = SimpleNamespace(context_control=control, context_member=(self.record, {}, {}),
                data={"sessions": {scope: "old", other: "keep"}, "events": {"$1": {"room_id": self.room}}},
                workspace=Path(root) / "workspace", projects=Path(root) / "projects", snapshot_lock=Lock(),
                remote="bucket/user", save=Mock())
            def workspace(base, room, slot):
                return base / ".rooms" / room_key(room)
            folder = workspace(state.workspace, self.room, {})
            project = state.projects / folder.name
            for path in (folder, project, state.projects / "another"):
                path.mkdir(parents=True)
                (path / "session.jsonl").write_text("history")
            mc = Mock(side_effect=OSError())
            def remove(room):
                return purge(state, room, workspace, lambda p: p.name, mc)
            self.assertFalse(remove(self.room))
            self.assertFalse(remove("!main:h"))
            self.assertTrue(project.exists())
            control.busy.clear()
            with self.assertRaises(OSError):
                remove(self.room)
            self.assertIn(room_key(self.room), state.data["purged_topics"])
            self.assertIn(scope, state.data["sessions"])
            mc.side_effect = None
            self.assertTrue(remove(self.room))
            self.assertTrue(remove(self.room))
            self.assertEqual(state.data["sessions"], {other: "keep"})
            self.assertFalse(state.data["events"])
            self.assertFalse(project.exists())
            self.assertFalse(folder.exists())
            self.assertTrue((state.projects / "another/session.jsonl").exists())

    def test_purge_authentication_and_busy_conflict(self):
        from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
        import hmac
        from http.client import HTTPConnection
        from threading import Thread
        from chat_context_http import context_handler

        class Silent(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

        dispatch = Mock(return_value={"purged": False})
        handler = context_handler(Silent, lambda: "fixture", dispatch, allow_topic_purge=True)
        with ThreadingHTTPServer(("127.0.0.1", 0), handler) as server:
            thread = Thread(target=server.serve_forever, daemon=True)
            thread.start()
            self.addCleanup(thread.join, 2)

            def send(room):
                client = HTTPConnection(*server.server_address, timeout=5)
                auth = hmac.digest(b"fixture", ("agentteams:topic-purge:v1:" + room).encode(), "sha256").hex()
                try:
                    client.request("POST", "/api/v1/chat/context/purge", json.dumps({"room_id": self.room}),
                                   headers={"Authorization": "Bearer " + auth})
                    response = client.getresponse()
                    return response.status, json.loads(response.read())
                finally:
                    client.close()

            try:
                self.assertEqual(send("!other:h")[0], 401)
                dispatch.assert_not_called()
                self.assertEqual(send(self.room), (409, {"purged": False}))
                dispatch.assert_called_once_with(self.room, "purge")
                dispatch.return_value = {"purged": True}
                self.assertEqual(send(self.room), (200, {"purged": True}))
            finally:
                server.shutdown()
