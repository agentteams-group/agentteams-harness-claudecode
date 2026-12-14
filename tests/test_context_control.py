import asyncio
import json
import os
from pathlib import Path
from types import SimpleNamespace
import tempfile
import threading
import unittest
from http.server import ThreadingHTTPServer
from unittest.mock import AsyncMock, Mock, patch

from claude_agent_sdk import AssistantMessage, ClaudeAgentOptions, ClaudeSDKClient, ResultMessage
from context_control import compact_session, remember_usage, session_scope, start_context
from test_member import Wire
from interaction import MatrixTurn


class ContextTest(unittest.TestCase):
    def test_stream_final_usage_replaces_placeholder_without_counting_child(self):
        from claude_agent_sdk.types import StreamEvent
        from turn import receive

        async def stream():
            yield AssistantMessage(content=[], model="model", usage={"input_tokens": 0, "output_tokens": 0})
            yield StreamEvent("a", "s", {"type": "message_delta", "usage": {"input_tokens": 3, "output_tokens": 5}})
            yield StreamEvent("b", "s", {"type": "message_delta", "usage": {"output_tokens": 100}}, "child")
            yield ResultMessage("success", 1, 1, False, 1, "s", result="ok", model_usage={"model": {"contextWindow": 2048}})

        client = Mock(query=AsyncMock(), receive_response=Mock(return_value=stream()))
        turn = Mock(data={}, event={}, room="room", task_identity=None, group_stop=False, stopped=False,
                    start_group=AsyncMock(), stream=AsyncMock(), status=AsyncMock())
        asyncio.run(receive(client, turn, None, Mock(), Path(__file__).parent, "hi", {}))
        self.assertEqual(turn.data["context"]["room"]["used_tokens"], 8)

    def test_usage_and_auto_event_stay_on_run(self):
        client = Mock()
        client.send_content.return_value = "$card"
        turn = MatrixTurn(client, {"member": {"role": "worker", "matrixUserId": "@agent:test"}},
                          {"room_id": "!room:test", "event_id": "$input"}, {}, Mock())
        result = Mock(model_usage={"test-model": {"contextWindow": 2048, "inputTokens": 99999}}, session_id="s")
        remember_usage(turn, ("test-model", {"input_tokens": 10, "output_tokens": 3, "cache_read_input_tokens": 25}), result)
        self.assertEqual(turn.data["context"]["!room:test"]["used_tokens"], 38)
        asyncio.run(turn.compaction("running"))
        asyncio.run(turn.compaction("succeeded"))
        first, last = [call.args[1] for call in client.send_content.call_args_list]
        self.assertEqual(last["m.relates_to"]["event_id"], "$card")
        for content, status in ((first, "running"), (last, "succeeded")):
            run = content["org.agentteams.run"]
            self.assertEqual(run["run_id"], "$input")
            self.assertEqual(run["blocks"][0]["tool_name"], "context_compaction")
            self.assertEqual(run["blocks"][0]["status"], status)

    def test_native_compact_keeps_the_same_transcript(self):
        async def check(root, url):
            options = ClaudeAgentOptions(cwd=str(root), tools=[], model="claude-sonnet-4-6",
                    env={"ANTHROPIC_BASE_URL": url, "ANTHROPIC_AUTH_TOKEN": "fixture-gateway"})
            async with ClaudeSDKClient(options=options) as client:
                await client.query("second-turn: native input")
                async for message in client.receive_response():
                    if isinstance(message, AssistantMessage):
                        last = (message.model, message.usage)
                    if isinstance(message, ResultMessage):
                        turn = SimpleNamespace(data={}, room="!room:test", event={}, task_identity=None)
                        remember_usage(turn, last, message)
                        self.assertEqual(turn.data["context"][turn.room]["used_tokens"], 8)
                        self.assertFalse(message.is_error)
                        session = message.session_id
            provider = {"baseUrl": url, "apiKey": "fixture-gateway", "models": [{"id": "claude-sonnet-4-6"}]}
            record = {"member": {"matrixUserId": "@agent:test"}}
            turn.data["sessions"] = {session_scope(record, "worker", turn.room): session}
            state = SimpleNamespace(workspace=root, projects=root.parent / ".claude" / "projects",
                                    data=turn.data, snapshot=Mock(), save=Mock())
            server = start_context(state, lambda _: "worker", lambda *args: root / ".other")
            if server:
                try:
                    state.context_member = (record, {"accessToken": "fixture"}, provider)
                    self.assertEqual(state.context_control.request(turn.room, "compact")["status"], "compacting")
                    with state.context_control.turn(turn.room):
                        state.snapshot.assert_called_once()
                        state.save.assert_called_once()
                        result = state.data["context"][turn.room]
                finally:
                    server.shutdown()
                    server.server_close()
            else:
                result = await compact_session(root, session, provider)
            self.assertEqual(result["session"], session)
            self.assertGreater(result["used_tokens"], 0)
            self.assertGreater(result["window_tokens"], result["used_tokens"])
            transcript = next((root.parent / ".claude" / "projects").glob("*/" + session + ".jsonl"))
            self.assertIn("compact_boundary", transcript.read_text())
            self.assertFalse(any("/compact" in json.dumps(r["messages"]) for r in http.requests))

        with tempfile.TemporaryDirectory() as tmp, ThreadingHTTPServer(("127.0.0.1", 0), Wire) as http:
            threading.Thread(target=http.serve_forever, daemon=True).start()
            http.requests = []
            root = Path(tmp) / "workspace"
            root.mkdir()
            try:
                with patch.dict(os.environ, {"HOME": tmp, "AGENTTEAMS_CONSOLE_PORT": "0", "CLAUDE_CONFIG_DIR": str(Path(tmp) / ".claude"),
                        "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1"}, clear=True):
                    asyncio.run(check(root, f"http://127.0.0.1:{http.server_port}/route"))
            finally:
                http.shutdown()
