"""Bind SDK permission and input receipts to the Matrix adapter."""
import asyncio
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import AsyncMock, Mock, patch

HARNESS = Path(__file__).resolve().parents[1]
ROOT = Path(os.environ.get("AGENTTEAMS_CORE_DIR", HARNESS.parent))
sys.path[:0] = [str(HARNESS), str(ROOT / "shared/lib"), str(ROOT / "deepseek-harness/scripts")]
from claude_agent_sdk import ResultMessage, SystemMessage
from claude_agent_sdk.types import ToolPermissionContext
from interaction import MatrixTurn, TurnStopped
from turn import prepare_assets, run_turn


class TaskInstructionsTests(unittest.TestCase):
    def test_worker_instructions_match_native_skill_viewer(self):
        for role in ("worker", "standalone", "remote-member", "remote", "team_leader", "manager"):
            with self.subTest(role=role), tempfile.TemporaryDirectory() as directory:
                plugin = Path(directory)
                prompt = prepare_assets({"member": {"role": role}, "desired": {}}, ROOT / "plugins/teamharness", plugin)
                skill = (plugin / "skills/task-management/SKILL.md").read_text()
                for text in (prompt, skill):
                    self.assertIn("## Execute as Worker", text)
                    self.assertIn("## Read artifacts", text)
                    for heading in ("## Manager intake", "## Plan as Leader", "## Review as Leader", "## Complete as Leader"):
                        self.assertEqual(heading in text, role in {"manager", "team_leader"})


def result(text="done", **extra):
    return ResultMessage(subtype="success", duration_ms=1, duration_api_ms=1,
                         is_error=False, num_turns=1, session_id="native-session", result=text, **extra)


class TurnInteractionTests(unittest.IsolatedAsyncioTestCase):
    async def test_native_response_can_outlast_the_wrapper_idle_deadline(self):
        async def stream(options, client, interaction):
            yield SystemMessage(subtype="init", data={"session_id": "native-session"})
            await asyncio.sleep(2.2)
            client.interrupt.assert_not_awaited()
            yield result()

        async def watch(native, interaction):
            await asyncio.Event().wait()

        self.assertEqual(await self.drive(stream, watch), ("native-session", "done"))

    async def test_native_transport_timeout_is_still_reported(self):
        async def stream(options, client, interaction):
            yield SystemMessage(subtype="init", data={"session_id": "native-session"})
            raise TimeoutError("Native API request timed out")

        async def watch(native, interaction):
            await asyncio.Event().wait()

        with self.assertRaisesRegex(TimeoutError, "Native API request timed out"):
            await self.drive(stream, watch)

    async def test_group_registration_overlaps_sdk_startup_and_finishes_on_failure(self):
        connecting, registered = asyncio.Event(), asyncio.Event()

        async def register(_turn):
            await asyncio.wait_for(connecting.wait(), 2)
            registered.set()

        async def connect():
            connecting.set()
            await asyncio.wait_for(registered.wait(), 2)
            raise RuntimeError("SDK startup failed")

        with patch.object(MatrixTurn, "start_group", register):
            with self.assertRaisesRegex(RuntimeError, "SDK startup failed"):
                await self.drive(None, None, startup=connect)
        self.assertTrue(registered.is_set())

    async def test_managed_room_closes_on_startup_failure(self):
        group = Mock()
        with patch("group_matrix.GroupRun.start", return_value=group) as start:
            async def fail():
                raise RuntimeError("SDK startup failed")

            with self.assertRaisesRegex(RuntimeError, "SDK startup failed"):
                await self.drive(None, None, startup=fail)
            start.assert_called_once()
            group.close.assert_called_once_with("failed")

    async def drive(self, stream, watch, approval_mode=None, mcp_mode=None, startup=None):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            record = {"member": {"role": "worker", "matrixUserId": "@cc:at"}, "desired": {}}
            if approval_mode:
                record['desired']['approvalMode'] = approval_mode
            if mcp_mode:
                record['desired']['mcpServers'] = [{'name':'github', 'approvals':{'tools':'*','mode':mcp_mode}}]
            event = {"event_id": "$input", "sender": "@human:at", "room_id": "!room:at"}
            matrix = Mock()
            matrix.send_content.return_value = "$card"
            matrix.request.return_value = {"event_id": "$receipt"}
            interaction = MatrixTurn(matrix, record, event, {"events": {}, "sessions": {}}, Mock())
            interaction.start = AsyncMock()
            client = Mock()
            client.__aenter__ = AsyncMock(return_value=client)
            if startup:
                interaction.managed_message = True
                client.__aenter__.side_effect = startup
            client.__aexit__ = AsyncMock(return_value=False)
            client.query = AsyncMock()
            client.interrupt = AsyncMock()
            factory = Mock(return_value=client)
            client.receive_response.side_effect = lambda: stream(factory.call_args.kwargs["options"], client, interaction)
            interaction.watch = lambda native: watch(native, interaction)
            with patch("turn.ClaudeSDKClient", factory), patch("turn.prepare_assets", return_value="You are a Worker"), \
                    patch("turn.mcp_servers", return_value={"teamharness": {"command": "unused", "env": {}}, **({'github':{}} if mcp_mode else {})}), \
                    patch.dict(os.environ, AGENTTEAMS_LLM_STREAM_TIMEOUT_S="2"):
                return await run_turn(record, {"models": [{"id": "fixture"}], "baseUrl": "http://fixture", "apiKey": "fixture"},
                                      root, "Task", None, {}, root, interaction=interaction)

    async def test_agent_approval_mode_selects_native_permission_mode(self):
        for mode, expected in [('ask', 'deny'), ('allow', 'allow')]:
            async def stream(options, client, interaction):
                self.assertEqual(options.permission_mode, 'default')
                self.assertNotIn('AskUserQuestion', options.allowed_tools)
                self.assertTrue(options.hooks['PreToolUse'])
                interaction.permission = AsyncMock(return_value=False)
                permission = await options.can_use_tool('Bash', {'command':'printf OK'},
                    ToolPermissionContext(tool_use_id='native-command'))
                self.assertEqual(permission.behavior, expected)
                self.assertEqual(interaction.permission.await_count, 1 if mode == 'ask' else 0)
                yield result()
            async def watch(native, interaction):
                await asyncio.Event().wait()
            await self.drive(stream, watch, approval_mode=mode)

    async def test_persistent_volume_is_available_outside_task_scope(self):
        from turn import file_allowed, persistent_data_directory

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            workspace = root / "workspace"
            data = root / "agent-data"
            data.mkdir()
            with patch("turn.DATA_DIRECTORY", data):
                fields = {"file_path": str(data / "tools" / "bin" / "example")}
                self.assertEqual(persistent_data_directory({}), data.resolve())
                self.assertTrue(file_allowed("Write", fields, workspace, [], {}))
                task = {"taskDirectory": str(workspace)}
                self.assertIsNone(persistent_data_directory(task))
                self.assertFalse(file_allowed("Write", fields, workspace, [], task))

    async def test_agent_allow_preserves_explicit_mcp_approval_and_user_questions(self):
        async def stream(options, client, interaction):
            interaction.permission = AsyncMock(return_value=False)
            for name in ('mcp__github__push_files', 'AskUserQuestion'):
                permission = await options.can_use_tool(name, {}, ToolPermissionContext(tool_use_id=name))
                self.assertEqual(permission.behavior, 'deny')
            self.assertEqual(interaction.permission.await_count, 2)
            yield result()
        async def watch(native, interaction):
            await asyncio.Event().wait()
        await self.drive(stream, watch, approval_mode='allow', mcp_mode='ask')

    async def test_foreground_agent_uses_policy_and_background_delegation_is_refused(self):
        async def stream(options, client, interaction):
            yield SystemMessage(subtype="init", data={"session_id": "native-session"})
            self.assertIn("Agent", options.tools)
            self.assertNotIn("Agent", options.allowed_tools)
            guard = options.hooks["PreToolUse"][0].hooks[0]
            result_data = await guard({"tool_name": "Agent", "tool_input": {
                "name": "Scout", "description": "inspect files", "run_in_background": True}}, "child", {})
            self.assertEqual(result_data["hookSpecificOutput"]["permissionDecision"], "deny")
            yield result()

        async def watch(native, interaction):
            await asyncio.Event().wait()

        await self.drive(stream, watch, approval_mode="ask")

    async def test_native_question_callback_waits_for_verified_matrix_answer(self):
        async def stream(options, client, interaction):
            yield SystemMessage(subtype="init", data={"session_id": "native-session"})
            self.assertIn("AskUserQuestion", options.tools)
            self.assertNotIn("AskUserQuestion", options.allowed_tools)
            answer = await options.can_use_tool("AskUserQuestion", {"questions": [{
                "question": "Output?", "options": [{"label": "JSON"}, {"label": "CSV"}]}]},
                ToolPermissionContext(tool_use_id="native-question"))
            self.assertEqual(answer.behavior, "allow")
            self.assertEqual(answer.updated_input["answers"], {"Output?": "JSON"})
            yield result()
        async def watch(native, interaction):
            while not interaction.pending:
                await asyncio.sleep(0)
            key = next(iter(interaction.pending))
            await interaction.handle("!room:at", {"type": "m.room.message", "event_id": "$answer", "sender": "@human:at",
                "content": {"com.agentteams.answer": {"kind": "ask_user", "agent_id": "@cc:at", "confirmation_id": key,
                    "responses": [{"id": "0", "selected": ["JSON"]}]}}}, native)
            await asyncio.Event().wait()
        self.assertEqual(await self.drive(stream, watch), ("native-session", "done"))

    async def test_steer_racing_with_completion_waits_for_its_native_input_receipt(self):
        calls = 0
        async def stream(options, client, interaction):
            nonlocal calls
            calls += 1
            if calls == 1:
                yield SystemMessage(subtype="init", data={"session_id": "native-session"})
                while not interaction.steers:
                    await asyncio.sleep(0)
                yield result("old answer", user_message_uuids=["original-uuid"])
            else:
                yield result("updated answer", user_message_uuids=list(interaction.steers.values()))
        async def watch(native, interaction):
            interaction.direct = True
            await interaction.handle("!room:at", {"type": "m.room.message", "event_id": "$steer", "sender": "@human:at",
                "content": {"body": "Use CSV instead", "com.agentteams.control": {
                    "action": "steer", "agent_id": "@cc:at", "run_id": "$input"}}}, native)
            await asyncio.Event().wait()
        with patch("native_handoff.persisted_supplement", return_value=(Path("/native/session"), {})) as stored:
            self.assertEqual(await self.drive(stream, watch), ("native-session", "updated answer"))
        stored.assert_called_once()
        self.assertEqual(stored.call_args.args[2], "$steer")
        self.assertEqual(calls, 2)

    async def test_stop_never_returns_a_completed_answer(self):
        async def stream(options, client, interaction):
            yield SystemMessage(subtype="init", data={"session_id": "native-session"})
            while not interaction.stopped:
                await asyncio.sleep(0)
            yield result("late answer")
        async def watch(native, interaction):
            interaction.direct = True
            await interaction.handle("!room:at", {"type": "m.room.message", "event_id": "$stop", "sender": "@human:at",
                "content": {"com.agentteams.control": {"action": "stop", "agent_id": "@cc:at", "run_id": "$input"}}}, native)
            await asyncio.Event().wait()
        with self.assertRaises(TurnStopped):
            await self.drive(stream, watch)

    async def test_native_mcp_error_is_a_failed_tool_card(self):
        async def stream(options, client, interaction):
            data = {"tool_use_id": "native-tool", "tool_name": "mcp__teamharness__health", "tool_input": {}}
            await options.hooks["PreToolUse"][0].hooks[0](data, "native-tool", {})
            await options.hooks["PostToolUse"][0].hooks[0]({**data, "hook_event_name": "PostToolUse",
                "tool_response": {"isError": True, "content": [{"type": "text", "text": "service unavailable"}]}}, "native-tool", {})
            self.assertEqual(interaction.tools["native-tool"]["status"], "failed")
            yield result()
        async def watch(native, interaction):
            await asyncio.Event().wait()
        await self.drive(stream, watch)


if __name__ == "__main__":
    unittest.main()
