"""Exercise the Matrix wire contract without a model or a live homeserver."""
import asyncio
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import AsyncMock, Mock, patch

ROOT = Path(os.environ.get("AGENTTEAMS_CORE_DIR", Path(__file__).resolve().parents[2]))
sys.path[:0] = [str(Path(__file__).resolve().parents[1]), str(ROOT / "shared/lib")]
from interaction import MatrixTurn


class InteractionTests(unittest.IsolatedAsyncioTestCase):
    async def test_shell_receipt(self):
        from pathlib import Path
        import tempfile
        with tempfile.TemporaryDirectory() as root:
            self.turn.task_output = root
            await self.turn.tool("shell", "Bash", {"command": "touch other"}, "running")
            Path(root, "actual").touch()
            await self.turn.tool("shell", "Bash", {}, "succeeded")
            self.assertEqual(self.turn.tools["shell"]["file_activity"]["path"], "actual")

    async def test_file_activity_keeps_native_target(self):
        await self.turn.tool("file", "Write", {"file_path": "a.txt", "content": "hello"}, "running")
        await self.turn.tool("file", "Write", {}, "succeeded")
        self.assertEqual(self.turn.tools["file"]["file_activity"], {"path": "a.txt"})
        self.assertEqual(self.turn.tools["file"]["arguments"], {"file_path": "a.txt"})

    async def test_subagent_progress_keeps_given_name_and_short_assignment(self):
        await self.turn.tool("child", "Agent", {"name": "Reviewer", "subagent_type": "Explore",
                             "description": "检查目录", "prompt": "更长的执行要求"}, "running")
        await self.turn.tool("child", "Agent", {}, "succeeded")
        original, edit = [sent[1] for sent in self.sent[-2:]]
        before = original["org.agentteams.run"]["blocks"][0]
        after = edit["m.new_content"]["org.agentteams.run"]["blocks"][0]
        self.assertEqual(before["subagents"][0]["name"], "Reviewer")
        self.assertEqual(before["subagents"][0]["task"], "检查目录")
        self.assertEqual(before["subagents"][0]["status"], "running")
        self.assertEqual(after["subagents"][0]["status"], "completed")
        self.assertEqual(after["subagents"][0]["id"], before["subagents"][0]["id"])
        self.assertEqual(before["subagent_action"], "spawn_agent")
        self.assertEqual(before["subagent_target"], "Reviewer · 检查目录")
        self.assertEqual(after["subagent_target"], before["subagent_target"])

    def setUp(self):
        feedback = patch("runtime_feedback.generate_feedback", new=AsyncMock(return_value=""))
        self.feedback = feedback.start()
        self.addCleanup(feedback.stop)
        self.sent = []
        self.matrix = Mock()
        def send(room, content, transaction):
            self.sent.append((room, content, transaction))
            return "$wire-" + str(len(self.sent))
        self.matrix.send_content.side_effect = send
        self.record = {"member": {"matrixUserId": "@cc:at", "personalRoomId": "!dm:at"},
                       "team": {"admin": {"matrixUserId": "@admin:at"},
                                "members": [{"matrixUserId": "@leader:at", "role": "team_leader"}]}, "desired": {}}
        self.event = {"event_id": "$source", "room_id": "!dm:at", "sender": "@human:at"}
        self.data = {"events": {}, "sessions": {}}
        self.save = Mock()
        self.turn = MatrixTurn(self.matrix, self.record, self.event, self.data, self.save)
        self.native = Mock(interrupt=AsyncMock(), query=AsyncMock())

    async def test_native_supplement_marks_only_new_progress_and_publishes_model_text(self):
        self.feedback.return_value = "好的，我会查看当前路径。"
        await self.turn.tool("original", "Bash", {"command": "sleep 10"}, "running")
        self.turn.session = "native-session"
        await self.turn.send_supplement(self.native, "$more", "@human:at", "只看当前路径")
        with patch("native_handoff.persisted_supplement", side_effect=[RuntimeError("pending"), (Path("/native"), {})]):
            await self.turn.check_supplement_feedback()
            self.assertIsNone(self.turn.supplement_id)
            await self.turn.check_supplement_feedback()
        await self.turn.tool("original", "Bash", {}, "succeeded")
        await self.turn.tool("next", "Bash", {"command": "pwd"}, "running")
        await asyncio.sleep(0)
        cards = [content.get("m.new_content", content)["org.agentteams.run"] for _, content, _ in self.sent]
        self.assertEqual(next(card for card in cards if card.get("supplement_ack"))["blocks"][0]["text"],
                         "好的，我会查看当前路径。")
        self.assertNotIn("supplement_event_id", next(card for card in cards if card["blocks"][0].get("status") == "succeeded"))
        self.assertEqual(cards[-1]["supplement_event_id"], "$more")

    def raw(self, content, sender="@human:at", event_id="$answer"):
        return {"type": "m.room.message", "event_id": event_id, "sender": sender, "content": content}

    async def pending(self, name="Bash", fields=None):
        waiter = asyncio.create_task(self.turn.permission(name, fields or {"command": "pwd"}, "call-1"))
        for _ in range(30):
            if self.turn.pending:
                return waiter, next(iter(self.turn.pending))
            await asyncio.sleep(0.01)
        self.fail("Permission was not published")

    def approval(self):
        return next(content["org.agentteams.approval"] for _, content, _ in reversed(self.sent)
                    if "org.agentteams.approval" in content)

    def question(self):
        return next(block for _, content, _ in reversed(self.sent)
                    for block in content.get("org.agentteams.run", {}).get("blocks", [])
                    if block["type"] == "confirmation")

    async def test_persist_does_not_emit_tool_progress_or_a_terminal_card(self):
        event = {**self.event, "_task_protocol_meta": {"teamharness_coordination": {"kind": "task_persist"}}}
        turn = MatrixTurn(self.matrix, self.record, event, self.data, self.save)
        await turn.tool("id", "task", {}, "running")
        await turn.close("completed", terminal=True)
        self.assertEqual(self.sent, [])

    async def test_scheduled_assistant_turn_has_no_progress_or_terminal_card(self):
        event = {**self.event, "_task_protocol_meta": {"teamharness_coordination": {"kind": "assistant_digest"}}}
        turn = MatrixTurn(self.matrix, self.record, event, self.data, self.save)
        with patch.dict(os.environ, {"AGENTTEAMS_HITL_TIMEOUT_SECONDS": "0.01"}):
            self.assertFalse(await turn.permission("Bash", {"command": "agt assistant context"}, "read"))
        await turn.tool("id", "github", {}, "running")
        await turn.close("completed", terminal=True)
        self.assertEqual(self.sent, [])

    async def test_promoted_supplement_receipt_waits_for_its_native_user_row(self):
        event = {**self.event, "event_id": "$late", "_promoted_control": True}
        turn = MatrixTurn(self.matrix, self.record, event, self.data, self.save, managed_message=True)
        await turn.query(self.native, "supplement")
        message = await anext(self.native.query.call_args.args[0])
        self.assertEqual(message["message"], {"role": "user", "content": "supplement"})
        turn.queue_promoted_receipt("session-id")
        self.matrix.request.side_effect = [OSError("Matrix did not acknowledge the receipt"), {"event_id": "$read"}]
        with patch("native_handoff.commit_supplement", side_effect=[RuntimeError("not persisted"), None]) as commit:
            await turn.flush_receipts()
            self.matrix.request.assert_not_called()
            await turn.flush_receipts()
            self.assertTrue(self.data["interaction_receipts"])
            await turn.flush_receipts()
            commit.assert_called_with("session-id", message["uuid"], "$late",
                {"room_id": "!dm:at", "body": "supplement", "prompt": "supplement"}, retire=False)
            self.assertEqual(commit.call_count, 2)
        _, path, content = self.matrix.request.call_args.args
        self.assertIn("/send/com.agentteams.session_receipt/", path)
        self.assertEqual(content["status"], "read")
        self.assertEqual(content["m.relates_to"]["event_id"], "$late")
        self.assertEqual(self.data["interaction_receipts"], {})

    async def test_approval_is_one_shot_and_bound_to_room_actor_and_run(self):
        waiter, request = await self.pending()
        pending = self.approval()
        self.assertEqual(pending["reply_format"], "com.agentteams.answer")
        content = {"body": "/approve forged", "com.agentteams.answer": {
            "kind": "tool_approval", "agent_id": "@cc:at", "confirmation_id": request,
            "context_id": pending["context_id"], "answer": "approved"}}
        for room, sender, context in (("!other:at", "@human:at", pending["context_id"]),
                                      ("!dm:at", "@leader:at", pending["context_id"]),
                                      ("!dm:at", "@human:at", "old-run")):
            invalid = {**content, "com.agentteams.answer": {**content["com.agentteams.answer"], "context_id": context}}
            await self.turn.handle(room, self.raw(invalid, sender), self.native)
            self.assertFalse(waiter.done())
        await self.turn.handle("!dm:at", self.raw(content, event_id="$valid"), self.native)
        self.assertTrue(await waiter)
        self.assertEqual(self.approval()["status"], "approved")
        self.assertFalse(self.turn.pending)
        await self.turn.handle("!dm:at", self.raw(content, event_id="$duplicate"), self.native)

    async def test_question_preserves_multiselect_and_custom_answers(self):
        fields = {"questions": [{"question": "Which outputs?", "header": "Outputs", "multiSelect": True,
                    "options": [{"label": "CSV", "description": "Table"}, {"label": "JSON"}]}]}
        waiter, request = await self.pending("AskUserQuestion", fields)
        block = self.question()
        question = block["questions"][0]
        self.assertTrue(question["multi_select"])
        answer = {"kind": "ask_user", "agent_id": "@cc:at", "confirmation_id": request,
                  "responses": [{"id": question["id"], "selected": ["CSV", "JSON"], "custom": "also XML"}]}
        await self.turn.handle("!dm:at", self.raw({"com.agentteams.answer": answer}), self.native)
        self.assertEqual(await waiter, {"questions": fields["questions"],
                                       "answers": {"Which outputs?": ["CSV", "JSON", "also XML"]}})
        self.assertEqual(self.question()["status"], "answered")

    async def test_rejects_unknown_question_options_without_resolving(self):
        waiter, request = await self.pending("AskUserQuestion", {"questions": [
            {"question": "Choose", "options": [{"label": "A"}, {"label": "B"}]}]})
        question = self.question()["questions"][0]
        answer = {"kind": "ask_user", "agent_id": "@cc:at", "confirmation_id": request,
                  "responses": [{"id": question["id"], "selected": ["forged"]}]}
        await self.turn.handle("!dm:at", self.raw({"com.agentteams.answer": answer}), self.native)
        self.assertFalse(waiter.done())
        await self.turn.close("cancelled")
        self.assertFalse(await waiter)

    async def test_expiry_and_restart_retire_cards_without_approving(self):
        waiter, request = await self.pending()
        self.turn.pending[request]["expires_at"] = 0
        await self.turn.expire()
        self.assertFalse(await waiter)
        self.assertEqual(self.approval()["status"], "expired")
        waiter, _ = await self.pending()
        replacement = MatrixTurn(self.matrix, self.record, self.event, self.data, self.save)
        await replacement.retire_previous()
        self.assertEqual(self.approval()["status"], "expired")
        await self.turn.close("cancelled")
        self.assertFalse(await waiter)

    async def test_reused_native_call_id_cannot_reuse_an_old_approval(self):
        waiter, old = await self.pending()
        old_context = self.approval()["context_id"]
        await self.turn.resolve(old, "rejected", False)
        self.assertFalse(await waiter)
        waiter, new = await self.pending()
        self.assertNotEqual(old, new)
        await self.turn.handle("!dm:at", self.raw({"com.agentteams.answer": {"kind": "tool_approval", "agent_id": "@cc:at",
            "confirmation_id": old, "context_id": old_context, "answer": "approved"}}), self.native)
        self.assertFalse(waiter.done())
        await self.turn.close("cancelled")
        self.assertFalse(await waiter)

    async def test_stream_and_tools_edit_existing_blocks_with_stable_ids(self):
        await self.turn.stream({"type": "content_block_start", "index": 0,
                               "content_block": {"type": "thinking", "thinking": ""}})
        await self.turn.stream({"type": "content_block_delta", "index": 0,
                               "delta": {"type": "thinking_delta", "thinking": "Checking inputs"}})
        await self.turn.stream({"type": "content_block_stop", "index": 0})
        thinking = [content for _, content, _ in self.sent if "org.agentteams.run" in content]
        self.assertEqual(thinking[-1]["org.agentteams.run"]["blocks"][0]["content"], "Checking inputs")
        await self.turn.tool("call-1", "Read", {"file_path": "input.csv"}, "running")
        original = self.sent[-1][1]
        await self.turn.tool("call-1", "Read", {"file_path": "input.csv"}, "succeeded", "data")
        update = self.sent[-1][1]
        self.assertEqual(update["m.relates_to"]["rel_type"], "m.replace")
        self.assertEqual(original["org.agentteams.run"]["blocks"][0]["tool_call_id"],
                         update["m.new_content"]["org.agentteams.run"]["blocks"][0]["tool_call_id"])
        self.assertTrue(update["org.agentteams.progress_only"])

    async def test_slow_progress_send_does_not_republish_every_buffered_delta(self):
        clock = [10.0]
        async def slow_send(*args):
            clock[0] += 20
        self.turn.block = AsyncMock(side_effect=slow_send)
        with patch("interaction.time.monotonic", side_effect=lambda: clock[0]):
            await self.turn.stream({"type":"content_block_start","index":0,
                "content_block":{"type":"thinking","thinking":""}})
            for text in ["first", " second"]:
                await self.turn.stream({"type":"content_block_delta","index":0,
                    "delta":{"type":"thinking_delta","thinking":text}})
            self.assertEqual(self.turn.block.await_count, 1)
            await self.turn.stream({"type":"content_block_stop","index":0})
        self.assertEqual(self.turn.block.await_count, 2)
        self.assertEqual(self.turn.block.call_args.args[1]["content"], "first second")
        self.assertFalse(self.turn.block.call_args.args[1]["isStreaming"])

    async def test_large_tool_and_thinking_updates_fit_matrix_events(self):
        fields = {"file_path": "report.md", "content": "文件正文😀" * 20000, "api_key": "private-key"}
        await self.turn.tool("large-write", "Write", fields, "running")
        await self.turn.tool("large-write", "Write", fields, "succeeded", {"content": "返回内容😀" * 20000})
        await self.turn.block("thinking:large", {"type": "thinking", "content": "推理😀" * 20000}, "推理😀" * 20000)
        await self.turn.block("thinking:large", {"type": "thinking", "content": "推理😀" * 20000}, "推理😀" * 20000)
        for _, content, _ in self.sent:
            self.assertLess(len(json.dumps(content).encode()), 65536)
            self.assertNotIn("private-key", json.dumps(content))
        self.assertEqual(fields["api_key"], "private-key")

    async def test_media_controls_use_the_same_workspace_and_native_receipts(self):
        with tempfile.TemporaryDirectory() as root:
            self.turn.workspace = Path(root)
            self.turn.direct = True
            self.matrix.download_media.return_value = (b"png", "image/png")
            content = {"msgtype": "m.image", "body": "check the label", "filename": "sample.png",
                       "url": "mxc://at/photo", "com.agentteams.control": {
                           "action": "steer", "run_id": "$source", "agent_id": "@cc:at"}}
            await self.turn.handle("!dm:at", self.raw(content, event_id="$photo"), self.native)
            msg = await anext(self.native.query.await_args.args[0])
            self.assertIn("check the label", msg["message"]["content"])
            self.assertIn("sample.png", msg["message"]["content"])
            self.assertEqual(next(Path(root).rglob("*.png")).read_bytes(), b"png")
            self.assertNotIn("$photo", self.data["events"])
            group = self.turn.group = Mock()
            control = {"action": "steer", "event_id": "$file", "body": "read it", "kind": "file",
                       "sender": "@admin:at", "filename": "report.txt", "mxc_url": "mxc://at/file"}
            group.poll.return_value = [control]
            self.matrix.download_media.return_value = (b"report", "text/plain")
            await self.turn.poll_group(self.native)
            sent = await anext(self.native.query.await_args.args[0])
            self.assertIn("report.txt", sent["message"]["content"])
            group.settle.assert_not_called()
            self.matrix.download_media.side_effect = OSError("missing")
            failed = {**control, "event_id": "$failed"}
            group.poll.return_value = [failed]
            await self.turn.poll_group(self.native)
            group.settle.assert_called_once_with(failed, "rejected", "run_ending")
            self.assertEqual(self.native.query.await_count, 2)

    async def test_controls_use_native_interrupt_and_steer_and_check_run(self):
        self.turn.direct = True
        def control(action, run="$source"):
            return {"body": "Additional requirement", "com.agentteams.control": {
                "action": action, "run_id": run, "agent_id": "@cc:at"}}
        await self.turn.handle("!dm:at", self.raw(control("stop", "$old")), self.native)
        self.native.interrupt.assert_not_called()
        await self.turn.handle("!dm:at", self.raw(control("steer"), event_id="$steer"), self.native)
        self.native.query.assert_awaited_once()
        source = self.native.query.await_args.args[0]
        message = await anext(source)
        self.assertIn("Additional requirement", message["message"]["content"])
        self.assertNotIn("$steer", self.data["events"])
        with patch("native_handoff.persisted_supplement", return_value=(Path("/native/session"), {})):
            self.turn.confirm_inputs(Mock(user_message_uuids=[message["uuid"]], user_message_uuid=None))
        self.assertTrue(self.data["events"]["$steer"]["delivered"])
        await self.turn.handle("!dm:at", self.raw(control("stop"), event_id="$stop"), self.native)
        self.native.interrupt.assert_awaited_once()
        self.assertTrue(self.turn.stopped)

    async def test_rejection_before_native_read_leaves_steer_for_the_inbox(self):
        self.turn.direct = True
        self.native.query.side_effect = RuntimeError("closed")
        raw = self.raw({"body": "more", "com.agentteams.control": {
            "action": "steer", "run_id": "$source", "agent_id": "@cc:at"}}, event_id="$late")
        await self.turn.handle("!dm:at", raw, self.native)
        self.assertNotIn("$late", self.data["steers"])
        self.assertNotIn("$late", self.data["events"])
        self.assertFalse(self.turn.steers)
        group = self.turn.group = Mock()
        steer = {"action": "steer", "event_id": "$group", "body": "more", "sender": "@admin:at"}
        group.poll.return_value = [steer]
        await self.turn.poll_group(self.native)
        group.settle.assert_called_once_with(steer, "rejected", "run_ending")
        self.assertFalse(self.turn.group_inputs)

    async def test_lost_response_after_native_read_does_not_requeue(self):
        async def read_then_fail(source):
            await anext(source)
            raise TimeoutError()
        self.native.query.side_effect = read_then_fail
        with self.assertRaises(TimeoutError):
            await self.turn.send_supplement(self.native, "$unknown", "@human:at", "more", allow_queue=True)
        self.assertEqual(self.data["steers"]["$unknown"]["status"], "pending")

    async def test_control_scan_does_not_advance_the_main_inbox(self):
        self.data["cursor"] = "main-cursor"
        self.matrix.sync.return_value = {"next_batch": "control-cursor", "rooms": {"join": {"!dm:at": {
            "timeline": {"events": [self.raw({"body": "next independent task"})]}}}}}
        await self.turn.poll(self.native)
        self.assertEqual(self.data["cursor"], "main-cursor")
        self.assertNotIn("$answer", self.data["events"])

    async def test_direct_read_waits_for_each_native_snapshot_and_survives_matrix_retry(self):
        self.turn.direct = True
        self.turn.backup_input = Mock(side_effect=OSError('native snapshot failed'))
        control = {"body": "same text", "com.agentteams.control": {
            "action": "steer", "run_id": "$source", "agent_id": "@cc:at"}}
        for eid in ('$one', '$two'):
            await self.turn.handle('!dm:at', self.raw(control, event_id=eid), self.native)
        first, second = self.turn.steers.values()
        self.assertNotEqual(first, second)

        with patch('native_handoff.persisted_supplement', return_value=(Path('/native/session'), {})) as stored:
            confirmation = Mock(session_id='native-session', user_message_uuids=[first], user_message_uuid=None)
            with self.assertRaisesRegex(OSError, 'native snapshot failed'):
                self.turn.confirm_inputs(confirmation)
            await self.turn.flush_receipts()
            self.matrix.request.assert_not_called()
            self.turn.backup_input.side_effect = None
            self.assertFalse(self.turn.confirm_inputs(confirmation))
            self.assertNotIn('$two', self.data['events'])
            confirmation.user_message_uuids = [second]
            self.assertTrue(self.turn.confirm_inputs(confirmation))
            self.assertEqual([call.args[2] for call in stored.call_args_list], ['$one', '$one', '$two'])

        self.matrix.request.side_effect = OSError('Matrix unavailable')
        with self.assertRaisesRegex(OSError, 'Matrix unavailable'):
            await self.turn.flush_receipts()
        replacement = MatrixTurn(self.matrix, self.record, self.event, self.data, self.save)
        self.matrix.request.side_effect = None
        self.matrix.request.return_value = {'event_id': '$ack'}
        self.matrix.request.reset_mock()
        await replacement.retire_previous(all_rooms=True)
        sent = [call.args[2]['m.relates_to']['event_id'] for call in self.matrix.request.call_args_list]
        self.assertEqual(sent, ['$one', '$two'])

    async def test_group_receipts_follow_native_input_confirmation_and_shutdown(self):
        group = self.turn.group = Mock()
        steer = {"action": "steer", "event_id": "$steer", "body": "updated input", "sender": "@admin:at"}
        stop = {"action": "stop", "event_id": "$stop"}
        group.poll.return_value = [steer, stop]
        await self.turn.poll_group(self.native)
        self.native.interrupt.assert_awaited_once()
        sent = await anext(self.native.query.await_args.args[0])
        group.settle.assert_not_called()

        with patch("native_handoff.commit_supplement") as commit:
            self.turn.confirm_inputs(Mock(session_id="native-session", user_message_uuids=[sent["uuid"]], user_message_uuid=None))
        self.assertEqual(commit.call_args.args[:3], ("native-session", sent["uuid"], "$steer"))
        self.assertEqual(commit.call_args.kwargs, {"retire": False})
        group.settle.assert_not_called()

        await self.turn.close("cancelled", terminal=True)
        self.assertEqual([call.args[:2] for call in group.settle.call_args_list], [(steer, "accepted"), (stop, "stopped")])
        group.close.assert_called_once_with("stopped")

    async def test_task_room_stop_is_acknowledged_after_the_blocker_report(self):
        identity = {"task_id": "exec-1", "team_id": "team", "generation": 1}
        self.turn.task_identity = identity
        self.turn.event["coordination_session"] = "exec-1"
        group = Mock()
        stop = {"action": "stop", "event_id": "$stop"}
        group.poll.return_value = [stop]
        with patch("group_matrix.GroupRun.start", return_value=group) as advertise, \
                patch("interaction.report_task_stop", return_value=True) as report:
            await self.turn.start_group()
            self.assertEqual(advertise.call_args.kwargs["task"], identity)
            await self.turn.poll_group(self.native)
            self.native.interrupt.assert_awaited_once()
            await self.turn.close("cancelled")
            report.assert_not_called()
            group.settle.assert_not_called()
            await self.turn.close("cancelled", terminal=True)
            report.assert_called_once_with(identity)
        group.settle.assert_called_once_with(stop, "stopped")

    async def test_plain_matrix_clients_can_answer_and_stop(self):
        waiter, request = await self.pending("AskUserQuestion", {"questions": [
            {"question": "Output?", "options": [{"label": "A"}, {"label": "B"}]}]})
        await self.turn.handle("!dm:at", self.raw({"body": f"/answer {request} {self.turn.context} custom answer"}), self.native)
        self.assertEqual((await waiter)["answers"], {"Output?": "custom answer"})
        self.turn.direct = True
        await self.turn.handle("!dm:at", self.raw({"body": "/cancel"}, event_id="$stop"), self.native)
        self.native.interrupt.assert_awaited_once()

    async def test_replaced_task_owner_interrupts_without_another_tool_call(self):
        self.matrix.sync.return_value = {"next_batch": "cursor", "rooms": {}}
        self.turn.current = lambda: False
        interrupted = asyncio.Event()
        self.native.interrupt.side_effect = lambda: interrupted.set()
        watcher = asyncio.create_task(self.turn.watch(self.native))
        try:
            await asyncio.wait_for(interrupted.wait(), 1)
            self.assertTrue(self.turn.stopped)
            self.native.query.assert_not_called()
        finally:
            watcher.cancel()
            try:
                await watcher
            except asyncio.CancelledError:
                pass


    async def test_visible_reply_has_one_completed_end(self):
        await self.turn.status('completed', answer='已回复')
        await self.turn.close('expired', terminal=True)
        self.assertEqual(self.sent[-1][1]['org.agentteams.run']['blocks'],
                         [{'type': 'end', 'kind': 'completed', 'title': '已完成'}])

    async def test_failure_title_survives_terminal_cleanup(self):
        await self.turn.status('failed')
        await self.turn.block('ending', {'type': 'end', 'kind': 'failed', 'title': '未知工具结果'}, '未知工具结果')
        await self.turn.close('expired', terminal=True)
        self.assertEqual(len(self.sent), 1)
        self.assertEqual(self.sent[0][1]['org.agentteams.run']['blocks'][0]['title'], '未知工具结果')

    async def test_successful_quiet_task_and_failure_both_close_progress_once(self):
        await self.turn.status('completed')
        await self.turn.close('expired', terminal=True)
        endings = [content for _, content, _ in self.sent if content.get('org.agentteams.run', {}).get('blocks', [{}])[0].get('kind') == 'quiet']
        self.assertEqual(len(endings), 1)
        self.assertTrue(endings[0]['org.agentteams.progress_only'])
        self.assertEqual(endings[0]['org.agentteams.run']['blocks'][0]['type'], 'end')
        await self.turn.close('expired', terminal=True)
        self.assertEqual(len(self.sent), 1)
        failed = MatrixTurn(self.matrix, self.record, self.event, self.data, self.save)
        await failed.close('expired', terminal=True)
        self.assertEqual(self.sent[-1][1]['org.agentteams.run']['blocks'][0]['kind'], 'failed')

    async def test_task_assignment_mention_is_not_a_native_supplement(self):
        self.record["team"].update(name="alpha", leaderName="leader")
        self.record["team"]["members"][0]["name"] = "leader"
        self.event["task_execution"] = {"task_id": "child", "team_id": "alpha"}
        turn = MatrixTurn(self.matrix, self.record, self.event, self.data, self.save)
        assignment = {"kind": "task_assigned", "task_id": "child"}
        content = {"body": "@cc 请开始任务", "m.mentions": {"user_ids": ["@cc:at"]},
                   "org.agentteams.coordination": {"channel_meta": {"teamharness_coordination": assignment}}}
        with patch("worker_matrix_state.WorkerMatrix") as durable:
            durable.return_value.message_claim.return_value = {"recovery": "resume"}
            await turn.handle("!dm:at", self.raw(content, "@leader:at"), self.native)
        durable.return_value.accept.assert_not_called()
        self.native.query.assert_not_awaited()

    async def test_core_admitted_task_supplement_uses_existing_sdk_query(self):
        from unittest.mock import patch
        self.event['task_execution'] = {'task_id': 'child', 'team_id': 'alpha'}
        turn = MatrixTurn(self.matrix, self.record, self.event, self.data, self.save)
        with patch('runtime_control.task_supplement', return_value=True) as admission, \
                patch('worker_matrix_state.WorkerMatrix') as durable:
            order = []
            durable.return_value.message_claim.side_effect = lambda key: (order.append('claim') or {'recovery': 'resume'})
            self.native.query.side_effect = lambda *args, **kwargs: order.append('query')
            await turn.handle('!dm:at', self.raw({'body': 'new requirement'}, '@agent:at'), self.native)
        self.assertEqual(order, ['claim', 'query'])
        durable.return_value.accept.assert_called_once()
        self.assertEqual(admission.call_args.args[1]['task_id'], 'child')
        self.assertEqual(admission.call_args.args[2]['sender'], '@agent:at')
        self.native.query.assert_awaited_once()
        self.native.interrupt.assert_not_awaited()
        self.assertIn('$answer', turn.steers)


if __name__ == "__main__":
    unittest.main()
