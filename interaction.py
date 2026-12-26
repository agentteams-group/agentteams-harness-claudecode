"""Map native Claude interaction to AT's existing Matrix wire contracts."""
import asyncio
import hashlib
import json
import logging
import os
from pathlib import Path
import sys
import time
import uuid
from importlib.util import find_spec
from urllib.parse import quote

from runtime_observability import redact
from run_progress import progress_text, progress_value

try:
    from run_file_activity import FileActivity
except ImportError:  # Older Core build contexts
    FileActivity = None

logger = logging.getLogger(__name__)


def report_task_stop(identity):
    common = Path(os.environ["AGENTTEAMS_PLUGIN_DIR"]) / "mcp/common"
    if str(common) not in sys.path:
        sys.path.insert(0, str(common))
    from task_cli import run
    from task_receipt import task_receipt

    task_id = identity["task_id"]
    result = run({"action": "submit", "taskId": task_id, "team": identity["team_id"],
                  "status": "BLOCKED", "summary": "An authorized operator stopped the current execution."})
    return (task_receipt(result, task_id, "submit") is not None
            and result["task"].get("resultStatus") == "BLOCKED")


async def query_user_input(native, native_id, prompt, *, allow_queue=False):
    read = False
    async def source():
        nonlocal read
        read = True
        yield {"type": "user", "uuid": native_id, "message": {"role": "user",
            "content": prompt}, "parent_tool_use_id": None}
    try:
        await native.query(source())
    except Exception:
        # After the SDK reads the input, a transport failure cannot prove rejection.
        if read or not allow_queue:
            raise
        return False
    return True


class TurnStopped(RuntimeError):
    def __init__(self, session=None):
        super().__init__("Claude execution was cancelled")
        self.session = session


class MatrixTurn:
    def __init__(self, matrix, record, event, data, save, *, managed_message=False, backup_input=None, workspace=None):
        self.workspace = workspace
        self.matrix, self.record, self.event = matrix, record, event
        self.data, self.save = data, save
        self.backup_input = backup_input
        self.own = record["member"]["matrixUserId"]
        self.room, self.run = event["room_id"], event.get("run_id") or event["event_id"]
        self.context = uuid.uuid4().hex
        self.cursor = data.get("cursor")
        self.pending, self.messages, self.fragments = {}, {}, {}
        self.tools = {}
        self.files = FileActivity() if FileActivity else None
        self.child_count = 0
        self.compaction_key = None
        self.supplement_id = None
        self.block_segments = {}
        self.feedback_inputs = set()
        self.segment = 0
        self.serial = 0
        self.permission_sequence = 0
        self.direct = False
        self.stopped = False
        self.stop_started = None
        self.seen = set()
        self.steers = {}
        self.prompt_origin_revoked = False
        self.session = None
        self.current = None
        self.task_identity = event.get("task_execution")
        self.outcome = "failed"
        self.replied = False
        self.terminal_sent = False
        self.managed_message = managed_message
        self.promoted_control = managed_message and event.get("_promoted_control") is True
        self.promoted_input = None
        self.group = None
        self.group_retry_at = 0
        self.group_stop = None
        self.group_inputs = {}
        self.group_confirmed = []
        self.scheduled_digest = (event.get("_task_protocol_meta") or {}).get("teamharness_coordination", {}).get("kind") in {"assistant_digest", "task_persist"}
        self.hidden = event.get("_leader_intake") is True or self.scheduled_digest
        channel = record.get("desired", {}).get("channels", {}).get("matrix", {})
        self.tools_visible = not channel.get("filter_tool_messages", record.get("matrix", {}).get("transport", {}).get("filter_tool_messages", False))
        team = record.get("team") or {}
        self.agents = {m["matrixUserId"] for m in team.get("members", [])
                       if m.get("role") != "human" and m.get("matrixUserId")}
        admin = (team.get("admin") or {}).get("matrixUserId")
        if record["member"].get("role") == "manager":
            admin = "@" + os.getenv("AGENTTEAMS_ADMIN_USER", "admin").lstrip("@").split(":")[0] + ":" + self.own.split(":", 1)[1]
        self.humans = {s for s in (event.get("sender"), admin) if s and s not in self.agents and s != self.own}

    async def send(self, content, transaction):
        content = {"msgtype": "m.notice", "org.agentteams.progress_only": True, **content}
        result = await asyncio.to_thread(self.matrix.send_content, self.room, content, transaction)
        if not isinstance(result, str) or not result.startswith("$"):
            raise RuntimeError("Matrix did not acknowledge the native interaction")
        return result

    async def block(self, key, block, body):
        if self.hidden and block.get("type") != "confirmation":
            return
        if block.get("type") == "thinking":
            block = {**block, "content": progress_text(block.get("content", ""))}
        content = {"body": progress_text(body), "org.agentteams.run": {
            "version": "1", "run_id": self.run, "blocks": [block]}}
        if supplement := self.block_segments.setdefault(key, self.supplement_id):
            content["org.agentteams.run"]["supplement_event_id"] = supplement
        original = self.messages.get(key)
        self.serial += 1
        if original:
            content = {**content, "m.new_content": {"msgtype": "m.notice", "org.agentteams.progress_only": True, **content},
                       "m.relates_to": {"rel_type": "m.replace", "event_id": original}}
            if block.get("file_activity"):
                content.pop("org.agentteams.run", None)
        result = await self.send(content, f"claudecode:{self.context}:{key}:{self.serial}")
        self.messages.setdefault(key, result)

    async def status(self, status, *, answer=""):
        if status in {"completed", "failed"}:
            self.outcome = status
            self.replied = answer.strip() not in {"", "NO_REPLY"}
        if self.direct:
            await self.send({"body": status, "com.agentteams.execution": {
                "run_id": self.run, "status": status, "capabilities": ["stop", "steer", "steer_media"]}},
                f"claudecode:{self.context}:execution:{status}")

    async def start(self):
        await self.retire_previous()
        if (self.room == self.record["member"].get("personalRoomId") or self.event.get("_private_owner")) and self.event.get("sender") in self.humans:
            members = await asyncio.to_thread(self.matrix.request, "GET",
                "/_matrix/client/v3/rooms/" + quote(self.room, safe="") + "/joined_members")
            self.direct = set(members.get("joined", {})) == {self.own, self.event["sender"]}
        await self.status("running")

    async def start_group(self):
        managed_room = self.managed_message and not self.event.get("coordination_session")
        if self.group or self.direct or self.hidden or not (self.task_identity or managed_room):
            return
        if time.monotonic() < self.group_retry_at or not find_spec("group_matrix"):
            return
        self.group_retry_at = time.monotonic() + 2
        from group_matrix import GroupRun
        scope = {"task": self.task_identity} if self.task_identity else {}
        self.group = await asyncio.to_thread(GroupRun.start, "claudecode", self.room,
            self.event.get("sender"), self.run, steer_media=True, request=lambda *args: self.matrix.request(*args, timeout=5), **scope)

    async def attachment_prompt(self, event):
        from matrix_bridge import materialize_attachment

        prompt, _ = await asyncio.to_thread(materialize_attachment, {**event, "room_id": self.room},
                                            self.matrix, self.workspace, 25 * 1024 * 1024)
        return prompt

    async def send_supplement(self, native, eid, sender, body, task_input=False, *, allow_queue=False):
        from native_handoff import supplement_text

        self.prompt_origin_revoked = True
        native_id = str(uuid.uuid5(uuid.NAMESPACE_URL, self.room + ":" + eid))
        prompt = supplement_text(eid, body)
        self.steers[eid] = native_id
        self.data.setdefault("steers", {})[eid] = {"run_id": self.run, "body": body, "prompt": prompt, "room_id": self.room,
            "sender": sender, "native_uuid": native_id, "status": "pending", "task_supplement": task_input}
        self.save()

        if not await query_user_input(native, native_id, prompt, allow_queue=allow_queue):
            self.steers.pop(eid)
            self.data["steers"].pop(eid)
            self.save()
            if eid in self.group_inputs:
                await asyncio.to_thread(self.group.settle, self.group_inputs.pop(eid), "rejected", "run_ending")
        self.seen.add(eid)

    def continue_after(self, eid, text):
        if self.hidden or eid in self.feedback_inputs:
            return
        self.feedback_inputs.add(eid)
        self.supplement_id = eid
        asyncio.create_task(self.feedback(eid, text))

    async def feedback(self, eid, text):
        from runtime_feedback import continuation_content, generate_feedback
        try:
            states = [block["status"] for block in list(self.tools.values())[-4:]]
            answer = await generate_feedback(self.event.get("body", ""), text, states)
            if answer:
                await self.send(continuation_content(self.run, eid, answer), f"claudecode:{self.run}:supplement:{eid}")
        except (OSError, ValueError, RuntimeError):
            logger.warning("Matrix supplement feedback was unavailable")

    async def check_supplement_feedback(self):
        if self.hidden or not self.session:
            return
        from native_handoff import persisted_supplement
        for eid, native_id in list(self.steers.items()):
            if eid in self.feedback_inputs:
                continue
            item = self.data["steers"][eid]
            try:
                await asyncio.to_thread(persisted_supplement, self.session, native_id, eid, item)
            except (OSError, ValueError, RuntimeError):
                continue
            self.continue_after(eid, item["body"])

    async def query(self, native, prompt):
        native_id = str(uuid.uuid4())
        self.promoted_input = {"native_id": native_id, "body": prompt}
        await query_user_input(native, native_id, prompt)

    def queue_promoted_receipt(self, session):
        if not session or not self.promoted_input:
            return
        eid = self.event["event_id"]
        kind = "com.agentteams.session_receipt"
        key = hashlib.sha256(json.dumps([self.room, eid, "read"]).encode()).hexdigest()
        self.data.setdefault("interaction_receipts", {}).setdefault(key, {
            "room": self.room, "type": kind,
            "native_proof": {"session": session, **self.promoted_input},
            "content": {"version": 1, "status": "read", "m.relates_to": {"rel_type": kind, "event_id": eid}},
        })
        self.promoted_input = None
        self.save()

    async def poll_group(self, native):
        for control in self.group_confirmed[:]:
            await asyncio.to_thread(self.group.settle, control, "accepted")
            self.group_confirmed.remove(control)
        for control in await asyncio.to_thread(self.group.poll):
            eid = control["event_id"]
            if self.stopped:
                await asyncio.to_thread(self.group.settle, control, "rejected", "run_ending")
            elif control["action"] == "stop":
                self.group_stop = control
                self.stopped = True
                self.stop_started = time.monotonic()
                await self.close("cancelled")
                await native.interrupt()
            else:
                body = control["body"]
                if control.get("kind") in {"image", "file"}:
                    try:
                        body = await self.attachment_prompt(control)
                    except (OSError, RuntimeError, ValueError):
                        await asyncio.to_thread(self.group.settle, control, "rejected", "run_ending")
                        continue
                self.group_inputs[eid] = control
                await self.send_supplement(native, eid, control["sender"], body, allow_queue=True)

    async def receipt(self, request, status):
        if request["kind"] == "tool_approval":
            content = {"body": f"{request['tool_name']}: {status}", "org.agentteams.approval": {
                **request["wire"], "status": status}}
        else:
            content = {"body": f"Question {status}", "org.agentteams.run": {"version": "1", "run_id": request["run_id"],
                "blocks": [{**request["wire"], "status": status}]}}
        # Keep the terminal receipt durable until Matrix confirms delivery.
        key = f"claudecode:{request['context_id']}:{request['id']}:{status}"
        outbox = self.data.setdefault("interaction_receipts", {})
        outbox[key] = {"room": request["room_id"], "content": content}
        self.save()
        await self.flush_receipts()

    async def flush_receipts(self):
        for key, entry in list(self.data.get("interaction_receipts", {}).items()):
            if entry.get("type") == "com.agentteams.session_receipt":
                if proof := entry.get("native_proof"):
                    from native_handoff import commit_supplement
                    eid = entry["content"]["m.relates_to"]["event_id"]
                    try:
                        await asyncio.to_thread(commit_supplement, proof["session"], proof["native_id"], eid,
                                                {"room_id": entry["room"], "body": proof["body"],
                                                 "prompt": proof["body"]}, retire=False)
                    except (OSError, ValueError, RuntimeError):
                        continue  # Keep checking the exact UUID after the turn ends or the Worker restarts.
                    entry["native_proof"] = None
                    self.save()
                path = f"/_matrix/client/v3/rooms/{quote(entry['room'], safe='')}/send/{entry['type']}/{key}"
                try:
                    result = (await asyncio.to_thread(self.matrix.request, "PUT", path, entry["content"])).get("event_id")
                except (OSError, ValueError, RuntimeError):
                    if "native_proof" in entry:
                        continue
                    raise
            else:
                result = await asyncio.to_thread(self.matrix.send_content, entry["room"],
                    {"msgtype": "m.notice", "org.agentteams.progress_only": True, **entry["content"]}, key)
            if not isinstance(result, str) or not result.startswith("$"):
                if "native_proof" in entry:
                    continue
                raise RuntimeError("Matrix did not acknowledge the interaction receipt")
            self.data["interaction_receipts"].pop(key, None)
            self.save()

    async def retire_previous(self, *, all_rooms=False):
        await self.flush_receipts()
        for key, request in list(self.data.get("interaction_pending", {}).items()):
            if request["context_id"] != self.context and (all_rooms or request["room_id"] == self.room):
                await self.receipt(request, "expired")
                self.data["interaction_pending"].pop(key, None)
                self.save()

    async def permission(self, name, fields, call_id):
        # Background reminders cannot wait on an interactive approval in the user's room.
        if self.stopped or self.scheduled_digest:
            return False
        self.permission_sequence += 1
        request_id = "claude-" + hashlib.sha256(f"{self.context}:{call_id}:{self.permission_sequence}".encode()).hexdigest()
        expires = int(time.time() * 1000) + int(float(os.getenv("AGENTTEAMS_HITL_TIMEOUT_SECONDS", "300")) * 1000)
        question = name == "AskUserQuestion"
        request = {"id": request_id, "kind": "ask_user" if question else "tool_approval", "tool_name": name, "call_id": call_id,
                   "context_id": self.context, "room_id": self.room, "run_id": self.run, "expires_at": expires}
        if question:
            questions = fields.get("questions") or []
            if not questions or len({q.get("question") for q in questions}) != len(questions):
                return False
            request["questions"] = questions
            wire_questions = [{"id": str(i), "question": q["question"], "multi_select": q.get("multiSelect") is True,
                "options": [{"id": o["label"], "label": o["label"], "description": o.get("description", "")}
                            for o in q.get("options", [])]} for i, q in enumerate(questions)]
            wire = {"type": "confirmation", "tool_name": "ask_human", "confirmation_id": request_id,
                    "reply_format": "com.agentteams.answer", "status": "pending", "expires_at": expires,
                    "questions": wire_questions, "requested_of": self.event["sender"] if self.event["sender"] in self.humans else next(iter(sorted(self.humans)), "")}
            content = {"body": "\n".join(q["question"] + " " + ", ".join(o["label"] for o in q.get("options", [])) for q in questions)
                       + f"\n/answer {request_id} {self.context} <answer>",
                       "org.agentteams.run": {"version": "1", "run_id": self.run, "blocks": [wire]}}
        else:
            wire = {"version": 1, "runtime": "claudecode", "request_id": request_id,
                    "context_id": self.context, "reply_format": "com.agentteams.answer", "status": "pending",
                    "expires_at": expires, "tool_name": name, "parameters": redact(json.dumps(fields, ensure_ascii=False))[:16000]}
            content = {"body": f"Approval required: {name}\n/approve {request_id} {self.context}\n/reject {request_id} {self.context}",
                       "org.agentteams.approval": wire}
        request["wire"] = wire
        self.data.setdefault("interaction_pending", {})[request_id] = request
        self.save()
        future = asyncio.get_running_loop().create_future()
        self.pending[request_id] = {**request, "future": future}
        try:
            await self.send(content, f"claudecode:{self.context}:request:{request_id}")
            await self.tool(call_id, name, fields, "pending")
            # Polling remains active while native permission callbacks are paused.
            return await asyncio.wait_for(asyncio.shield(future), max(0, (expires / 1000) - time.time()))
        except TimeoutError:
            await self.resolve(request_id, "expired", False)
            return False
        except BaseException:
            await self.resolve(request_id, "cancelled", False)
            raise

    async def resolve(self, key, status, result):
        request = self.pending.get(key)
        if not request:
            return
        await self.receipt(request, status)
        await self.tool(request["call_id"], request["tool_name"], {},
                        "running" if status in {"approved", "answered"} else "failed", status)
        self.pending.pop(key, None)
        self.data.get("interaction_pending", {}).pop(key, None)
        self.save()
        if not request["future"].done():
            request["future"].set_result(result)

    async def expire(self):
        for key, request in list(self.pending.items()):
            if request["expires_at"] <= time.time() * 1000:
                await self.resolve(key, "expired", False)

    def answers(self, request, responses):
        questions = request["questions"]
        if not isinstance(responses, list) or len(responses) != len(questions):
            return None
        answers = {}
        for i, question in enumerate(questions):
            matches = [r for r in responses if isinstance(r, dict) and r.get("id") == str(i)]
            if len(matches) != 1:
                return None
            selected, custom = matches[0].get("selected", []), matches[0].get("custom", "")
            options = {o["label"] for o in question.get("options", [])}
            if (not isinstance(selected, list) or not isinstance(custom, str)
                    or any(not isinstance(s, str) or s not in options for s in selected)
                    or len(set(selected)) != len(selected) or (not question.get("multiSelect") and len(selected) > 1)
                    or (not selected and not custom.strip())):
                return None
            values = selected + ([custom.strip()] if custom.strip() else [])
            answers[question["question"]] = values if question.get("multiSelect") else values[0]
        return {"questions": questions, "answers": answers}

    async def handle(self, room, raw, native):
        eid, sender = raw.get("event_id"), raw.get("sender")
        from runtime_control import task_supplement
        content = raw.get("content") or {}
        # The task inbox owns coordination events, including mentions from the leader.
        if "org.agentteams.coordination" in content:
            return
        supplement = task_supplement(self.record, {**(self.task_identity or {}), "room_id": self.room}, {
            "room_id": room, "event_id": eid, "sender": sender, "body": content.get("body"),
            "mentions": (content.get("m.mentions") or {}).get("user_ids", []),
            "answer": content.get("com.agentteams.answer"), "execution_control": content.get("com.agentteams.control"),
        })
        if (room != self.room or raw.get("type") != "m.room.message" or not eid or eid in self.seen
                or (sender not in self.humans and not supplement) or raw.get("unsigned", {}).get("redacted_because")):
            return
        content = raw.get("content") or {}
        answer, control = content.get("com.agentteams.answer"), content.get("com.agentteams.control")
        body = content.get("body") or ""
        task_input = supplement
        if supplement:
            control = {"action": "steer", "agent_id": self.own, "run_id": self.run}
        if answer is None and control is None and isinstance(body, str):
            verb, _, supplement = body.partition(" ")
            if verb == "/cancel" and not supplement:
                control = {"action": "stop", "agent_id": self.own, "run_id": self.run}
            elif verb == "/steer":
                control = {"action": "steer", "agent_id": self.own, "run_id": self.run}
                body = supplement
        if answer is not None:
            if not isinstance(answer, dict) or answer.get("agent_id") != self.own:
                return
            key = answer.get("confirmation_id")
            request = self.pending.get(key) if isinstance(key, str) else None
            if not request or request["expires_at"] <= time.time() * 1000:
                return
            if request["kind"] == "tool_approval":
                if (answer.get("kind") != "tool_approval" or answer.get("context_id") != self.context
                        or answer.get("answer") not in {"approved", "rejected"}):
                    return
                approved = answer["answer"] == "approved"
                await self.resolve(key, "approved" if approved else "rejected", approved)
            else:
                if answer.get("kind") not in {None, "ask_user"}:
                    return
                result = self.answers(request, answer.get("responses"))
                if result is None:
                    return
                await self.resolve(key, "answered", result)
        elif control is not None:
            if ((not self.direct or sender != self.event["sender"]) and not supplement
                    or not isinstance(control, dict)
                    or control.get("agent_id") != self.own or control.get("run_id") != self.run
                    or control.get("action") not in {"stop", "steer"}):
                return
            if control["action"] == "stop":
                self.stopped = True
                self.stop_started = time.monotonic()
                await self.status("stopping")
                await self.close("cancelled")
                await native.interrupt()
            elif isinstance(body, str) and body.strip():
                if content.get("msgtype") in {"m.image", "m.file"}:
                    from matrix_channel import matrix_events
                    batch = {"rooms": {"join": {room: {"timeline": {"events": [raw]}}}}}
                    events = matrix_events(batch, {room: "personal"}, self.own)
                    if not events:
                        return
                    try:
                        body = await self.attachment_prompt(events[0])
                    except (OSError, RuntimeError, ValueError):
                        self.seen.add(eid)  # Leave it for ordinary inbox delivery.
                        return
                # Save the supplementary input before handing it to the native process.
                if task_input:
                    from worker_matrix_state import WorkerMatrix
                    source = {key: raw[key] for key in ('sender', 'type', 'content')}
                    source['origin_server_ts'] = raw.get('origin_server_ts', 0)
                    from worker_matrix_state import matrix_event_key
                    from runtime_control import admit_native_supplement
                    matrix = WorkerMatrix('claudecode')
                    await asyncio.to_thread(matrix.accept, room, eid, source, 'message')
                    if not await asyncio.to_thread(admit_native_supplement, matrix, matrix_event_key(room, eid)):
                        self.seen.add(eid)
                        return
                await self.send_supplement(native, eid, sender, body, task_input,
                                           allow_queue=self.direct and "com.agentteams.control" in content)
                return  # A stdin write is not the native input-consumption receipt.
            else:
                return
        elif isinstance(body, str) and body.split(" ", 1)[0] in {"/approve", "/reject"}:
            parts = body.split()
            if len(parts) != 3 or parts[2] != self.context:
                return
            request = self.pending.get(parts[1])
            if not request or request["kind"] != "tool_approval" or request["expires_at"] <= time.time() * 1000:
                return
            approved = parts[0] == "/approve"
            await self.resolve(parts[1], "approved" if approved else "rejected", approved)
        elif isinstance(body, str) and body.startswith("/answer "):
            parts = body.split(" ", 3)
            if len(parts) != 4 or parts[2] != self.context:
                return
            request = self.pending.get(parts[1])
            if not request or request["kind"] != "ask_user" or request["expires_at"] <= time.time() * 1000:
                return
            try:
                result = self.answers(request, json.loads(parts[3])["responses"]) if parts[3].startswith("{") else (
                    {"questions": request["questions"], "answers": {request["questions"][0]["question"]: parts[3]}}
                    if len(request["questions"]) == 1 and parts[3].strip() else None)
            except (ValueError, KeyError, TypeError):
                return
            if result is None:
                return
            await self.resolve(parts[1], "answered", result)
        else:
            return
        self.seen.add(eid)
        self.data["events"][eid] = {"delivered": True, "control": True}
        self.save()

    def confirm_inputs(self, message):
        consumed = set(message.user_message_uuids or [])
        if message.user_message_uuid:
            consumed.add(message.user_message_uuid)
        for eid, native_id in list(self.steers.items()):
            if native_id in consumed:
                item = self.data['steers'][eid]
                if item.get('task_supplement'):
                    from native_handoff import commit_supplement
                    commit_supplement(message.session_id, native_id, eid, item)
                elif eid in self.group_inputs:
                    from native_handoff import commit_supplement
                    commit_supplement(message.session_id, native_id, eid, item, retire=False)
                    self.group_confirmed.append(self.group_inputs.pop(eid))
                else:
                    from native_handoff import persisted_supplement
                    path, _ = persisted_supplement(message.session_id, native_id, eid, item)
                    if self.backup_input:
                        self.backup_input(path)
                    receipt_type = "com.agentteams.session_receipt"
                    key = f"claudecode-{native_id}-read"
                    self.data.setdefault("interaction_receipts", {})[key] = {
                        "room": self.room, "type": receipt_type, "content": {
                            "version": 1, "status": "read",
                            "m.relates_to": {"rel_type": receipt_type, "event_id": eid},
                        },
                    }
                self.data["steers"][eid]["status"] = "consumed"
                self.continue_after(eid, item["body"])
                self.data["events"][eid] = {"delivered": True, "control": True}
                self.steers.pop(eid)
                self.save()
        return self.group_stop is not None or not self.steers

    async def poll(self, native):
        batch = await asyncio.to_thread(self.matrix.sync, self.cursor, 1000)
        await asyncio.to_thread(self.matrix.fill_timeline_gaps, batch, self.cursor, {self.room: "task" if self.task_identity else "personal"})
        for room, view in batch.get("rooms", {}).get("join", {}).items():
            for raw in view.get("timeline", {}).get("events", []):
                await self.handle(room, raw, native)
        self.cursor = batch["next_batch"]
        await self.expire()

    async def watch(self, native):
        next_check = 0
        while True:
            await self.poll(native)
            await self.check_supplement_feedback()
            if self.task_identity and not self.group:
                await self.start_group()
            if self.group:
                await self.poll_group(native)
            if self.current and time.monotonic() >= next_check:
                next_check = time.monotonic() + 2
                if not await asyncio.to_thread(self.current):
                    self.stopped = True
                    self.stop_started = time.monotonic()
                    await self.close("cancelled")
                    await native.interrupt()
                    # Keep receiving until native termination is acknowledged.
                    await asyncio.Event().wait()
            await asyncio.sleep(0.5)

    async def compaction(self, status):
        key = self.compaction_key or "compact:" + uuid.uuid4().hex
        self.compaction_key = key if status == "running" else None
        await self.tool(key, "context_compaction", {}, status)

    async def tool(self, key, name, fields, status, result=None):
        if not self.tools_visible and name != "context_compaction":
            return
        block = {**self.tools.get(key, {}), "type": "tool_call", "tool_name": name, "tool_call_id": f"{self.context}:{key}",
                 "status": status}
        if fields or "arguments" not in block:
            block["arguments"] = progress_value(fields)
        if self.files and name in {"Write", "Edit", "MultiEdit"} and status == "running" and isinstance(fields, dict) and not block.get("file_activity"):
            activity = await asyncio.to_thread(self.files.snapshot, fields.get("file_path"), self.workspace)
            if activity:
                block["file_activity"] = activity
        if status in {"succeeded", "failed"} and block.get("file_activity"):
            block["arguments"] = {"file_path": block["file_activity"]["path"]}
        if name in {"Bash", "Write", "Edit", "MultiEdit"} and hasattr(self.files, "observe"):
            self.files.observe(block, getattr(self, "task_output", None), command=name == "Bash")
        if name in {"Agent", "Task"} and "subagents" not in block and (fields.get("subagent_type") or fields.get("description") or fields.get("prompt")):
            title = fields.get("description") or fields.get("prompt")
            parts = [fields.get("name") or fields.get("subagent_type"), title]
            block["subagent_action"] = "spawn_agent"
            block["subagent_target"] = progress_text(" · ".join(
                value.strip().split("\n", 1)[0] for value in parts if isinstance(value, str) and value.strip()
            ))[:160]
            self.child_count += 1
            child_name = parts[0] if isinstance(parts[0], str) and parts[0].strip() else f"子智能体 {self.child_count}"
            block["subagents"] = [{"id": f"child-{self.child_count}", "name": progress_text(child_name.strip())[:48],
                                    "task": progress_text(title.strip().split("\n", 1)[0])[:120] if isinstance(title, str) else ""}]
        if "subagents" in block:
            state = "failed" if status == "failed" else "completed" if status == "succeeded" and not block["arguments"].get("run_in_background") else "running"
            block["subagents"] = [{**block["subagents"][0], "status": state}]
        block.setdefault("started_at", int(time.time() * 1000))
        if status in {"succeeded", "failed"}:
            block["finished_at"] = int(time.time() * 1000)
        if result is not None:
            block["result"] = progress_value(result)
        self.tools[key] = block
        await self.block("tool:" + key, block, f"{name}: {status}")

    async def stream(self, event):
        kind, index = event.get("type"), event.get("index")
        if kind == "message_start":
            await self.check_supplement_feedback()
            self.segment += 1
        elif kind == "content_block_start":
            block = event.get("content_block") or {}
            if block.get("type") == "thinking" and not self.hidden:
                self.fragments[index] = {"type": "thinking", "content": block.get("thinking", ""), "isStreaming": True}
        elif kind == "content_block_delta" and index in self.fragments:
            delta = event.get("delta") or {}
            if delta.get("type") == "thinking_delta":
                block = self.fragments[index]
                block["content"] = (block["content"] + delta.get("thinking", ""))[-16000:]
                last = block.get("_last", 0)
                if time.monotonic() - last > 1:
                    await self.block(f"thinking:{self.segment}:{index}", {k: redact(v) if k == "content" else v for k, v in block.items() if not k.startswith("_")}, block["content"])
                    block["_last"] = time.monotonic()
        elif kind == "content_block_stop" and index in self.fragments:
            block = self.fragments.pop(index)
            block.pop("_last", None)
            block.update(content=redact(block["content"]), isStreaming=False)
            await self.block(f"thinking:{self.segment}:{index}", block, block["content"])

    async def close(self, status, *, terminal=False):
        for key in list(self.pending):
            await self.resolve(key, status, False)
        if not terminal or self.terminal_sent:
            return
        if self.compaction_key:
            await self.compaction("failed")
        await self.flush_receipts()
        if self.group:
            for control in self.group_confirmed:
                await asyncio.to_thread(self.group.settle, control, "accepted")
            if self.group_stop:
                if self.task_identity and not await asyncio.to_thread(report_task_stop, self.task_identity):
                    await asyncio.to_thread(self.group.settle, self.group_stop, "rejected", "task_report_unconfirmed")
                    await asyncio.to_thread(self.group.close, "failed")
                    raise RuntimeError("Interrupted Task report could not be confirmed")
                await asyncio.to_thread(self.group.settle, self.group_stop, "stopped")
            await asyncio.to_thread(self.group.close, "stopped" if self.stopped else self.outcome)
        for index, fragment in list(self.fragments.items()):
            fragment.pop("_last", None)
            fragment.update(content=redact(fragment["content"]), isStreaming=False)
            await self.block(f"thinking:{self.segment}:{index}", fragment, fragment["content"])
            self.fragments.pop(index)
        if self.stopped:
            for key, tool in list(self.tools.items()):
                if tool["status"] in {"running", "pending"}:
                    await self.tool(key, tool["tool_name"], tool["arguments"], "failed", "Interrupted; any earlier effects require verification")
        kind = 'cancelled' if self.stopped else self.outcome
        if kind == 'completed' and not self.replied:
            kind = 'quiet'
        title = {'completed': '已完成', 'cancelled': '已停止', 'quiet': '已处理', 'failed': '执行失败'}[kind]
        # receive() may have already published the specific failure reason.
        if 'ending' not in self.messages:
            await self.block('ending', {'type': 'end', 'kind': kind, 'title': title}, title)
        self.terminal_sent = True
