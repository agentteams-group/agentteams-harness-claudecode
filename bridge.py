"""Managed Claude Code member. Keep Matrix delivery separate from inference."""
import asyncio
from contextlib import nullcontext
from claude_assistant_topics import private_admission, room_key
from context_control import session_scope, start_context
import hashlib
import threading
import json
import os
from pathlib import Path
import random
import re
import tempfile
import subprocess
import sys
import time
from urllib.error import HTTPError
from urllib.parse import urlencode

import yaml
from bridge_state import atomic_write
from matrix_bridge import (changed_outbox_transactions, managed_rooms, managed_matrix_event,
                           materialize_attachment, reply_mention_user_ids, snapshot_outbox, workspace_output_path)
from matrix_channel import MatrixClient
from runtime_observability import event as trace
from task_coordination import notification, IgnoredNotification
from worker_matrix_raw import require_unencrypted_room
from worker_matrix_state import WorkerMatrix
from task_recovery import RecoveryConflict
from worker_sessions import WorkerSessions
from worker_runtime_config import WORKER_CONFIG_REFRESH_SECONDS, project, refresh_worker_snapshot

from turn import role_of, run_turn
from task_worker import native, recover_work, remember_checkpoint, transcript_digest
from native_handoff import flush_handoffs
from worker_handoff import recovery_scanned
from worker_sync import scan, deliver_message
from interaction import MatrixTurn, TurnStopped
from agentteams_receipts import Receipts
from protected_cli import SIGNER_ENV


def mc(*args):
    return subprocess.run(["mc", *map(str, args)], check=True, capture_output=True, text=True, timeout=120).stdout


def retry_delay(error, attempt):
    # Poll again with a fresh snapshot after a concurrent ledger update.
    if attempt == 1 and isinstance(error, RecoveryConflict):
        try:
            detail = json.loads(str(error))
        except ValueError:
            detail = None
        if isinstance(detail, dict) and detail.get("message") == "worker runtime state changed":
            return 0
    if not isinstance(error, (OSError, ValueError, RuntimeError, subprocess.SubprocessError)):
        # The SDK wraps its control-plane timeout in a plain Exception.
        if not isinstance(error.__cause__, TimeoutError):
            return None
    if isinstance(error, HTTPError):
        if error.code != 429 and not 500 <= error.code < 600:
            return None
        try:
            milliseconds = json.load(error).get("retry_after_ms")
        except (OSError, ValueError, AttributeError):
            milliseconds = None
        if isinstance(milliseconds, int) and milliseconds >= 0:
            return milliseconds / 1000
    return 2 ** (attempt - 1) + random.uniform(0, 0.5)


class MemberState:
    def __init__(self, config):
        self.config = config
        self.prompt_inputs = None
        if os.getenv(SIGNER_ENV):
            from agentteams_prompt_origin import PromptInputs
            self.prompt_inputs = PromptInputs()
        self.registered_start = False
        self.save_lock = threading.Lock()
        self.snapshot_lock = threading.Lock()
        self.handoff_checked = {}
        self.journal = config.parent / "claude-code.json"
        self.workspace = Path(os.environ["TEAMHARNESS_WORKSPACE"])
        self.projects = Path(os.environ["CLAUDE_CONFIG_DIR"]) / "projects"
        self.workspace.mkdir(parents=True, exist_ok=True)
        self.projects.mkdir(parents=True, exist_ok=True)
        self.storage_prefix = os.getenv("AGENTTEAMS_STORAGE_PREFIX", "").rstrip("/")
        self.remote = self.storage_prefix + "/agents/" + os.environ["AGENTTEAMS_WORKER_NAME"] if self.storage_prefix else ""
        self.next_config_refresh = 0.0
        self.refresh()
        if self.remote:
            rows = mc("ls", "--json", self.remote + "/runtime/")
            if any(json.loads(line).get("key") == self.journal.name for line in rows.splitlines()):
                mc("cp", self.remote + "/runtime/" + self.journal.name, self.journal)
        self.data = json.loads(self.journal.read_text()) if self.journal.exists() else {
            "cursor": None, "sessions": {}, "events": {}}
        if self.remote:
            keys = [json.loads(row)["key"] for row in mc("ls", "--json", self.remote + "/").splitlines()]
            native_keys = [json.loads(row)["key"] for row in mc("ls", "--json", self.remote + "/claude-code/").splitlines()] if "claude-code/" in keys else []
            if "projects/" in native_keys:
                # Preserve a newer local transcript if the previous process died before its upload.
                with tempfile.TemporaryDirectory(dir=self.projects.parent) as incoming:
                    mc("mirror", "--overwrite", self.remote + "/claude-code/projects/", incoming)
                    for source in Path(incoming).rglob("*.jsonl"):
                        target = self.projects / source.relative_to(incoming)
                        if not target.exists() or source.read_bytes().startswith(target.read_bytes()):
                            target.parent.mkdir(parents=True, exist_ok=True)
                            source.replace(target)
            if "workspace/" in keys:
                mc("mirror", "--overwrite", self.remote + "/workspace/", self.workspace)

    def refresh(self):
        if not self.storage_prefix or time.monotonic() < self.next_config_refresh:
            return
        self.next_config_refresh = time.monotonic() + WORKER_CONFIG_REFRESH_SECONDS
        try:
            refresh_worker_snapshot(self.config, self.storage_prefix, os.environ["AGENTTEAMS_WORKER_NAME"], load_member)
        except (OSError, ValueError, TypeError, KeyError, subprocess.SubprocessError, yaml.YAMLError) as error:
            if not self.config.is_file():
                raise
            trace("runtime.config_refresh_failed", error_type=type(error).__name__)

    def save(self):
        with self.save_lock:
            atomic_write(self.journal, json.dumps(self.data, ensure_ascii=False))
            if self.remote:
                mc("cp", self.journal, self.remote + "/runtime/" + self.journal.name)

    def flush_task_handoffs(self, actor):
        flush_handoffs(self.projects, self.handoff_checked, actor, native, self.backup_transcript)

    def backup_transcript(self, path):
        if self.remote:
            with self.snapshot_lock:
                mc("cp", path, self.remote + "/claude-code/projects/" + path.relative_to(self.projects).as_posix())

    def snapshot(self):
        if self.remote:
            with self.snapshot_lock:
                mc("mirror", "--overwrite", self.projects, self.remote + "/claude-code/projects/")
                mc("mirror", "--overwrite", self.workspace, self.remote + "/workspace/")


def matrix_ids(values, domain):
    return [value if value == "*" or (value.startswith("@") and ":" in value)
            else "@" + value.lstrip("@") + ":" + domain for value in values]


def load_member(path):
    record = yaml.safe_load(path.read_text())
    worker = os.environ["AGENTTEAMS_WORKER_NAME"]
    if role_of(record) == "manager":
        if worker != "manager" or os.environ.get("AGENTTEAMS_AGENT_ROLE") != "manager":
            raise ValueError("Unexpected Manager identity")
        domain = os.environ["AGENTTEAMS_MATRIX_DOMAIN"]
        admin = os.getenv("AGENTTEAMS_ADMIN_USER", "admin")
        policy = record["desired"].get("channelPolicy") or {}
        record.setdefault("matrix", {})["transport"] = {
            "homeserver": os.environ["AGENTTEAMS_MATRIX_URL"], "groupPolicy": "allowlist",
            "groupAllowFrom": matrix_ids([admin, *(policy.get("groupAllowExtra") or [])], domain),
            "dm": {"policy": "allowlist", "allowFrom": matrix_ids([admin, *(policy.get("dmAllowExtra") or [])], domain)}}
    config = project(record, "claudecode", worker)
    transport = config["channels"]["matrix"]
    if str(transport.get("encryption")).lower() in {"true", "1"} or os.getenv("AGENTTEAMS_MATRIX_E2EE", "").lower() in {"true", "1"}:
        raise ValueError("Claude Code requires unencrypted Matrix rooms")
    return record, transport, config["models"]["providers"]["agentteams-gateway"]


def permits_group(room, raw, rooms, member, transport, deny):
    if rooms.get(room) != "team":
        return False
    sender = raw.get("sender")
    denied = matrix_ids(deny.get("groupDenyExtra") or [], member["matrixUserId"].split(":", 1)[1])
    allowed = transport.get("groupAllowFrom") or []
    policy = transport.get("groupPolicy")
    return ("*" not in denied and sender not in denied
            and (policy == "open" or (policy == "allowlist" and (sender in allowed or "*" in allowed))))


def admitted(raw, room, rooms, member, agents, transport, deny):
    own = member["matrixUserId"]
    sender, event_id = raw.get("sender"), raw.get("event_id")
    event_type = raw.get("type")
    if not sender or not event_id or (raw.get("unsigned") or {}).get("redacted_because"):
        return None
    if event_type != "m.room.message" and not (
        event_type == "org.agentteams.coordination" and "org.agentteams.coordination" in (raw.get("content") or {})
    ):
        return None
    blocked = deny.get("dmDenyExtra" if rooms.get(room) == "personal" else "groupDenyExtra") or []
    denied = matrix_ids(blocked, own.split(":", 1)[1])
    if "*" in denied or sender in denied:
        return None
    content = raw.get("content") or {}
    if "org.agentteams.coordination" in content:
        try:
            packet = notification(content, room, sender, own, event_id=event_id)
        except IgnoredNotification:
            return None
        event = {"body": packet["text"], "coordination_session": packet["session_id"],
                 "_task_protocol_meta": packet["meta"]}
    else:
        personal = rooms.get(room) == "personal"
        policy = transport.get("dm", {}).get("policy") if personal else transport.get("groupPolicy")
        if policy not in {"allowlist", "open"}:
            return None
        parsed = managed_matrix_event({"room_id": room, "event_id": event_id, "input": raw},
                                      rooms, own, agents, transport)
        if not parsed:
            return None
        event = parsed[2]
        wire = event.get("execution_control")
        if (personal and isinstance(wire, dict) and wire.get("action") == "steer"
                and wire.get("agent_id") == own and isinstance(wire.get("run_id"), str)
                and wire["run_id"].startswith("$") and "com.agentteams.answer" not in content):
            # The live turn polls controls separately. The inbox owns any unclaimed supplement.
            event.pop("execution_control")
            event["_promoted_control"] = True
        elif parsed[0] == "control" or event.get("body", "").split(" ", 1)[0] in {"/approve", "/reject", "/answer", "/cancel", "/steer"}:
            event["control"] = True
    return {**event, "event_id": event_id, "room_id": room, "sender": sender,
            "carrier": content.get("com.agentteams.trace") or {}}


def manager_inputs(events):
    seen = set()
    for event in events:
        # An inference result acknowledges only its actual source event. Equal
        # text is not evidence that independent Human requests are duplicates.
        if event["event_id"] not in seen:
            seen.add(event["event_id"])
            yield event


def message_workspace(root, room, slot):
    if slot.get("room_workspace"):
        return root / ".rooms" / hashlib.sha256(room.encode()).hexdigest()
    return root


def reporting_context(event, agents):
    """Resolve the current Matrix sender independently of body text and session history."""
    room, sender = event.get("room_id") or "", event.get("sender") or ""
    if not room.startswith("!") or not sender.startswith("@") or sender in agents:
        return ""
    from task_coordination import controller_json
    try:
        data = controller_json("chat/timezone?" + urlencode({"room": room, "sender": sender}))
        zone = data.get("effectiveTimezone") if isinstance(data, dict) else None
        if isinstance(zone, str) and re.fullmatch(r"[A-Za-z0-9_+./-]{1,128}", zone):
            return (f"Current sender's verified reporting timezone for this turn: {zone}. "
                    "Use this fresh lookup unless explicitly asked for another zone. "
                    "Include the zone when reporting a time.")
    except (KeyError, OSError, ValueError):
        pass
    return "Sender timezone lookup failed. Label times UTC unless an explicit zone was requested."


def creation_hint(task):
    sources = task.get("sources")
    if not sources or task.get("role") not in {"leader", "manager", "team_leader"}:
        return ""
    if len(sources) == 1:
        return "For task create, the framework binds this message automatically. Omit inputId and relatedInputIds. Never reuse earlier turns' references."
    refs = [{key: source[key] for key in ("inputId", "eventId")} for source in sources]
    return ("For task create, select the original request's inputId only from these current inputs. "
            "Use relatedInputIds only for amendments to that request.\n[Task input references]\n" + json.dumps(refs))


def execute(state, client, record, provider, event, agents, *, matrix=None, claim=None):
    control = getattr(state, "context_control", None)
    with control.turn(event["room_id"]) if control and not event.get("coordination_session") else nullcontext():
        if room_key(event["room_id"]) in state.data.get("purged_topics", {}):
            return
        while execute_input(state, client, record, provider, event, agents, matrix, claim):
            pass  # The Controller supplied a newer verified input frontier.


def execute_input(state, client, record, provider, event, agents, matrix, claim):
    events = state.data["events"]
    eid, room = event["event_id"], event["room_id"]
    manager_receipts = Receipts(state.workspace.parent) if role_of(record) == "manager" else None
    if manager_receipts and manager_receipts.was_completed(room, eid):
        return
    slot = events.get(eid)
    if slot and (slot.get("stage") == "failed" or (slot.get("delivered") and not claim)):
        return
    require_unencrypted_room(client, room)
    scope = session_scope(record, role_of(record), room, event.get("coordination_session"))
    packet = (event.get("_task_protocol_meta") or {}).get("teamharness_coordination") or {}
    phase = packet.get("kind") in {"handoff", "task_submitted", "main_task_ready"}
    if slot is None:
        slot = events[eid] = {"stage": "prepare", "room_workspace": bool(claim or event.get("_private_owner")), "room_id": room}
    resuming = bool(claim and not phase and (slot.get("stage") == "inference"
        or ((claim.get("execution") or {}).get("checkpoint") or {}).get("completed_steps")))
    if resuming:
        claim = matrix.message_current(claim["identity"])
    if slot.get("stage") == "inference" and (slot.get("replayable") or resuming) and not phase:
        slot["stage"] = "refresh" if slot.get("refreshedInputs") else "prepare"
    if slot.get("stage") in {"prepare", "refresh"}:
        if slot.get("attempts", 0) >= 3:
            slot["stage"] = "failed"
            state.save()
            raise RuntimeError("This Matrix input exhausted its three inference attempts")
        # Preparation uses the same authoritative event and idempotent Task begin on redelivery.
        prepared = subprocess.run([sys.executable, str(Path(__file__).with_name("team_tools.py")), "prepare"],
            input=json.dumps({"event": event, "role": role_of(record)}), capture_output=True,
            text=True, check=True, timeout=60)
        task = json.loads(prepared.stdout)
        if slot.get("stage") == "refresh":
            task.update(slot["updatedContext"])
            task.pop("inputRefreshPending", None)
        if task is None:
            slot["delivered"] = True
            state.save()
            return
        output_directory = (task.get("context") or {}).get("outputDirectory")
        workspace = message_workspace(state.workspace, room, slot)
        if output_directory:
            workspace = Path(output_directory)
        workspace.mkdir(parents=True, exist_ok=True)
        if not packet and eid.startswith("$"):
            task["artifactOutbox"] = str(workspace.resolve() / "outbox")
        before = snapshot_outbox(workspace)
        body = event["body"]
        if slot.get("stage") == "refresh":
            body = "\n".join(f"[Message {f['eventId']}]\n{f['body']}" for f in slot["refreshedInputs"])
        if event.get("kind") in {"file", "image"}:
            body, _ = materialize_attachment(event, client, workspace, 25 * 1024 * 1024)
        middle = state.data.get("deliveryContext", {})
        delivery = {}
        if role_of(record) == "manager" and os.getenv("AGENTTEAMS_CONTROLLER_URL") and not packet:
            delivery = native({"operation": "delivery_context", "room": room, "middle": middle, "inputText": body})
        task["actor"] = record["member"]["matrixUserId"]
        facts = {k: task[k] for k in ("fact", "roster") if task.get(k)}
        if task.get("context"):
            facts["context"] = native({"operation": "model_context", "context": task["context"]})
        hints = [*delivery.get("facts", []), json.dumps(facts, ensure_ascii=False) if facts else "", creation_hint(task)]
        if not packet and slot.get("stage") != "refresh" and event.get("sender") != task["actor"]:
            hints.append(reporting_context(event, agents))
        if (role_of(record) == "manager" and not packet and event.get("sender") and
                (event.get("_private_owner") == event["sender"] or room == record["member"].get("personalRoomId"))):
            hints.append("You are in a verified private Manager conversation with " + event["sender"] +
                         ". Use gateway-management here for secure input with this Matrix recipient. "
                         "The Controller checks admin/L1 permission. Do not redirect to another DM.")
        prompt = "\n".join([*(hint for hint in hints if hint), body])
        if event.get("_leader_intake"):
            from leader_room_input import triage_prompt
            prompt = triage_prompt(room, eid, prompt)
            task["leaderIntake"] = True
        task.update(room=room, coordination=packet, carrier=event.get("carrier", {}))
        slot.update(stage="inference", replayable=True, attempts=slot.get("attempts", 0) + 1)
        state.save()

        def before_effect():
            if slot.get("replayable"):
                slot["replayable"] = False
                state.save()

        session = state.data["sessions"].get(scope)
        cache_checkpoint = None
        if claim and not phase:
            sessions = WorkerSessions("claudecode", recovery=matrix.recovery)
            work = {"kind": "message", "event_key": claim["identity"]["event_key"]}
            if resuming:
                view = sessions.load(work)
                ref = (view.get("cache") or {}).get("native_ref")
                session = ref if sessions.usable(view, ref, transcript_digest(state.projects, ref)) else None
                prompt = claim.get("resume_text", "") + "\n" + prompt
            def cache_checkpoint(native_ref, call_id, saved_execution):
                return remember_checkpoint(state, sessions, work, matrix.recovery, native_ref, call_id, saved_execution)
        try:
            source = ""
            if (claim and not phase and role_of(record) == "leader"
                    and (inputs := getattr(state, "prompt_inputs", None)) is not None):
                source = inputs.take(event)
                trace("prompt.origin", event_id=eid, current_matrix_input=bool(source))
            session, answer = asyncio.run(run_turn(record, provider, workspace, prompt,
                session, task, Path(os.environ["AGENTTEAMS_PLUGIN_DIR"]), on_effect=before_effect, on_checkpoint=cache_checkpoint,
                interaction=MatrixTurn(client, record, event, state.data, state.save,
                                       workspace=workspace, managed_message=bool(claim and not packet), backup_input=state.backup_transcript),
                **({"prompt_origin": source} if source else {}),
                **({'message_identity': claim['identity']} if claim else {})))
        except TurnStopped as stopped:
            if claim:
                matrix.message_cancel(claim["identity"])
            slot.update(stage="stopped", delivered=True)
            if stopped.session:
                state.data["sessions"][scope] = stopped.session
            state.snapshot()
            state.save()
            return
        except Exception:
            if phase:
                slot["stage"] = "retry_phase"
                state.save()
            raise
        state.data["sessions"][scope] = session
        if task.get("refresh"):
            update = task["refresh"]
            if not update["refreshedInputs"] or update["refreshedInputs"] == slot.get("refreshedInputs"):
                raise RuntimeError("Input refresh did not advance the verified frontier")
            state.snapshot()
            slot.update(stage="refresh", attempts=0, updatedContext=update["contextUpdate"], refreshedInputs=update["refreshedInputs"])
            state.save()
            return True
        receipt = task.get("_completed")
        if receipt and phase and packet["kind"] in {"handoff", "task_submitted"} and not receipt.get("displayText"):
            slot["silent_receipt"] = receipt["receiptId"]
        if event.get("_leader_intake") or packet.get("kind") == "task_persist":
            from leader_room_input import leader_result
            answer = leader_result(answer)
        slot["answer"] = answer
        if not output_directory and packet.get("kind") != "task_persist":
            slot["output_transactions"] = changed_outbox_transactions(workspace, before, room, eid)
            slot["outputs"] = list(slot["output_transactions"])
        if delivery.get("acknowledgements"):
            state.data["deliveryContext"] = native({"operation": "ack_delivery_context", "middle": middle,
                                                   "acknowledgements": delivery["acknowledgements"]})
        slot["stage"] = "snapshot"
        state.save()
    if slot.get("stage") == "snapshot":
        state.snapshot()
        slot["stage"] = "reply"
        state.save()
    if phase and slot.get("stage") in {"inference", "retry_phase"}:
        status = native({"operation": "admit_event", "eventId": packet["id"], "nativeEventId": eid, "action": "retry"})
        if not any(status.get(k) is True for k in ("settled", "retry_queued", "reused", "replaced", "failed")):
            raise RuntimeError("Coordination phase has no confirmed retry or completion")
        slot.update(stage="reconciled", delivered=True)
        state.save()
        return
    if packet.get("kind") == "assistant_digest":
        if claim:
            matrix.message_cancel(claim["identity"])
        slot.update(stage="completed", delivered=True)
        state.save()
        return
    if (event.get("_leader_intake") or packet.get("kind") == "task_persist") and "answer" in slot:
        from leader_room_input import quiet_leader_result
        if quiet_leader_result(slot["answer"] or ""):
            if claim:
                matrix.message_save_reply(claim["identity"], "NO_REPLY")
                matrix.message_complete(claim["identity"])
            slot.update(stage="completed", delivered=True)
            state.save()
            return
    answer = slot.get("answer") or "This turn was interrupted. Verify any tool effects before sending a new request."
    require_unencrypted_room(client, room)
    if slot.get("silent_receipt"):
        if claim:
            matrix.message_save_reply(claim["identity"], answer)
            matrix.message_complete(claim["identity"])
        slot.update(stage="completed", delivered=True)
        state.save()
        return
    if claim is None:
        reply_id = client.send_text(room, answer, "" if packet.get("kind") == "task_persist" else eid, "claude-code:" + eid, reply_mention_user_ids(
            event, answer, agents, record["member"]["matrixUserId"]), progress_only=False, run_id=eid)
        if not reply_id.startswith("$"):
            raise RuntimeError("Matrix did not acknowledge the saved reply")
    else:
        saved = matrix.message_save_reply(claim["identity"], answer)
        deliver_message(client, matrix, saved, event, record["member"]["matrixUserId"], answer)
    for output in slot.get("outputs", []):
        txn = slot.get("output_transactions", {}).get(output, eid + ":file:" + output)
        file_id = client.send_file(room, workspace_output_path(message_workspace(state.workspace, room, slot), output), eid, txn)
        if not file_id.startswith("$"):
            raise RuntimeError("Matrix did not acknowledge the saved file")
    slot["delivered"] = True
    for frame in event.get("frames") or []:
        if frame["event_id"] != eid:
            events[frame["event_id"]] = {"delivered": True, "inferenceEvent": eid}
    for frame in slot.get("refreshedInputs") or []:
        if frame["eventId"] != eid:
            events[frame["eventId"]] = {"delivered": True, "inferenceEvent": eid}
    state.save()
    if manager_receipts:
        manager_receipts.enqueue(room, eid, "completed")
        manager_receipts.flush(client.request)


def start_room(running, room, target, *args, **kwargs):
    def execute():
        try:
            target(*args, **kwargs)
        except Exception as error:
            trace("inference.interrupted", room_id=room, error_type=type(error).__name__, error=str(error)[:1024])

    thread = threading.Thread(target=execute)
    thread.start()
    running[room] = thread


def poll(state, ready, running=None):
    state.refresh()
    record, transport, provider = load_member(state.config)
    state.context_member = (record, transport, provider)
    member = record["member"]
    if not state.registered_start and role_of(record) != "manager" and os.getenv("AGENTTEAMS_CONTROLLER_URL"):
        WorkerMatrix("claudecode").start()
        state.registered_start = True
    team = record.get("team") or {}
    rooms = {room: kind for room, kind in ((member.get("personalRoomId"), "personal"),
                                           (team.get("teamRoomId"), "team")) if room}
    agents = {m["matrixUserId"] for m in team.get("members") or []
              if m.get("role") != "human" and m.get("matrixUserId")}
    client = MatrixClient(transport["homeserver"], transport["accessToken"])
    if not ready and (state.data.get("interaction_pending") or state.data.get("interaction_receipts")):
        pending = next(iter(state.data.get("interaction_pending", {}).values()), {})
        event = {"event_id": pending.get("run_id", "restart"), "room_id": pending.get("room_id", ""), "sender": member["matrixUserId"]}
        asyncio.run(MatrixTurn(client, record, event, state.data, state.save).retire_previous(all_rooms=True))
    elif not running and state.data.get("interaction_receipts"):
        event = {"event_id": "receipt", "room_id": "", "sender": member["matrixUserId"]}
        try:
            asyncio.run(MatrixTurn(client, record, event, state.data, state.save).flush_receipts())
        except (OSError, ValueError, RuntimeError) as error:
            trace("matrix.receipt.deferred", error=type(error).__name__)
    route = private_admission(client, record, state.data, admitted)
    worker = role_of(record) != "manager" and bool(os.getenv("AGENTTEAMS_CONTROLLER_URL"))
    if worker:
        scan_args = (client, record, transport, rooms, agents, ready, route, state.data["events"])
        options = {"busy_rooms": running} if running else {}
        if state.data.get("steers"):
            options["steers"] = state.data["steers"]
        if (role_of(record) == "leader" and (room := team.get("teamRoomId"))
                and (inputs := getattr(state, "prompt_inputs", None)) is not None):
            options["observe_live"] = lambda since, payload: inputs.observe(since, payload, room)
        matrix, pending, assignments = scan(*scan_args, **options)
        if not running:
            state.flush_task_handoffs(member["matrixUserId"])
        if running is None:
            recover_work(state, client, record, provider, assignments)
        else:
            from task_recovery import Recovery
            recovery = Recovery(device_delivery=True)
            tasks = recovery.discover()
            recovery_scanned()
            for entry in tasks["tasks"]:
                task = entry["task"]
                room = task.get("room_id")
                if not room or room in running or not task.get("task_plan_id"):
                    continue
                start_room(running, room, recover_work, state, client, record, provider, assignments,
                    recovery=recovery, snapshot={**tasks, "tasks": [entry]})
        if not ready:
            subprocess.run(["agt", "worker", "report-ready", "--name", os.getenv("AGENTTEAMS_WORKER_CR_NAME")
                            or os.environ["AGENTTEAMS_WORKER_NAME"]], check=True, timeout=20)
            recovery_scanned()
            trace("runtime.ready", evidence="matrix_sync_and_task_scan")
        for event, claim in pending:
            if running is None:
                execute(state, client, record, provider, event, agents, matrix=matrix, claim=claim)
            elif event["room_id"] not in running:
                start_room(running, event["room_id"], execute, state, client, record, provider,
                    event, agents, matrix=matrix, claim=claim)
        return
    since = state.data["cursor"]
    batch = client.sync(since, WORKER_CONFIG_REFRESH_SECONDS * 1000 if ready else 0)
    joined = managed_rooms(client, batch, rooms, member["matrixUserId"], transport)
    if role_of(record) == "manager":
        for room in joined:
            rooms.setdefault(room, "team")
    client.fill_timeline_gaps(batch, since, {room: rooms.get(room, "team") for room in joined})
    if not ready:
        if os.getenv("AGENTTEAMS_CONTROLLER_URL"):
            subprocess.run(["agt", "worker", "report-ready", "--name", os.getenv("AGENTTEAMS_WORKER_CR_NAME")
                            or os.environ["AGENTTEAMS_WORKER_NAME"]], check=True, timeout=20)
        trace("runtime.ready", evidence="matrix_sync")
    for room, view in batch.get("rooms", {}).get("join", {}).items():
        if room not in joined:
            continue
        inputs = []
        for raw in view.get("timeline", {}).get("events", []):
            eid = raw.get("event_id")
            if state.data["events"].get(eid, {}).get("delivered") or eid in state.data.get("steers", {}):
                continue
            event = route(raw, room, rooms, member, agents, transport, record["desired"].get("channelPolicy") or {})
            if event and not event.get("control"):
                inputs.append(event)
        for event in manager_inputs(inputs) if role_of(record) == "manager" else inputs:
            execute(state, client, record, provider, event, agents)
    if role_of(record) != "manager":
        recovery_scanned()
    if since != batch["next_batch"]:
        state.data["cursor"] = batch["next_batch"]
        state.data["events"] = dict(list(state.data["events"].items())[-512:])
        state.save()


def main():
    from telemetry import configure
    configure()
    state = MemberState(Path(os.environ["TEAMHARNESS_RUNTIME_CONFIG"]))
    ready = False
    failures = 0
    running = {}
    server = start_context(state, role_of, message_workspace)
    try:
        while True:
            for room, thread in list(running.items()):
                if not thread.is_alive():
                    thread.join()
                    del running[room]
            try:
                poll(state, ready, running)
                ready = True
                failures = 0
            except Exception as error:
                failures += 1
                trace("matrix.failed", error_type=type(error).__name__, error=str(error)[:1024])
                delay = retry_delay(error, min(failures, 5))
                delay = min(30, delay) if delay is not None else 30
                trace("matrix.retry_scheduled", attempt=failures, retry_in_seconds=delay)
                time.sleep(delay)
    finally:
        if server:
            server.shutdown()
            server.server_close()
        for thread in running.values():
            thread.join()


if __name__ == "__main__":
    main()
