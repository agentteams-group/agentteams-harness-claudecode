"""Use the shared Matrix cursor and pending inbox for managed Workers."""
import logging

from leader_room_input import is_leader_intake, managed_leader_room_input, quiet_leader_result
from task_coordination import include_task_rooms, requires_room_history
from matrix_bridge import managed_rooms
from worker_matrix_history import history_blocking
from worker_matrix_state import WorkerMatrix, matrix_event_key
from worker_matrix_delivery import confirm_bound
from worker_matrix_raw import RawWorkerSync, publish_raw_saved


log = logging.getLogger(__name__)


def scan(client, record, transport, rooms, agents, ready, admitted, events, *, busy_rooms=(), observe_live=None, steers=None):
    member = record["member"]
    own = member["matrixUserId"]
    matrix = WorkerMatrix("claudecode", device_delivery=True)
    joined = set()
    policy = record["desired"].get("channelPolicy") or {}

    def observe(batch):
        joined.clear()
        joined.update(managed_rooms(client, batch, rooms, own, transport))
        include_task_rooms(rooms, joined)
        return joined

    def classify(room, raw):
        event = admitted(raw, room, rooms, member, agents, transport, policy)
        if event and not event.get("control"):
            packet = (event.get("_task_protocol_meta") or {}).get("teamharness_coordination") or {}
            if packet.get("kind") == "task_assigned":
                return "task_notification", packet["task_id"]
            return "message", None

    def leader_intake(room, raw):
        if not permits_group(room, raw, rooms, member, transport, policy):
            return False
        return managed_leader_room_input(room, raw, own)

    from bridge import permits_group
    receiver = RawWorkerSync(matrix, client, own, classify, observe,
        event_types=("m.room.message", "org.agentteams.coordination"), leader_intake=leader_intake,
        **({"observe_live": observe_live} if observe_live else {}))
    receiver.ready = ready
    snapshot, _ = receiver.poll(10000 if ready else 0)
    pending, assignments = [], {}
    queued_rooms = set(busy_rooms)
    def pending_unavailable(_key, error):
        log.warning("Managed Matrix retained input unavailable; leaving it pending: %s", type(error).__name__)

    for row in matrix.pending(snapshot, on_unavailable=pending_unavailable):
        room = row["room_id"]
        try:
            if (room in busy_rooms or room not in joined or (history_blocking(snapshot, room, row)
                    and requires_room_history(row, own))):
                continue
            if is_leader_intake(row):
                raw = row["input"]
                if not permits_group(room, raw, rooms, member, transport, policy):
                    continue
                event = {"_leader_intake": True, "body": raw["content"]["body"], "room_id": room,
                         "sender": raw["sender"], "event_id": row["event_id"],
                         "carrier": raw["content"].get("com.agentteams.trace") or {}}
            else:
                event = admitted({**row["input"], "event_id": row["event_id"]}, room, rooms, member, agents, transport, policy)
            if not event or event.get("control"):
                continue
            if event.get("_promoted_control"):
                eid = row["event_id"]
                previous = (steers or {}).get(eid, {})
                if previous.get("status") == "pending":
                    continue
                slot = events.get(eid, {})
                if previous.get("status") == "consumed" or (slot.get("delivered") and slot.get("control")):
                    claim = matrix.message_claim(matrix_event_key(room, eid))
                    if claim["recovery"] == "resume" and not claim["execution"].get("checkpoint"):
                        matrix.message_cancel(claim["identity"])
                    continue
            if row.get("promoted_for"):
                event["_promoted_control"] = True
            packet = (event.get("_task_protocol_meta") or {}).get("teamharness_coordination") or {}
            if packet.get("kind") == "task_assigned" and row["intent"] == "message":
                # Older inputs retained the ordinary-message classification. The
                # authenticated notification belongs to recover_work, never to a
                # second inference path. Retire only an unused ordinary claim.
                claim = matrix.message_claim(matrix_event_key(room, row["event_id"]))
                if claim["recovery"] == "resume" and not claim["execution"].get("checkpoint"):
                    matrix.message_cancel(claim["identity"])
                assignments[packet["task_id"]] = event
                continue
            if row["intent"] == "task_notification":
                task_id = (row.get("work") or {}).get("task_id")
                if task_id and task_id == packet.get("task_id"):
                    assignments[task_id] = event
            elif row["intent"] == "message":
                if room in queued_rooms:
                    continue
                claim = matrix.message_claim(matrix_event_key(room, row["event_id"]))
                if claim["recovery"] == "deliver":
                    slot = events.get(event["event_id"]) or {}
                    if packet.get("kind") == "assistant_digest":
                        matrix.message_cancel(claim["identity"])
                    elif slot.get("silent_receipt"):
                        if slot.get("answer") != claim["saved_result"]:
                            raise RuntimeError("Saved coordination receipt differs from its native result")
                        matrix.message_complete(claim["identity"])
                    else:
                        deliver_message(client, matrix, claim, event, own, claim["saved_result"])
                elif claim["recovery"] == "resume":
                    queued_rooms.add(room)
                    pending.append((event, claim))
        except Exception as exc:
            # The row remains in the shared inbox. A failed admission or saved
            # reply must not make this scan drop work from other rooms.
            if row["intent"] == "message":
                matrix.message_recovery_failed(matrix_event_key(room, row["event_id"]))
            log.warning("Managed Matrix work pending in %s: %s", room, type(exc).__name__)
    return matrix, pending, assignments


def deliver_message(client, matrix, claim, event, own, answer):
    identity = claim["identity"]
    packet = (event.get("_task_protocol_meta") or {}).get("teamharness_coordination") or {}
    if packet.get("kind") == "main_task_ready" and answer.strip() == "NO_REPLY":
        # Retry the saved delivery, never replay inference after an uncertain RPC.
        from task_recovery import RecoveryUnavailable
        status = matrix.recovery.request("POST", "coordination/events/" + packet["id"] + "/phase",
            {"action": "retry", "native_event_id": event["event_id"], "process_id": identity["process_id"]})
        if not any(status.get(k) is True for k in ("settled", "retry_queued", "reused", "replaced", "failed")):
            raise RecoveryUnavailable("Task closure has no confirmed disposition")
        return matrix.message_complete(identity)
    if (event.get("_leader_intake") or packet.get("kind") == "task_persist") and quiet_leader_result(answer):
        return matrix.message_complete(identity)

    def bind(checkpoint):
        saved = matrix.message_checkpoint(identity, checkpoint)
        confirm_bound(saved["execution"], identity, "claudecode", checkpoint)

    reply = publish_raw_saved(client, event["room_id"], answer, claim["execution"]["checkpoint"],
                              own, bind, content={"org.agentteams.run_id": event["event_id"],
                                  **({} if packet.get("kind") == "task_persist" else
                                     {"m.relates_to": {"m.in_reply_to": {"event_id": event["event_id"]}}})})
    return matrix.message_delivered(identity, reply)
