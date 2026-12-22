"""Authenticated private assistant rooms and room-bound native cleanup."""
import hashlib
import json
import shutil
from urllib.parse import quote


def private_owner(events, own, manager):
    state = {e["type"]: e for e in events if e.get("state_key") == "" and e.get("type")}
    meta = state.get("room.meta", {})
    content = meta.get("content") or {}
    kind = content.get("roomKind")
    if kind != "assistant_topic" and not (manager and kind == "direct_room"):
        return None
    # An invalid private marker must not fall back to two-member DM detection.
    if meta.get("sender") != own or state.get("m.room.create", {}).get("sender") != own:
        return ""
    if kind == "assistant_topic":
        if content.get("assistantId") != own or not content.get("conversationId"):
            return ""
        owner = content.get("ownerId")
    else:
        identity, admin = content.get("manager"), content.get("admin")
        if not content.get("managerName") or not isinstance(identity, dict) or identity.get("userId") != own:
            return ""
        owner = admin.get("userId") if isinstance(admin, dict) else None
    if not isinstance(owner, str) or not owner.startswith("@") or owner == own:
        return ""
    joined = {e["state_key"] for e in events if e.get("type") == "m.room.member"
              and (e.get("content") or {}).get("membership") == "join"}
    return owner if joined == {own, owner} else ""


def room_key(room):
    return hashlib.sha256(room.encode()).hexdigest()


def private_admission(client, record, data, admit):
    """Cache only within one poll. Resume/retained inputs recheck Matrix state."""
    member = record["member"]
    role = member.get("role")
    if role not in {"manager", "team_leader", "leader"}:
        return admit
    fixed = {member.get("personalRoomId"), (record.get("team") or {}).get("teamRoomId")}
    owners = {}

    def route(raw, room, rooms, member, agents, transport, deny):
        if room in fixed:
            return admit(raw, room, rooms, member, agents, transport, deny)
        if room_key(room) in data.get("purged_topics", {}):
            return None
        if raw.get("type") != "m.room.message" or raw.get("sender") == member["matrixUserId"]:
            return admit(raw, room, rooms, member, agents, transport, deny)
        if room not in owners:
            events = client.request("GET", "/_matrix/client/v3/rooms/" + quote(room, safe="") + "/state")
            owners[room] = private_owner(events, member["matrixUserId"], role == "manager")
        owner = owners[room]
        if owner is None:
            return admit(raw, room, rooms, member, agents, transport, deny)
        rooms[room] = "personal"
        if not owner or raw.get("sender") != owner or owner in agents:
            return None
        dm = transport.get("dm") or {}
        # A controller-created private Manager room may belong to an L1
        # recipient outside the primary admin's allowlist. Keep explicit denies.
        if role == "manager" and dm.get("policy") == "allowlist":
            transport = {**transport, "dm": {**dm, "allowFrom": [owner]}}
        event = admit(raw, room, rooms, member, agents, transport, deny)
        if event:
            event["_private_owner"] = owner
        return event
    return route


def purge(state, room, message_workspace, project_key, mc):
    control = state.context_control
    with control.condition:
        if room in control.busy or room in control.jobs or not state.context_member:
            return False
        record = state.context_member[0]
        if room in (record["member"].get("personalRoomId"), (record.get("team") or {}).get("teamRoomId")):
            return False
        control.busy.add(room)
        control.finished.pop(room, None)
    try:
        # Controller authenticates this exact room before Matrix deletion.
        # Keep the fence through restarts, including interrupted remote cleanup.
        data = state.data
        data.setdefault("purged_topics", {})[room_key(room)] = True
        state.save()
        workspace = message_workspace(state.workspace, room, {"room_workspace": True})
        if (workspace.parent.is_symlink() or workspace.is_symlink() or state.projects.is_symlink()
                or workspace.parent != state.workspace / ".rooms" or workspace.name != room_key(room)):
            raise ValueError("unsafe topic directory")
        project = state.projects / project_key(workspace)
        if project.parent != state.projects or project.is_symlink() or project == state.projects / project_key(state.workspace):
            raise ValueError("unsafe project directory")
        with state.snapshot_lock:
            for path, remote in ((project, "claude-code/projects/" + project.name),
                                 (workspace, "workspace/.rooms/" + room_key(room))):
                if path.exists():
                    shutil.rmtree(path)
                if state.remote:
                    mc("rm", "--recursive", "--force", state.remote + "/" + remote + "/")
        for key in list(data["sessions"]):
            if json.loads(key)[3] == room:
                data["sessions"].pop(key, None)
        data.get("context", {}).pop(room, None)
        for bucket in ("events", "interaction_pending", "interaction_receipts", "steers"):
            entries = data.get(bucket, {})
            for key, value in list(entries.items()):
                if value.get("room_id", value.get("room")) == room:
                    entries.pop(key, None)
        state.save()
        return True
    finally:
        with control.condition:
            control.busy.remove(room)
            control.condition.notify_all()
