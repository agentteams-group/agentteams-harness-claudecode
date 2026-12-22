"""Room-bound Claude Code maintenance using the bundled SDK's native command."""
import asyncio
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import tempfile
import threading
import uuid

from claude_agent_sdk import ClaudeAgentOptions, ClaudeSDKClient, ResultMessage, SystemMessage, project_key_for_directory

from protected_cli import protected_cli
from responses_compat import model_endpoint


def session_scope(record, role, room, coordination=None):
    return json.dumps([record["member"]["matrixUserId"], role, (record.get("team") or {}).get("name"), room, coordination])


def remember_usage(interaction, last, result):
    if not last or interaction.event.get("coordination_session") or interaction.task_identity:
        return
    model, usage = last
    window = ((result.model_usage or {}).get(model) or {}).get("contextWindow")
    counts = [usage.get(name, 0) for name in
              ("input_tokens", "cache_read_input_tokens", "cache_creation_input_tokens", "output_tokens")]
    if ("input_tokens" in usage and all(type(n) is int and n >= 0 for n in counts)
            and type(window) is int and window > 0):
        interaction.data.setdefault("context", {})[interaction.room] = {
            "session": result.session_id, "used_tokens": sum(counts), "window_tokens": window}


async def compact_session(workspace, session, provider):
    # No Task scope, tool registration, or synthetic chat turn.
    with tempfile.TemporaryDirectory(prefix="at-claude-context-") as directory:
        async with model_endpoint(provider) as url:
            options = ClaudeAgentOptions(cwd=str(workspace), resume=session, tools=[], setting_sources=[],
                strict_mcp_config=True, model=provider["models"][0]["id"],
                env={"ANTHROPIC_BASE_URL": url, "ANTHROPIC_AUTH_TOKEN": provider["apiKey"],
                     "ANTHROPIC_API_KEY": "", "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC": "1"})
            with protected_cli(options, Path(directory), workspace):
                async with ClaudeSDKClient(options=options) as client:
                    info = await client.get_server_info()
                    if not any(c.get("name") == "compact" for c in (info or {}).get("commands", [])):
                        raise RuntimeError("Claude compact command unavailable")
                    await client.query("/compact")
                    boundary = False
                    async for message in client.receive_response():
                        if isinstance(message, SystemMessage) and message.subtype == "compact_boundary":
                            boundary = message.data.get("compact_metadata", {}).get("trigger") == "manual"
                        if isinstance(message, ResultMessage):
                            if message.is_error or message.session_id != session or not boundary:
                                raise RuntimeError("Claude did not confirm compaction")
                            usage = await client.get_context_usage()
                            return {"session": session, "used_tokens": usage["totalTokens"], "window_tokens": usage["maxTokens"]}
    raise RuntimeError("Claude compact response missing")


def start_context(state, role_of, message_workspace):
    try:
        from chat_context_http import RoomContextControl, context_handler
    except ImportError:
        print("[claudecode] Core context transport unavailable", flush=True)
        return None

    def read(room):
        from claude_assistant_topics import room_key
        if not state.context_member or room_key(room) in state.data.get("purged_topics", {}):
            return None, {}
        record, _, _ = state.context_member
        scope = session_scope(record, role_of(record), room)
        session = state.data["sessions"].get(scope)
        stats = state.data.get("context", {}).get(room, {})
        if not session or stats.get("session") != session:
            return None, {}
        return session, {key: stats[key] for key in ("used_tokens", "window_tokens")}

    def compact(room, session):
        if str(uuid.UUID(session)) != session:
            raise RuntimeError("Invalid session")
        _, _, provider = state.context_member
        directories = [state.workspace, message_workspace(state.workspace, room, {"room_workspace": True})]
        candidates = [p for p in directories if (state.projects / project_key_for_directory(p) / (session + ".jsonl")).is_file()]
        if len(candidates) != 1 or read(room)[0] != session:
            raise RuntimeError("Room binding unavailable")

        async def run():
            return await asyncio.wait_for(compact_session(candidates[0], session, provider), timeout=300)

        stats = asyncio.run(run())
        state.snapshot()
        state.data["context"][room] = stats
        state.save()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_error(404)

        def log_message(self, *_):
            pass

    state.context_member = None
    state.context_control = RoomContextControl(read, compact)
    def request(room, action):
        if action == "purge":
            from claude_assistant_topics import purge
            from bridge import mc
            return {"purged": purge(state, room, message_workspace, project_key_for_directory, mc)}
        return state.context_control.request(room, action)

    handler = context_handler(Handler, lambda: state.context_member[1]["accessToken"] if state.context_member else "",
                              request, allow_topic_purge=True)
    server = ThreadingHTTPServer(("0.0.0.0", int(os.getenv("AGENTTEAMS_CONSOLE_PORT", "8088"))), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server
