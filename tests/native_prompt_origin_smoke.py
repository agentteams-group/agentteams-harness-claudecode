"""Exercise the Claude Code Bash tool with an isolated prompt relay."""

import asyncio
from http.server import ThreadingHTTPServer
import json
import os
from pathlib import Path
import shlex
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from threading import Thread

from test_member import ROOT, Wire
from turn import run_turn


def native(cli, target, prompt, etag):
    root = Path(prompt).parent
    bundle = ROOT / "plugins/teamharness"
    os.environ.update(HOME=str(root), CLAUDE_CONFIG_DIR=str(root / ".claude"),
                      AGENTTEAMS_PLUGIN_DIR=str(bundle), AGENTTEAMS_YOLO="1")
    args = [cli, "prompt", "set", "--worker", target, "--file", prompt, "--etag", etag]
    with ThreadingHTTPServer(("127.0.0.1", 0), Wire) as model:
        model.requests = []
        model.tool_name = "Bash"
        model.tool_input = {"command": shlex.join(args) + " && printf PROMPT_RELAY_OK"}
        Thread(target=model.serve_forever, daemon=True).start()
        try:
            provider = {"models": [{"id": "claude-sonnet-4-6"}],
                        "baseUrl": f"http://127.0.0.1:{model.server_port}/route", "apiKey": "fixture-gateway"}
            record = {"member": {"role": "team_leader"}, "desired": {"approvalMode": "allow"}}
            _, answer = asyncio.run(run_turn(record, provider, root, "Run the fixture command", None, {}, bundle))
            assert answer == "first-ok", answer
            results = [block for request in model.requests for message in request["messages"]
                       for block in message.get("content", []) if isinstance(block, dict) and block.get("type") == "tool_result"]
            assert any("PROMPT_RELAY_OK" in json.dumps(block) for block in results), results
        finally:
            model.shutdown()
    print("PASS: native Claude Code shell used the protected prompt relay")


def run(cli, target, source_file, etag):
    with TemporaryDirectory(prefix="claude-prompt-origin-") as directory:
        prompt = Path(directory) / "AGENTS.md"
        shutil.copyfile(source_file, prompt)
        os.chown(directory, 1000, 1000)
        os.chown(prompt, 1000, 1000)
        env = {name: os.environ[name] for name in ("PATH", "PYTHONPATH", "AGENTTEAMS_CORE_DIR",
               "AGENTTEAMS_CONTROLLER_URL", "AGENTTEAMS_AUTH_TOKEN", "AGENTTEAMS_PROMPT_ORIGIN_SOCKET")}
        subprocess.run(
            ["setpriv", "--reuid", "1000", "--regid", "1000", "--clear-groups", "--no-new-privs",
             sys.executable, __file__, "--native", cli, target, str(prompt), etag],
            env=env, check=True,
        )


if __name__ == "__main__":
    if sys.argv[1] == "--native":
        native(*sys.argv[2:])
    else:
        run(*sys.argv[1:])
