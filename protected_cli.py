"""Launch the native Claude CLI without access to the prompt signing identity."""

from contextlib import contextmanager, nullcontext
from itertools import count
import os
from pathlib import Path
import shlex
import stat
from tempfile import TemporaryDirectory
from threading import Lock

import claude_agent_sdk

SIGNER_ENV = "AGENTTEAMS_CLAUDE_PROMPT_ORIGIN_SIGNER"
SOCKET_ENV = "AGENTTEAMS_PROMPT_ORIGIN_SOCKET"
_lock = Lock()
_uids = count(20000)


def transfer_tree(directory, uid):
    for root, dirs, files, fd in os.fwalk(directory, follow_symlinks=False):
        os.fchown(fd, uid, 1000)
        for name in files:
            os.chown(name, uid, 1000, dir_fd=fd, follow_symlinks=False)
        for name in dirs:
            if (Path(root) / name).is_symlink():
                os.chown(name, uid, 1000, dir_fd=fd, follow_symlinks=False)


@contextmanager
def protected_cli(options, plugin, workspace, *, event_id="", agent="", interaction=None):
    signer = os.getenv(SIGNER_ENV)
    if not signer:
        yield
        return
    from agentteams_prompt_origin import prompt_origin_relay

    info = Path(signer).stat()
    config = Path(os.environ["CLAUDE_CONFIG_DIR"]).resolve()
    if (os.geteuid() != 0 or not stat.S_ISSOCK(info.st_mode) or info.st_uid != 0
            or info.st_mode & 0o077 or config.is_relative_to("/root")):
        raise RuntimeError("Protected Claude CLI needs a dedicated config directory and a root-only signer")

    with _lock, TemporaryDirectory(prefix="at-claude-cli-") as directory:
        uid = next(_uids)
        if uid >= 60000:
            raise RuntimeError("Protected Claude CLI exhausted its per-launch principals")
        config.parent.chmod(0o755)
        for path in (config, config.parent / "workspace", plugin):
            transfer_tree(path, uid)
        if not workspace.is_relative_to(config.parent / "workspace"):
            transfer_tree(workspace, uid)
        directory = Path(directory)
        directory.chmod(0o711)
        home = directory / "home"
        home.mkdir(mode=0o700)
        os.chown(home, uid, 1000)
        runtime = directory / "runtime.yaml"
        runtime.write_bytes(Path(os.environ["TEAMHARNESS_RUNTIME_CONFIG"]).read_bytes())
        os.chown(runtime, 0, 1000)
        runtime.chmod(0o640)
        native_env = {"HOME": str(home), "TEAMHARNESS_RUNTIME_CONFIG": str(runtime),
                      SIGNER_ENV: "", SOCKET_ENV: ""}
        token_path = Path(os.getenv("AGENTTEAMS_AUTH_TOKEN_FILE") or "/var/run/secrets/agentteams/token")
        if token_path.is_file():
            token = directory / "token"
            token.write_bytes(token_path.read_bytes())
            os.chown(token, uid, 1000)
            token.chmod(0o400)
            native_env["AGENTTEAMS_AUTH_TOKEN_FILE"] = str(token)
        mc_config = Path(os.getenv("MC_CONFIG_DIR") or Path.home() / ".mc") / "config.json"
        if mc_config.is_file():
            mc_home = home / ".mc"
            mc_home.mkdir(mode=0o700)
            (mc_home / "config.json").write_bytes(mc_config.read_bytes())
            (mc_home / "config.json").chmod(0o600)
            transfer_tree(mc_home, uid)
            native_env["MC_CONFIG_DIR"] = str(mc_home)
        binary = Path(claude_agent_sdk.__file__).parent / "_bundled" / "claude"
        launcher = directory / "claude"
        command = ["setpriv", "--reuid", str(uid), "--regid", "1000", "--clear-groups",
                   "--no-new-privs", str(binary)]
        launcher.write_text("#!/bin/sh\nexec " + shlex.join(command) + ' "$@"\n')
        launcher.chmod(0o700)
        options.cli_path = launcher
        if "teamharness" in options.mcp_servers:
            options.mcp_servers["teamharness"]["env"].update(native_env)
        relay = (prompt_origin_relay(signer, agent, event_id, uid,
                    active=lambda: not interaction or not interaction.prompt_origin_revoked)
                 if event_id else nullcontext())
        with relay as socket:
            options.env.update(native_env)
            if socket:
                options.env[SOCKET_ENV] = socket
            yield
