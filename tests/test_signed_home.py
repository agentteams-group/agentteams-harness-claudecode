import os
from pathlib import Path
import subprocess
import unittest


class SignedHomeTest(unittest.TestCase):
    def test_signed_and_unsigned_homes(self):
        source = (Path(__file__).resolve().parents[1] / "entrypoint.sh").read_text()
        setup = source[source.index("worker=${AGENTTEAMS_WORKER_NAME"):source.index("mkdir -p \"${member_dir}")]
        for signed, override, expected in [
            (False, "", "/root/agentteams-fs/agents/alice"),
            (True, "", "/home/agentteams"),
            (True, "/srv/alice", "/srv/alice"),
        ]:
            with self.subTest(signed=signed, override=override):
                env = {
                    "PATH": os.environ["PATH"],
                    "HOME": "/root/agentteams-fs/agents/alice",
                    "AGENTTEAMS_WORKER_NAME": "alice",
                    "AGENTTEAMS_WORKER_HOME": override,
                    "AGENTTEAMS_CLAUDE_PROMPT_ORIGIN_SIGNER": "/run/signer" if signed else "",
                }
                result = subprocess.check_output(
                    ["bash", "-eu", "-c", setup + '\necho "$HOME|$TEAMHARNESS_RUNTIME_CONFIG|${MC_CONFIG_DIR:-}"'],
                    env=env, text=True,
                )
                mc = expected + "/.mc" if signed else ""
                self.assertEqual(result.strip(), f"{expected}|{expected}/runtime/runtime.yaml|{mc}")
