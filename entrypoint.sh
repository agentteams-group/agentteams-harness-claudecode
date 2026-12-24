#!/usr/bin/env bash
if [ -r /etc/profile.d/agent-tools-path.sh ]; then
    . /etc/profile.d/agent-tools-path.sh
fi
set -euo pipefail
source /opt/agentteams/scripts/lib/agentteams-env.sh
# Claude emits SDK spans directly. Its short-lived stdio and preparation processes
# inherit the shared libraries without bootstrapping Python model instrumentation.
export PYTHONPATH="${PYTHONPATH#/opt/agentteams/scripts/lib/telemetry:}"

worker=${AGENTTEAMS_WORKER_NAME:?}
# The signed native turn runs under a separate uid that cannot traverse /root.
if [[ -n "${AGENTTEAMS_CLAUDE_PROMPT_ORIGIN_SIGNER:-}" ]]; then
    export HOME="${AGENTTEAMS_WORKER_HOME:-/home/agentteams}"
    export MC_CONFIG_DIR="${MC_CONFIG_DIR:-${HOME}/.mc}"
fi
export TEAMHARNESS_RUNTIME_CONFIG="${AGENTTEAMS_WORKER_HOME:-${HOME}}/runtime/runtime.yaml"
member_dir=$(dirname "$(dirname "${TEAMHARNESS_RUNTIME_CONFIG}")")
export TEAMHARNESS_WORKSPACE="${member_dir}/workspace"
export TEAMHARNESS_SHARED_DIR="${AGENTTEAMS_SHARED_DIR:-${member_dir}/shared}"
export CLAUDE_CONFIG_DIR="${member_dir}/.claude"
mkdir -p "${member_dir}/runtime" "${CLAUDE_CONFIG_DIR}/projects" "${TEAMHARNESS_WORKSPACE}" "${TEAMHARNESS_SHARED_DIR}"

if ! ensure_mc_credentials || ! agentteams_mc_host_configured; then
    if [[ "${AGENTTEAMS_STORAGE_PROVIDER:-minio}" == oss ]]; then
        echo "Cannot resolve member OSS credentials" >&2
        exit 1
    fi
    mc alias set "${AGENTTEAMS_STORAGE_ALIAS}" "${AGENTTEAMS_FS_ENDPOINT:?}" \
        "${AGENTTEAMS_FS_ACCESS_KEY:?}" "${AGENTTEAMS_FS_SECRET_KEY:?}" >/dev/null
fi

if [ -n "${AGENTTEAMS_STORAGE_PREFIX:-}" ]; then
    python3 /opt/agentteams/scripts/lib/harness_health.py --runtime claudecode --member "${AGENTTEAMS_WORKER_NAME}" --parent "$$" &
fi
exec python3 /opt/agentteams/claude-code/bridge.py
