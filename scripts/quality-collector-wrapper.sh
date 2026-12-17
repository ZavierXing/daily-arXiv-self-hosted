#!/usr/bin/env bash
set -euo pipefail

# Independent quality-evidence collector wrapper. Disabled by default; set
# QUALITY_COLLECTOR_ENABLED=1 in the validated service environment to enable.
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

export HOME="${HOME:-$(getent passwd "$(id -u)" | cut -d: -f6)}"
export DISABLE_AUTOUPDATER=1

enabled="${QUALITY_COLLECTOR_ENABLED:-0}"
case "${enabled,,}" in
    1|true|yes|on) ;;
    0|false|no|off|"")
        printf '%s\n' '{"enabled": false, "ok": true, "skipped": "disabled"}'
        exit 0
        ;;
    *)
        printf '%s\n' '{"enabled": false, "error": "invalid QUALITY_COLLECTOR_ENABLED", "ok": false}' >&2
        exit 2
        ;;
esac

mkdir -p "$ROOT/logs"

if [ -f "$ROOT/.venv/bin/activate" ]; then
    # shellcheck disable=SC1091
    source "$ROOT/.venv/bin/activate"
fi

exec python -m quality.collector --once "$@"
