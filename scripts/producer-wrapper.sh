#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

export HOME="${HOME:-$(getent passwd "$(id -u)" | cut -d: -f6)}"
export DISABLE_AUTOUPDATER=1

mkdir -p "$ROOT/logs"

if [ -f "$ROOT/.venv/bin/activate" ]; then
    # shellcheck disable=SC1091
    source "$ROOT/.venv/bin/activate"
fi

if [ "$#" -eq 0 ]; then
    set -- --once
fi

exec python -m producer.producer "$@"
