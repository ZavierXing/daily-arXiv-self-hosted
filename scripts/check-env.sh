#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENV_FILE="${ENV_FILE:-$ROOT/.env.local}"

if [ ! -f "$ENV_FILE" ] || [ -L "$ENV_FILE" ]; then
    echo "ERROR: Missing or symlinked env file: $ENV_FILE" >&2
    exit 1
fi

declare -A ENV_MAP=()
lineno=0
while IFS= read -r raw_line || [ -n "$raw_line" ]; do
    lineno=$((lineno + 1))
    line="${raw_line%$'\r'}"
    if [[ "$line" =~ ^[[:space:]]*(#.*)?$ ]]; then
        continue
    fi
    if [[ ! "$line" =~ ^([A-Za-z_][A-Za-z0-9_]*)=([^[:cntrl:]\;\|\&\`\$\(\)\<\>\\]*)$ ]]; then
        echo "ERROR: Invalid or unsafe line in $ENV_FILE:$lineno" >&2
        exit 1
    fi
    key="${BASH_REMATCH[1]}"
    val="${BASH_REMATCH[2]}"
    if [[ "$val" =~ ^\"(.*)\"$ ]]; then
        val="${BASH_REMATCH[1]}"
    elif [[ "$val" =~ ^\'(.*)\'$ ]]; then
        val="${BASH_REMATCH[1]}"
    fi
    ENV_MAP["$key"]="$val"
done < "$ENV_FILE"

resolve_var() {
    local k="$1"
    local default_val="${2:-}"
    if [ "${!k+x}" = "x" ]; then
        printf '%s' "${!k}"
    elif [ "${ENV_MAP[$k]+x}" = "x" ]; then
        printf '%s' "${ENV_MAP[$k]}"
    else
        printf '%s' "$default_val"
    fi
}

STORE_DIR="$(resolve_var ARXIV_STORE_DIR "$ROOT/var")"
if [ -z "$STORE_DIR" ] || [ -L "$STORE_DIR" ] || [ ! -d "$STORE_DIR" ]; then
    echo "ERROR: ARXIV_STORE_DIR must be an existing non-symlink directory: $STORE_DIR" >&2
    exit 1
fi

STORE_PERM="$(stat -c %a "$STORE_DIR")"
if [ "$STORE_PERM" != "700" ]; then
    echo "ERROR: ARXIV_STORE_DIR permissions must be 700, got $STORE_PERM ($STORE_DIR)" >&2
    exit 1
fi

STORE_FSTYPE="$(stat -f -c %T "$STORE_DIR" | tr '[:upper:]' '[:lower:]')"
case "$STORE_FSTYPE" in
    fuse*|sshfs*|nfs*|cifs*|smb*)
        echo "ERROR: ARXIV_STORE_DIR must reside on a local filesystem, got '$STORE_FSTYPE' ($STORE_DIR)" >&2
        exit 1
        ;;
esac

DB_PATH="$(resolve_var ARXIV_DB_PATH "$STORE_DIR/store.sqlite3")"
if [ -e "$DB_PATH" ]; then
    if [ -L "$DB_PATH" ] || [ ! -f "$DB_PATH" ]; then
        echo "ERROR: ARXIV_DB_PATH must be a regular non-symlink file: $DB_PATH" >&2
        exit 1
    fi
    DB_PERM="$(stat -c %a "$DB_PATH")"
    if [ "$DB_PERM" != "600" ]; then
        echo "ERROR: store.sqlite3 permissions must be 600, got $DB_PERM ($DB_PATH)" >&2
        exit 1
    fi
fi

REVIEW_BIND_VAL="$(resolve_var REVIEW_BIND "127.0.0.1")"
REVIEW_BIND_TRIM="${REVIEW_BIND_VAL#[}"
REVIEW_BIND_TRIM="${REVIEW_BIND_TRIM%]}"
case "$REVIEW_BIND_TRIM" in
    ""|"0.0.0.0"|"::"|"::0"|"*")
        echo "ERROR: Invalid or wildcard REVIEW_BIND='$REVIEW_BIND_VAL'" >&2
        exit 1
        ;;
esac

PY_BIN="$ROOT/.venv/bin/python"
if [ ! -x "$PY_BIN" ]; then
    PY_BIN="$(command -v python3 || command -v python || true)"
fi
if [ -n "$PY_BIN" ]; then
    if ! "$PY_BIN" -c 'import ipaddress, sys; ip = ipaddress.ip_address(sys.argv[1]); sys.exit(1 if ip.is_unspecified else 0)' "$REVIEW_BIND_TRIM"; then
        echo "ERROR: REVIEW_BIND must be an explicit non-unspecified IP address: '$REVIEW_BIND_VAL'" >&2
        exit 1
    fi
fi

CLI_PATH="$(resolve_var CODEX_CLI_PATH "")"
if [ -z "$CLI_PATH" ] || [[ "$CLI_PATH" != /* ]] || [ ! -f "$CLI_PATH" ] || [ ! -x "$CLI_PATH" ]; then
    echo "ERROR: CODEX_CLI_PATH must point to an absolute executable file: '$CLI_PATH'" >&2
    exit 1
fi

CODEX_HOME_VAL="$(resolve_var CODEX_HOME "")"
if [ -z "$CODEX_HOME_VAL" ] || [[ "$CODEX_HOME_VAL" != /* ]] || [ ! -d "$CODEX_HOME_VAL" ]; then
    echo "ERROR: CODEX_HOME must point to an existing absolute directory: '$CODEX_HOME_VAL'" >&2
    exit 1
fi

echo "Preflight OK: store=$STORE_DIR ($STORE_FSTYPE, 700), bind=$REVIEW_BIND_VAL"
