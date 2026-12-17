#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENV_FILE="${ENV_FILE:-$ROOT/.env.local}"

CREATE_STORE=0
PREFLIGHT_MODE="shared"
declare -a OVERRIDES=()
declare -a COMMAND=()
while [ "$#" -gt 0 ]; do
    case "$1" in
        --create-store)
            CREATE_STORE=1
            shift
            ;;
        --llm)
            if [ "$PREFLIGHT_MODE" != "shared" ]; then
                echo "ERROR: preflight mode may only be selected once" >&2
                exit 1
            fi
            PREFLIGHT_MODE="llm"
            shift
            ;;
        --collector)
            if [ "$PREFLIGHT_MODE" != "shared" ]; then
                echo "ERROR: preflight mode may only be selected once" >&2
                exit 1
            fi
            PREFLIGHT_MODE="collector"
            shift
            ;;
        --common)
            shift
            ;;
        --set)
            if [ "$#" -lt 2 ]; then
                echo "ERROR: --set requires KEY=VALUE" >&2
                exit 1
            fi
            OVERRIDES+=("$2")
            shift 2
            ;;
        --)
            shift
            COMMAND=("$@")
            break
            ;;
        *)
            COMMAND=("$@")
            break
            ;;
    esac
done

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
    if [[ ! "$line" =~ ^([A-Za-z_][A-Za-z0-9_]*)=(.*)$ ]]; then
        echo "ERROR: Invalid assignment in $ENV_FILE:$lineno" >&2
        exit 1
    fi
    key="${BASH_REMATCH[1]}"
    val="${BASH_REMATCH[2]}"
    case "$key" in
        PATH|HOME|PYTHONPATH|LD_PRELOAD|ENV_FILE)
            echo "ERROR: $key is managed by preflight and may not be set in $ENV_FILE:$lineno" >&2
            exit 1
            ;;
    esac
    if [[ "$val" =~ [[:cntrl:]] ]] || [[ "$val" =~ [\;\|\&\`\$\(\)\<\>\\] ]]; then
        echo "ERROR: Unsafe value in $ENV_FILE:$lineno" >&2
        exit 1
    fi
    quote_char=""
    if [[ "$val" == \"* || "$val" == \'* ]]; then
        quote_char="${val:0:1}"
        if (( ${#val} < 2 )) || [[ "${val: -1}" != "$quote_char" ]]; then
            echo "ERROR: Unterminated quoted value in $ENV_FILE:$lineno" >&2
            exit 1
        fi
        val="${val:1:${#val}-2}"
        if [[ "$val" == *"$quote_char"* ]]; then
            echo "ERROR: Nested quote in $ENV_FILE:$lineno" >&2
            exit 1
        fi
    elif [[ "$val" == *\"* || "$val" == *\'* ]]; then
        echo "ERROR: Unbalanced quote in $ENV_FILE:$lineno" >&2
        exit 1
    elif [[ "$val" == *" "* ]]; then
        echo "ERROR: Unquoted whitespace in $ENV_FILE:$lineno" >&2
        exit 1
    fi
    ENV_MAP["$key"]="$val"
done < "$ENV_FILE"

for override in "${OVERRIDES[@]}"; do
    if [[ ! "$override" =~ ^([A-Za-z_][A-Za-z0-9_]*)=(.*)$ ]]; then
        echo "ERROR: Invalid --set override: $override" >&2
        exit 1
    fi
    case "${BASH_REMATCH[1]}" in
        PATH|HOME|PYTHONPATH|LD_PRELOAD|ENV_FILE)
            echo "ERROR: ${BASH_REMATCH[1]} is managed by preflight and may not be overridden" >&2
            exit 1
            ;;
    esac
    ENV_MAP["${BASH_REMATCH[1]}"]="${BASH_REMATCH[2]}"
done

resolve_var() {
    local k="$1"
    local default_val="${2:-}"
    if [ "${ENV_MAP[$k]+x}" = "x" ]; then
        printf '%s' "${ENV_MAP[$k]}"
    elif [ "${!k+x}" = "x" ]; then
        printf '%s' "${!k}"
    else
        printf '%s' "$default_val"
    fi
}

STORE_DIR="$(resolve_var ARXIV_STORE_DIR "$ROOT/var")"
case "$STORE_DIR" in
    [[:space:]]*|*[[:space:]])
        echo "ERROR: ARXIV_STORE_DIR must not have leading or trailing whitespace: '$STORE_DIR'" >&2
        exit 1
        ;;
esac
if [ "$CREATE_STORE" = "1" ]; then
    mkdir -p -m 700 "$STORE_DIR"
fi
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

DB_PATH="$STORE_DIR/store.sqlite3"
if [ -e "$DB_PATH" ] || [ -L "$DB_PATH" ]; then
    if [ -L "$DB_PATH" ] || [ ! -f "$DB_PATH" ]; then
        echo "ERROR: store.sqlite3 must be a regular non-symlink file: $DB_PATH" >&2
        exit 1
    fi
    DB_PERM="$(stat -c %a "$DB_PATH")"
    if [ "$DB_PERM" != "600" ]; then
        echo "ERROR: store.sqlite3 permissions must be 600, got $DB_PERM ($DB_PATH)" >&2
        exit 1
    fi
fi

REVIEW_BIND_VAL="$(resolve_var REVIEW_BIND "127.0.0.1")"
REVIEW_PORT_VAL="$(resolve_var REVIEW_PORT "8801")"
case "$REVIEW_PORT_VAL" in
    ''|*[!0-9]*)
        echo "ERROR: REVIEW_PORT must be an integer between 1 and 65535, got '$REVIEW_PORT_VAL'" >&2
        exit 1
        ;;
esac
if [ "${#REVIEW_PORT_VAL}" -gt 5 ] || [ "$((10#$REVIEW_PORT_VAL))" -lt 1 ] || [ "$((10#$REVIEW_PORT_VAL))" -gt 65535 ]; then
    echo "ERROR: REVIEW_PORT must be an integer between 1 and 65535, got '$REVIEW_PORT_VAL'" >&2
    exit 1
fi

PY_BIN="$ROOT/.venv/bin/python"
if [ ! -x "$PY_BIN" ]; then
    PY_BIN="$(command -v python3 || command -v python || true)"
fi
if [ -z "$PY_BIN" ]; then
    echo "ERROR: Python interpreter not found for preflight checks" >&2
    exit 1
fi
if ! (cd "$ROOT" && "$PY_BIN" -c 'from storage.net import validate_review_bind; import sys; validate_review_bind(sys.argv[1])' "$REVIEW_BIND_VAL") 2>/dev/null; then
    echo "ERROR: REVIEW_BIND failed API bind validation: '$REVIEW_BIND_VAL'" >&2
    exit 1
fi

# Pass validated file values to child commands without mutating preflight's
# invocation state (file wins over a dirty parent environment, like the
# service EnvironmentFile).
declare -a CHILD_ENV=()
for key in "${!ENV_MAP[@]}"; do
    case "$key" in
        PATH|HOME|PYTHONPATH|LD_PRELOAD|ENV_FILE) ;;
        *) CHILD_ENV+=("$key=${ENV_MAP[$key]}") ;;
    esac
done

if [ "$PREFLIGHT_MODE" = "collector" ]; then
    # Collector-only validation stays local and never runs LLM CLI/auth checks.
    if ! (cd "$ROOT" && env "${CHILD_ENV[@]}" "$PY_BIN" -c '
from quality.collector import CollectorConfig
CollectorConfig.from_env()
') 2>/dev/null; then
        echo "ERROR: quality collector configuration validation failed" >&2
        exit 1
    fi
elif [ "$PREFLIGHT_MODE" = "llm" ]; then
    HARNESS_VAL="$(resolve_var LLM_HARNESS "$(resolve_var LLM_PROVIDER codex)")"
    HARNESS_VAL="${HARNESS_VAL,,}"
    case "$HARNESS_VAL" in
        codex|opencode) ;;
        *)
            echo "ERROR: LLM_HARNESS/LLM_PROVIDER must be 'codex' or 'opencode', got '$HARNESS_VAL'" >&2
            exit 1
            ;;
    esac

    if [ "$HARNESS_VAL" = "codex" ]; then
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
    else
        CLI_PATH="$(resolve_var OPENCODE_CLI_PATH "$(command -v opencode || true)")"
        if [ -z "$CLI_PATH" ] || [[ "$CLI_PATH" != /* ]] || [ ! -f "$CLI_PATH" ] || [ ! -x "$CLI_PATH" ]; then
            echo "ERROR: OPENCODE_CLI_PATH must point to an absolute executable file: '$CLI_PATH'" >&2
            exit 1
        fi
    fi

    if command -v timeout >/dev/null 2>&1; then
        CLI_PROBE=(timeout 30 "$CLI_PATH" --version)
    else
        CLI_PROBE=("$CLI_PATH" --version)
    fi
    if ! CLI_PROBE_OUT="$(env "${CHILD_ENV[@]}" "${CLI_PROBE[@]}" 2>&1)"; then
        echo "ERROR: configured LLM CLI failed to run --version in the configured service environment: $CLI_PATH" >&2
        printf '%s\n' "$CLI_PROBE_OUT" >&2
        exit 1
    fi
    if ! (cd "$ROOT" && env "${CHILD_ENV[@]}" "$PY_BIN" -c '
import os
from pathlib import Path
from ai.llm import load_llm_config

cfg = load_llm_config()
if cfg.provider == "codex" and cfg.requires_openai_auth:
    auth = Path(cfg.codex_home) / "auth.json"
    if not auth.is_file() and not os.environ.get("OPENAI_API_KEY", "").strip():
        raise SystemExit(
            f"Missing Codex credentials: {auth} or OPENAI_API_KEY is required"
        )
'); then
        echo "ERROR: LLM harness config/auth validation failed (run 'codex login' or 'opencode auth login' as the service user)" >&2
        exit 1
    fi
fi

if [ "${#COMMAND[@]}" -eq 0 ]; then
    echo "Preflight OK: store=$STORE_DIR ($STORE_FSTYPE, 700), bind=$REVIEW_BIND_VAL"
    exit 0
fi
exec env "${CHILD_ENV[@]}" "${COMMAND[@]}"
