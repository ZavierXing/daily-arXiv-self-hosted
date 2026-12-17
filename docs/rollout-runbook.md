# Self-Hosted Daily arXiv — Post-Cutover Rollout Runbook

This runbook documents the operator-executed steps to validate, install, enable, and observe the SQLite (`WAL`) + `systemd --user` runtime on the target host.

Manual commands below assume the repository root. Every command that needs the
service environment runs through preflight's command mode, so the validated
`.env.local` values are passed as data rather than sourced from a dirty shell:

```bash
cd ~/daily-arXiv-self-hosted
./scripts/check-env.sh --create-store
```

## 1. Backup & Shadow Migration Drill

Copy the configured sanitized production state into a private staging directory.
The source database is backed up through SQLite's backup API (consistent even
with live WAL writers), and the data/assets paths are resolved from the same
environment the services use:

```bash
set -euo pipefail
STAGE="$(mktemp -d /tmp/arxiv-shadow-stage.XXXXXX)"
BACKUP="$(mktemp -d /tmp/arxiv-shadow-backup.XXXXXX)"
mkdir -p "$STAGE/var" "$STAGE/data" "$STAGE/assets" "$BACKUP/data" "$BACKUP/assets"
chmod 700 "$STAGE/var" "$BACKUP"

SRC_STORE="$(./scripts/check-env.sh .venv/bin/python -c 'from storage.config import get_store_dir; print(get_store_dir())')"
SRC_DATA="$(./scripts/check-env.sh .venv/bin/python -c 'from storage.config import get_data_dir; print(get_data_dir())')"
SRC_ASSETS="$(./scripts/check-env.sh .venv/bin/python -c 'from storage.config import get_assets_dir; print(get_assets_dir())')"

test -f "$SRC_STORE/store.sqlite3" || { echo "missing $SRC_STORE/store.sqlite3" >&2; exit 1; }
test -d "$SRC_DATA" || { echo "missing data dir $SRC_DATA" >&2; exit 1; }
test -f "$SRC_ASSETS/file-list.txt" || { echo "missing $SRC_ASSETS/file-list.txt" >&2; exit 1; }

# Immutable SQLite-consistent backup (never migrated in place).
./scripts/check-env.sh .venv/bin/python - "$SRC_STORE/store.sqlite3" "$BACKUP/store.sqlite3" <<'PY'
import sqlite3, sys
from pathlib import Path
src = Path(sys.argv[1]).as_uri() + "?mode=ro"
dst = sys.argv[2]
s = sqlite3.connect(src, uri=True)
d = sqlite3.connect(dst)
with d:
    s.backup(d)
s.close(); d.close()
PY
chmod 600 "$BACKUP/store.sqlite3"

shopt -s nullglob
jsonls=("$SRC_DATA"/*.jsonl)
if [ "${#jsonls[@]}" -eq 0 ]; then
  echo "no JSONL files found in $SRC_DATA" >&2
  exit 1
fi
cp -a "${jsonls[@]}" "$BACKUP/data/"
cp -a "$SRC_ASSETS/file-list.txt" "$BACKUP/assets/"

# Separate working clone; the immutable backup is never touched again.
cp -a "$BACKUP/store.sqlite3" "$STAGE/var/store.sqlite3"
cp -a "$BACKUP/data/." "$STAGE/data/"
cp -a "$BACKUP/assets/." "$STAGE/assets/"
chmod 600 "$STAGE/var/store.sqlite3"

# Initialize/migrate the working clone before any legacy import.
./scripts/check-env.sh \
  --set ARXIV_STORE_DIR="$STAGE/var" \
  --set DATA_DIR="$STAGE/data" \
  --set ASSETS_DIR="$STAGE/assets" \
  .venv/bin/python -m storage.migrate --store-dir "$STAGE/var"

# Dry-run, live import, and full static rebuild verification.
./scripts/check-env.sh \
  --set ARXIV_STORE_DIR="$STAGE/var" \
  --set DATA_DIR="$STAGE/data" \
  --set ASSETS_DIR="$STAGE/assets" \
  .venv/bin/python scripts/migrate_jsonl_to_db.py --dry-run
./scripts/check-env.sh \
  --set ARXIV_STORE_DIR="$STAGE/var" \
  --set DATA_DIR="$STAGE/data" \
  --set ASSETS_DIR="$STAGE/assets" \
  .venv/bin/python scripts/migrate_jsonl_to_db.py
./scripts/check-env.sh \
  --set ARXIV_STORE_DIR="$STAGE/var" \
  --set DATA_DIR="$STAGE/data" \
  --set ASSETS_DIR="$STAGE/assets" \
  .venv/bin/python -m publisher.publisher --rebuild-all

# Verify normalized legacy marks/reviews, coalesced winners, complete JSONL row
# sets, and the manifest/Chinese files against the immutable backup.
./scripts/check-env.sh \
  --set ARXIV_STORE_DIR="$STAGE/var" \
  --set DATA_DIR="$STAGE/data" \
  --set ASSETS_DIR="$STAGE/assets" \
  .venv/bin/python scripts/verify_shadow_migration.py \
    --source-db "$BACKUP/store.sqlite3" \
    --target-db "$STAGE/var/store.sqlite3" \
    --data-dir "$STAGE/data" \
    --assets-dir "$STAGE/assets" \
    --source-data-dir "$BACKUP/data" \
    --source-assets-dir "$BACKUP/assets"
```

## 2. Host Enablement & `systemd --user` Installation

1. Enable user lingering so timers and `arxiv-api.service` stay active after logout:
   ```bash
   sudo loginctl enable-linger "$USER"
   ```
2. Run the real preflight **as the service user**. It validates the strict env
   grammar, filesystem/permissions, API bind, and the selected LLM harness config
   loader plus its CLI/credentials, creating the configured store if needed.
   Repeat it under the user manager's `PATH` so launcher dependencies match the
   installed units:
   ```bash
   set -euo pipefail
   LLM_VERSION_CHECK='import subprocess; from ai.llm import load_llm_config; print(subprocess.check_output([load_llm_config().cli_path, "--version"], text=True).strip())'
   ./scripts/check-env.sh --create-store .venv/bin/python -c "$LLM_VERSION_CHECK"
   SERVICE_PATH="$(systemctl --user show-environment | sed -n 's/^PATH=//p')"
   test -n "$SERVICE_PATH"
   PATH="$SERVICE_PATH" ./scripts/check-env.sh --create-store .venv/bin/python -c "$LLM_VERSION_CHECK"
   ```
3. Quiesce every legacy writer before touching the live store:

```bash
set -euo pipefail
DEPLOY_ROOT="$(pwd -P)"
if [ ! -x "$DEPLOY_ROOT/scripts/cron-wrapper.sh" ] || [ ! -x "$DEPLOY_ROOT/run-local.sh" ]; then
  echo "ERROR: run this block from the deployment repository root" >&2
  exit 1
fi
CRON_FILTER="$(mktemp)"
cat > "$CRON_FILTER" <<'PY'
import os
import re
import sys

root, home, path = sys.argv[1], sys.argv[2], sys.argv[3]
check = len(sys.argv) > 4 and sys.argv[4] == "--check"
root = os.path.realpath(root)
home = os.path.realpath(home.rstrip("/"))
assignment_re = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*=")


def normalize(text: str) -> str:
    text = re.sub(r"\$\{HOME\}", lambda _: home, text)
    text = re.sub(r"\$HOME(?![A-Za-z0-9_])", lambda _: home, text)
    text = re.sub(
        r"(^|[\s;&|(\"'])~(?=/|\s|$)", lambda match: match.group(1) + home, text
    )
    return text


def tokenize(text: str) -> list[tuple[str, bool]]:
    tokens: list[tuple[str, bool]] = []
    word: list[str] = []
    quote = ""
    i = 0

    def flush() -> None:
        nonlocal word
        if word:
            tokens.append(("".join(word), False))
            word = []

    while i < len(text):
        ch = text[i]
        if quote:
            if ch == quote:
                quote = ""
            elif ch == "\\" and quote == '"' and i + 1 < len(text):
                i += 1
                word.append(text[i])
            else:
                word.append(ch)
            i += 1
            continue
        if ch in ("'", '"'):
            quote = ch
        elif ch == "#" and not word and (
            i == 0 or text[i - 1] in " \t\r\n;&|()"
        ):
            break
        elif ch in " \t\r\n":
            flush()
        elif ch in ";&|()":
            flush()
            if ch in "&|" and i + 1 < len(text) and text[i + 1] == ch:
                tokens.append((ch * 2, True))
                i += 2
                continue
            tokens.append((ch, True))
        elif ch == "\\" and i + 1 < len(text):
            i += 1
            word.append(text[i])
        else:
            word.append(ch)
        i += 1
    if quote:
        raise ValueError("unterminated quote")
    flush()
    return tokens


def command_tokens(line: str) -> list[tuple[str, bool]]:
    stripped = line.strip()
    if not stripped or stripped.startswith("#"):
        return []
    if stripped.startswith("@"):
        parts = stripped.split(None, 1)
        rest = parts[1] if len(parts) > 1 else ""
    else:
        parts = stripped.split(None, 5)
        if len(parts) < 6:
            return []
        rest = parts[5]
    return tokenize(normalize(rest))


def normalize_path(path: str) -> str:
    return os.path.normpath(path)


LEGACY_SCRIPTS = {
    normalize_path(os.path.join(root, "run-local.sh")),
    normalize_path(os.path.join(root, "scripts", "cron-wrapper.sh")),
}


def is_legacy_command(token: str, cwd: str | None) -> bool:
    if not token:
        return False
    if os.path.isabs(token):
        candidate = token
    elif cwd is not None:
        candidate = os.path.join(cwd, token)
    else:
        return False
    return normalize_path(candidate) in LEGACY_SCRIPTS


def matches(
    tokens: list[tuple[str, bool]],
    depth: int = 0,
    inherited_cwd: str | None = None,
) -> bool:
    cwd = inherited_cwd if inherited_cwd is not None else normalize_path(home)
    saved_cwd: list[str | None] = []
    at_command_start = True
    i = 0
    while i < len(tokens):
        token, is_operator = tokens[i]
        if is_operator:
            if token == "(":
                saved_cwd.append(cwd)
            elif token == ")" and saved_cwd:
                cwd = saved_cwd.pop()
            at_command_start = True
            i += 1
            continue
        if not at_command_start:
            i += 1
            continue
        if assignment_re.match(token):
            i += 1
            continue
        if token in ("then", "elif", "else", "do", "fi", "done"):
            at_command_start = True
            i += 1
            continue
        if token in ("if", "while", "until", "!", "time"):
            i += 1
            continue
        if token in ("for", "select"):
            i += 1
            while i < len(tokens) and not tokens[i][1]:
                word = tokens[i][0]
                i += 1
                if word == "do":
                    break
            at_command_start = True
            continue
        base = os.path.basename(token)
        if base == "timeout":
            i += 1
            while (
                i < len(tokens)
                and not tokens[i][1]
                and tokens[i][0].startswith("-")
            ):
                option = tokens[i][0]
                i += 1
                if (
                    option in ("-s", "--signal", "-k", "--kill-after")
                    and i < len(tokens)
                    and not tokens[i][1]
                ):
                    i += 1
            if i < len(tokens) and not tokens[i][1]:
                i += 1
            continue
        if base == "flock":
            i += 1
            while (
                i < len(tokens)
                and not tokens[i][1]
                and tokens[i][0].startswith("-")
            ):
                option = tokens[i][0]
                i += 1
                if (
                    option in ("-w", "--timeout", "-E", "--conflict-exit-code")
                    and i < len(tokens)
                    and not tokens[i][1]
                ):
                    i += 1
            if i < len(tokens) and not tokens[i][1]:
                i += 1
            continue
        if base in ("env", "exec", "command", "nohup"):
            i += 1
            continue
        if base in ("sh", "bash"):
            i += 1
            while (
                i < len(tokens)
                and not tokens[i][1]
                and tokens[i][0].startswith("-")
            ):
                option = tokens[i][0]
                i += 1
                if (
                    not option.startswith("--")
                    and "c" in option.lstrip("-")
                    and i < len(tokens)
                    and depth < 3
                ):
                    if matches(tokenize(tokens[i][0]), depth + 1, cwd):
                        return True
                    i += 1
                    while i < len(tokens) and not tokens[i][1]:
                        i += 1
            continue
        if token == "cd":
            j = i + 1
            while (
                j < len(tokens)
                and not tokens[j][1]
                and tokens[j][0].startswith("-")
                and tokens[j][0] != "-"
            ):
                j += 1
            target = (
                tokens[j][0]
                if j < len(tokens) and not tokens[j][1]
                else ""
            )
            if target in ("", "~"):
                cwd = normalize_path(home)
            elif target == "-":
                cwd = None
            elif os.path.isabs(target):
                cwd = normalize_path(target)
            elif cwd is not None:
                cwd = normalize_path(os.path.join(cwd, target))
            else:
                cwd = None
            i = j + 1
            at_command_start = False
            continue
        if is_legacy_command(token, cwd):
            return True
        at_command_start = False
        i += 1
    return False


def should_remove(line: str) -> bool:
    try:
        return matches(command_tokens(line))
    except ValueError:
        return False


removed = False
with open(path, encoding="utf-8") as fh:
    for line in fh:
        if should_remove(line):
            removed = True
            if check:
                sys.stderr.write(line)
            continue
        if not check:
            sys.stdout.write(line)

if check and removed:
    sys.exit(1)
PY
CRON_TMP="$(mktemp)"
CRON_ERR="$(mktemp)"
if crontab -l > "$CRON_TMP" 2>"$CRON_ERR"; then
  .venv/bin/python "$CRON_FILTER" "$DEPLOY_ROOT" "$HOME" "$CRON_TMP" > "$CRON_TMP.new"
elif grep -qi 'no crontab for' "$CRON_ERR"; then
  : > "$CRON_TMP.new"
else
  echo "ERROR: cannot read the existing crontab; refusing to replace it:" >&2
  cat "$CRON_ERR" >&2
  rm -f "$CRON_TMP" "$CRON_TMP.new" "$CRON_ERR" "$CRON_FILTER"
  exit 1
fi
crontab "$CRON_TMP.new"
CRON_VERIFY="$(mktemp)"
CRON_VERIFY_ERR="$(mktemp)"
if crontab -l > "$CRON_VERIFY" 2>"$CRON_VERIFY_ERR"; then
  if ! .venv/bin/python "$CRON_FILTER" "$DEPLOY_ROOT" "$HOME" "$CRON_VERIFY" --check; then
    echo "ERROR: this deployment's cron entries are still armed" >&2
    exit 1
  fi
elif ! grep -qi 'no crontab for' "$CRON_VERIFY_ERR"; then
  echo "ERROR: cannot verify the installed crontab:" >&2
  cat "$CRON_VERIFY_ERR" >&2
  exit 1
fi
rm -f "$CRON_TMP" "$CRON_TMP.new" "$CRON_ERR" "$CRON_VERIFY" "$CRON_VERIFY_ERR" "$CRON_FILTER"
timer_units=(
  arxiv-producer.timer
  arxiv-consumer.timer
  arxiv-consumer-boot.timer
  arxiv-consumer-scheduler.timer
  arxiv-consumer-resume.timer
  arxiv-publisher.timer
  arxiv-retention.timer
  arxiv-retention-resume.timer
)
service_units=(
  arxiv-api.service
  arxiv-producer.service
  arxiv-consumer.service
  arxiv-consumer-boot.service
  arxiv-consumer-scheduler.service
  arxiv-consumer-resume.service
  arxiv-publisher.service
  arxiv-retention.service
  arxiv-retention-resume.service
)
if ! systemctl --user show --property=Version >/dev/null; then
  echo "ERROR: cannot query the systemd user manager" >&2
  exit 1
fi
stop_unit() {
  local unit="$1"
  local load_state active_state
  load_state="$(systemctl --user show "$unit" -p LoadState --value)"
  if [ "$load_state" = "not-found" ]; then
    return 0
  fi
  systemctl --user stop "$unit"
  active_state="$(systemctl --user show "$unit" -p ActiveState --value)"
  case "$active_state" in
    inactive|failed)
      ;;
    *)
      echo "ERROR: $unit is still $active_state after stop" >&2
      exit 1
      ;;
  esac
}
# Nested retries use arxiv-retention-resume-<id>; stop any loaded variant.
if ! RESUME_UNITS="$(systemctl --user list-units --all --plain --no-legend 'arxiv-retention-resume*')"; then
  echo "ERROR: cannot enumerate retention resume units" >&2
  exit 1
fi
while IFS= read -r unit _rest; do
  if [ -n "$unit" ]; then
    stop_unit "$unit"
  fi
done <<< "$RESUME_UNITS"
for unit in "${timer_units[@]}"; do
  stop_unit "$unit"
done
for unit in "${service_units[@]}"; do
  stop_unit "$unit"
done
# In-flight scheduler/retention services can re-arm transient resume timers
# after the first timer pass, and an armed timer is not a list-jobs entry.
for unit in "${timer_units[@]}"; do
  stop_unit "$unit"
done
if ! ARXIV_TIMERS="$(systemctl --user list-timers --no-legend 'arxiv-*')"; then
  echo "ERROR: cannot enumerate arxiv timers after quiesce" >&2
  exit 1
fi
if printf '%s\n' "$ARXIV_TIMERS" | grep -q 'arxiv-'; then
  echo "ERROR: an arxiv timer is still armed after quiesce" >&2
  exit 1
fi
if ! ARXIV_JOBS="$(systemctl --user list-jobs --no-legend)"; then
  echo "ERROR: cannot enumerate pending systemd jobs after quiesce" >&2
  exit 1
fi
if printf '%s\n' "$ARXIV_JOBS" \
  | grep -Eq 'arxiv-(api|producer|consumer|consumer-boot|consumer-scheduler|consumer-resume|publisher|retention|retention-resume)\.(service|timer)'; then
  echo "ERROR: pending systemd jobs remain for writer units" >&2
  exit 1
fi
```

4. Take the final SQLite-consistent backup of the configured live store and
   public tree; fail visibly if any required input is missing or a writer still
   holds a business lock:
```bash
set -euo pipefail
LIVE_STORE="$(./scripts/check-env.sh .venv/bin/python -c 'from storage.config import get_store_dir; print(get_store_dir())')"
LIVE_DATA="$(./scripts/check-env.sh .venv/bin/python -c 'from storage.config import get_data_dir; print(get_data_dir())')"
LIVE_ASSETS="$(./scripts/check-env.sh .venv/bin/python -c 'from storage.config import get_assets_dir; print(get_assets_dir())')"
for lock in producer publish; do
  if ! flock -n "$LIVE_STORE/$lock.lock" true; then
    echo "ERROR: writer still holds $lock.lock; stop it before cutover" >&2
    exit 1
  fi
done
if pgrep -f '(^|/)run-local\.sh|scripts/cron-wrapper\.sh' >/dev/null; then
  echo "ERROR: legacy cron pipeline still running; wait for it to finish" >&2
  exit 1
fi
if pgrep -f 'deploy/api/server\.py|-m (producer\.producer|consumer\.consumer|publisher\.publisher|retention\.retention)' >/dev/null; then
  echo "ERROR: an API/writer process is still running; stop it before cutover" >&2
  exit 1
fi
LIVE_BACKUP="$(mktemp -d /tmp/arxiv-live-backup.XXXXXX)"
mkdir -p "$LIVE_BACKUP/data" "$LIVE_BACKUP/assets"
test -f "$LIVE_STORE/store.sqlite3"
test -f "$LIVE_ASSETS/file-list.txt"
./scripts/check-env.sh .venv/bin/python - "$LIVE_STORE/store.sqlite3" "$LIVE_BACKUP/store.sqlite3" <<'PY'
import sqlite3, sys
from pathlib import Path
s = sqlite3.connect(Path(sys.argv[1]).as_uri() + "?mode=ro", uri=True)
d = sqlite3.connect(sys.argv[2])
with d:
 s.backup(d)
s.close(); d.close()
PY
shopt -s nullglob
jsonls=("$LIVE_DATA"/*.jsonl)
test "${#jsonls[@]}" -gt 0
cp -a "${jsonls[@]}" "$LIVE_BACKUP/data/"
cp -a "$LIVE_ASSETS/file-list.txt" "$LIVE_BACKUP/assets/"
chmod 600 "$LIVE_BACKUP/store.sqlite3"
```
5. Apply the migration/import/rebuild and the same backup-relative verification
   on the configured live paths **before enabling any new writer**:
   ```bash
   set -euo pipefail
   ./scripts/check-env.sh .venv/bin/python -m storage.migrate
   ./scripts/check-env.sh .venv/bin/python scripts/migrate_jsonl_to_db.py --dry-run
   ./scripts/check-env.sh .venv/bin/python scripts/migrate_jsonl_to_db.py
   ./scripts/check-env.sh .venv/bin/python -m publisher.publisher --rebuild-all
   ./scripts/check-env.sh .venv/bin/python scripts/verify_shadow_migration.py \
     --source-db "$LIVE_BACKUP/store.sqlite3" \
     --target-db "$LIVE_STORE/store.sqlite3" \
     --data-dir "$LIVE_DATA" \
     --assets-dir "$LIVE_ASSETS" \
     --source-data-dir "$LIVE_BACKUP/data" \
     --source-assets-dir "$LIVE_BACKUP/assets"
   ```
   A failed command or verifier stops the rollout; do not enable timers.
6. Install `deploy/systemd/*` units (adjust paths if the repository is not at `$HOME/daily-arXiv-self-hosted`):
   ```bash
   mkdir -p ~/.config/systemd/user
   cp -f deploy/systemd/daily-arxiv.slice ~/.config/systemd/user/
   cp -f deploy/systemd/*.service deploy/systemd/*.timer ~/.config/systemd/user/
   systemctl --user daemon-reload
   ```
7. Recreate the frontend Compose service from the repository root with the same
   env file, exporting the resolved publication directories so the container
   serves the files the publisher actually writes:
   ```bash
   set -euo pipefail
   DATA_DIR="$(./scripts/check-env.sh .venv/bin/python -c 'from storage.config import get_data_dir; print(get_data_dir())')"
   ASSETS_DIR="$(./scripts/check-env.sh .venv/bin/python -c 'from storage.config import get_assets_dir; print(get_assets_dir())')"
   export DATA_DIR ASSETS_DIR
   docker compose --env-file .env.local -f deploy/docker-compose.yml up -d --force-recreate web
   ```
   If the docker bridge host differs, set `API_UPSTREAM` in `.env.local` as well.
8. Enable the API and timers only after the live verifier passed:
   ```bash
   systemctl --user enable --now arxiv-api.service \
     arxiv-producer.timer \
     arxiv-consumer.timer \
     arxiv-consumer-boot.timer \
     arxiv-consumer-scheduler.timer \
     arxiv-publisher.timer
   ```

## 3. Proxy & Security Deny Verification

Ensure the outer reverse proxy (`nginx` / Caddy / Traefik) matches `deploy/web.conf.template` timeouts (`proxy_read_timeout >= 1860s`, `proxy_send_timeout >= 1860s`) and denies sensitive paths. Replace `https://your-host.example` with the deployed endpoint:

```bash
set -euo pipefail
for p in /logs/ /app.log /tests/ /var/ /deploy/ /var/store.sqlite3; do
  code=$(curl -s -o /dev/null -w '%{http_code}' "https://your-host.example${p}")
  echo "$p -> HTTP $code"
  if [ "$code" != "403" ] && [ "$code" != "404" ]; then
    echo "ERROR: $p returned HTTP $code (expected 403 or 404)" >&2
    exit 1
  fi
done
```

## 4. Sequenced Retention Cutover

1. Sample expired candidates with a zero-write dry-run first (`CLEANUP_DRY_RUN`
   defaults to `true`, so scheduled runs will not delete until `.env.local` sets
   `CLEANUP_DRY_RUN=false`):
   ```bash
   ./scripts/check-env.sh ./scripts/retention-wrapper.sh --dry-run
   ```
2. Execute one supervised live retention run, inspect the audit row and rebuilt
   `data/` + `assets/file-list.txt`, and require that exact run to report `ok`
   with the pending flag cleared (a lock-busy `skipped` run is not a pass):
```bash
set -euo pipefail
RUN_JSON="$(./scripts/check-env.sh ./scripts/retention-wrapper.sh --live)"
printf '%s\n' "$RUN_JSON"
RUN_ID="$(printf '%s' "$RUN_JSON" | .venv/bin/python -c 'import json,sys; print(json.load(sys.stdin)["run_id"])')"
./scripts/check-env.sh .venv/bin/python - "$RUN_ID" <<'PY'
import sqlite3
import sys
from storage.config import get_db_path

run_id = sys.argv[1]
c = sqlite3.connect(get_db_path())
print(c.execute('SELECT run_id, cutoff_date, deleted_papers, rebuilt_files, status FROM retention_runs ORDER BY started_at DESC LIMIT 5').fetchall())
row = c.execute('SELECT status FROM retention_runs WHERE run_id = ?', (run_id,)).fetchone()
assert row is not None, f'retention run {run_id} was not recorded'
assert row[0] == 'ok', f'retention run {run_id} status={row[0]} (expected ok)'
pending = c.execute("SELECT value FROM schema_meta WHERE key='publisher_rebuild_pending'").fetchone()
assert pending is None, pending
print(f'retention run {run_id} ok; publisher_rebuild_pending cleared')
PY
```
3. Persist `CLEANUP_DRY_RUN=false` in `.env.local` (otherwise `arxiv-retention.timer`
   stays in dry-run mode) and re-run preflight:
   ```bash
   grep -q '^CLEANUP_DRY_RUN=' .env.local \
     && sed -i 's/^CLEANUP_DRY_RUN=.*/CLEANUP_DRY_RUN=false/' .env.local \
     || echo 'CLEANUP_DRY_RUN=false' >> .env.local
   ./scripts/check-env.sh
   ```
4. Enable the daily retention timer and verify the first scheduled run:
   ```bash
   systemctl --user enable --now arxiv-retention.timer
   systemctl --user list-timers 'arxiv-*'
   # After the first scheduled trigger (03:40 in the host timezone):
   journalctl --user -u arxiv-retention.service -n 50 --no-pager
   ./scripts/check-env.sh .venv/bin/python -c "
   import sqlite3
   from storage.config import get_db_path
   c = sqlite3.connect(get_db_path())
   print(c.execute('SELECT run_id, cutoff_date, deleted_papers, rebuilt_files, status FROM retention_runs ORDER BY started_at DESC LIMIT 5').fetchall())
   "
   ```
   A healthy first run reports `status='ok'` (or `skipped` if a producer/publisher
   lock was busy, in which case a one-shot `600s` resume timer re-runs the same
   store, paths, retention window, and live/dry-run mode).

## 5. Soak Observation (24h & 7d)

Enforce hard invariants (`OOM Kill = 0`, `CODEX_MAX_CONCURRENT = 1`, non-growing swap) and observe directional memory telemetry (`daily-arxiv.slice` `MemoryPeak < 1 GB`, `MemAvailable >= 300-400 MB`) across 24h and 7d before deciding whether to add slice memory limits.

Capture the same baseline/24h/7d sample each time:

```bash
systemctl --user show daily-arxiv.slice -p MemoryCurrent -p MemoryPeak -p CPUUsageNSec
free -m
swapon --show
cg="$(systemctl --user show daily-arxiv.slice -p ControlGroup --value)"
grep -E '^(oom|oom_kill) ' "/sys/fs/cgroup${cg}/memory.events"
journalctl --user -u 'arxiv-*' --since '24 hours ago' --no-pager | tail -n 100
```

Record the baseline immediately after enabling the timers, then repeat at 24 hours
and 7 days. The rollout passes only when `oom_kill` stays `0` at every sample,
swap does not grow, and `CODEX_MAX_CONCURRENT=1` is still set.

## 6. Quality Evidence Digest Rollout, Backup and Rollback

Quality evidence is delivered as immutable digest objects referenced by the
manifest (`assets/file-list.txt`). Plaintext remains (and must remain) the active
format until the dual-format reader is deployed and an explicit coordinated
cutover succeeds. The collector service/timer is disabled by default; enable it
only by setting `QUALITY_COLLECTOR_ENABLED=1` in the validated service
environment, and disable it at any time without affecting core publication:

```bash
./scripts/check-env.sh
# Validate enabling explicitly (the wrapper exits disabled unless this is true):
#   QUALITY_COLLECTOR_ENABLED=1
systemctl --user enable --now arxiv-quality-collector.timer
# Pause/disable collection without changing publication:
systemctl --user disable --now arxiv-quality-collector.timer
```

### 6.1 Pin and verify database, manifest, and referenced objects

Take an immutable backup of the store database, the current manifest bytes, and
every content-addressed object it references. Verify each referenced object's
SHA-256 before any cutover or writer restart:

```bash
set -euo pipefail
STAGE="$(mktemp -d /tmp/arxiv-evidence-stage.XXXXXX)"
BACKUP="$(mktemp -d /tmp/arxiv-evidence-backup.XXXXXX)"
chmod 700 "$STAGE" "$BACKUP"
SRC_STORE="$(./scripts/check-env.sh .venv/bin/python -c 'from storage.config import get_store_dir; print(get_store_dir())')"
SRC_DATA="$(./scripts/check-env.sh .venv/bin/python -c 'from storage.config import get_data_dir; print(get_data_dir())')"
SRC_ASSETS="$(./scripts/check-env.sh .venv/bin/python -c 'from storage.config import get_assets_dir; print(get_assets_dir())')"
./scripts/check-env.sh .venv/bin/python - "$SRC_STORE/store.sqlite3" "$BACKUP/store.sqlite3" <<'PY'
import sqlite3, sys
src = sqlite3.connect("file:" + sys.argv[1] + "?mode=ro", uri=True)
dst = sqlite3.connect(sys.argv[2])
with dst:
    src.backup(dst)
src.close(); dst.close()
PY
chmod 600 "$BACKUP/store.sqlite3"
cp -a "$SRC_ASSETS/file-list.txt" "$BACKUP/file-list.txt"
if [ -d "$SRC_DATA/objects" ]; then
  cp -a "$SRC_DATA/objects" "$BACKUP/objects"
fi
./scripts/check-env.sh .venv/bin/python - "$BACKUP/file-list.txt" "$BACKUP/objects" <<'PY'
import hashlib, json, sys
from pathlib import Path
manifest = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
objects = Path(sys.argv[2])
if "digest" not in json.dumps(manifest) and "objects" not in json.dumps(manifest):
    print("plaintext manifest pinned; no digest objects to verify yet")
else:
    dates = manifest.get("dates", {})
    for date, entry in dates.items():
        digests = []
        for meta in entry.get("summaries", {}).values():
            digests.append(meta["digest"])
        if entry.get("evidence_digest"):
            digests.append(entry["evidence_digest"])
        for digest in digests:
            data = (objects / digest).read_bytes()
            actual = hashlib.sha256(data).hexdigest()
            if actual != digest:
                raise SystemExit(f"digest mismatch for {date}: {digest} != {actual}")
            print(f"verified {date} object {digest}")
PY
```

### 6.2 Deploy the dual-format reader, then cut over once

1. Deploy refreshed static shell/JS/CSS assets that understand both plaintext
   and digest manifests first, without changing the manifest; verify both pages
   render the current plaintext dates and preserved Chinese snapshots.
2. Run the explicit coordinated cutover under the shared publication lock. It
   materializes current dates, untouched dates, and preserved Chinese snapshots
   into content-addressed objects and atomically replaces the manifest as the
   single format switch. A failed command must leave the legacy manifest and
   files readable and must not clear dirty work:
   ```bash
   set -euo pipefail
   ./scripts/check-env.sh .venv/bin/python -m publisher.publisher --cutover-digest
   ./scripts/check-env.sh .venv/bin/python - "$SRC_ASSETS/file-list.txt" <<'PY'
   import json, sys
   from pathlib import Path
   payload = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
   assert payload.get("schema_version") == 1 and isinstance(payload.get("dates"), dict)
   print("digest manifest active; dates:", sorted(payload["dates"]))
   PY
   ```
3. Exercise the bilingual pages against both the deployed reader and the
   manifest. The first papers/statistics load must resolve summary and evidence
   objects from one manifest snapshot; record pilot coverage from the collector
   report (`targets`, `backlog`, `stale_coverage`, `waits`, `provider_pauses`).
   Require zero per-target insertions, bounded retry/backlog state, no exposed
   credentials, and no LLM or paper-body requests in provider traces.

### 6.3 Rollback: restore verified objects before the manifest

Never replace the manifest with one that references missing or unverified
objects. Stop writers, restore verified objects first, then restore the pinned
manifest bytes (or database plus manifest consistently), and verify every
reference again before restarting publication and readers:

```bash
set -euo pipefail
systemctl --user stop arxiv-producer.timer arxiv-consumer.timer arxiv-consumer-boot.timer arxiv-consumer-scheduler.timer arxiv-publisher.timer arxiv-retention.timer arxiv-quality-collector.timer
if [ -d "$BACKUP/objects" ]; then
  mkdir -p "$SRC_DATA/objects"
  cp -a "$BACKUP/objects/." "$SRC_DATA/objects/"
fi
./scripts/check-env.sh .venv/bin/python - "$BACKUP/file-list.txt" "$SRC_DATA/objects" <<'PY'
import hashlib, json, sys
from pathlib import Path
manifest = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
root = Path(sys.argv[2])
for date, entry in manifest.get("dates", {}).items():
    for meta in entry.get("summaries", {}).values():
        data = (root / meta["digest"]).read_bytes()
        assert hashlib.sha256(data).hexdigest() == meta["digest"], date
    if entry.get("evidence_digest"):
        data = (root / entry["evidence_digest"]).read_bytes()
        assert hashlib.sha256(data).hexdigest() == entry["evidence_digest"], date
PY
cp -a "$BACKUP/file-list.txt" "$SRC_ASSETS/file-list.txt"
# Restore database only when rolling back store state as well; then verify preflight:
./scripts/check-env.sh
systemctl --user start arxiv-publisher.timer arxiv-producer.timer arxiv-consumer.timer arxiv-consumer-boot.timer arxiv-consumer-scheduler.timer arxiv-retention.timer
```

Report pilot coverage and rollback verification (manifest digest, verified object
count, stale/backlog/wait/pause counts, and bilingual page checks) before
broadening the rollout.
