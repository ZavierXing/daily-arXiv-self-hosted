# Self-Hosted Daily arXiv — Post-Cutover Rollout Runbook

This runbook documents the operator-executed steps to validate, install, enable, and observe the SQLite (`WAL`) + `systemd --user` runtime on the target host.

Manual commands below assume the repository root. Validate `.env.local` before
loading it; the preflight uses the same strict `KEY=value` grammar and API bind
validation as the running services:

```bash
cd ~/daily-arXiv-self-hosted
./scripts/check-env.sh
set -a
. ./.env.local
set +a
```

## 1. Backup & Shadow Migration Drill

Copy the configured sanitized production state into a private staging directory.
The source database is backed up through SQLite's backup API (consistent even
with live WAL writers), and the data/assets paths are resolved from the same
environment the services use:

```bash
STAGE="$(mktemp -d /tmp/arxiv-shadow-stage.XXXXXX)"
mkdir -p "$STAGE/var" "$STAGE/data" "$STAGE/assets"
chmod 700 "$STAGE/var"

SRC_STORE="${ARXIV_STORE_DIR:-$PWD/var}"
SRC_DATA="${DATA_DIR:-$PWD/data}"
SRC_ASSETS="${ASSETS_DIR:-$PWD/assets}"

test -f "$SRC_STORE/store.sqlite3" || { echo "missing $SRC_STORE/store.sqlite3" >&2; exit 1; }
test -d "$SRC_DATA" || { echo "missing data dir $SRC_DATA" >&2; exit 1; }
test -f "$SRC_ASSETS/file-list.txt" || { echo "missing $SRC_ASSETS/file-list.txt" >&2; exit 1; }

.venv/bin/python - "$SRC_STORE/store.sqlite3" "$STAGE/var/store.sqlite3" <<'PY'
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
chmod 600 "$STAGE/var/store.sqlite3"

shopt -s nullglob
jsonls=("$SRC_DATA"/*.jsonl)
if [ "${#jsonls[@]}" -eq 0 ]; then
  echo "no JSONL files found in $SRC_DATA" >&2
  exit 1
fi
cp -a "${jsonls[@]}" "$STAGE/data/"
cp -a "$SRC_ASSETS/file-list.txt" "$STAGE/assets/"

# Initialize/migrate the shadow schema before any legacy import.
.venv/bin/python -m storage.migrate --store-dir "$STAGE/var"

# Dry-run, live import, and full static rebuild verification.
ARXIV_STORE_DIR="$STAGE/var" DATA_DIR="$STAGE/data" ASSETS_DIR="$STAGE/assets" \
  .venv/bin/python scripts/migrate_jsonl_to_db.py --dry-run
ARXIV_STORE_DIR="$STAGE/var" DATA_DIR="$STAGE/data" ASSETS_DIR="$STAGE/assets" \
  .venv/bin/python scripts/migrate_jsonl_to_db.py
ARXIV_STORE_DIR="$STAGE/var" DATA_DIR="$STAGE/data" ASSETS_DIR="$STAGE/assets" \
  .venv/bin/python -m publisher.publisher --rebuild-all

# Verify legacy marks/reviews survived and generated JSONL/manifest exist.
.venv/bin/python - "$SRC_STORE/store.sqlite3" "$STAGE/var/store.sqlite3" "$STAGE/data" "$STAGE/assets" <<'PY'
import json, sqlite3, sys
from pathlib import Path
src = sqlite3.connect(Path(sys.argv[1]).as_uri() + "?mode=ro", uri=True)
dst = sqlite3.connect(sys.argv[2])
src_marks = {(r[0], r[1]) for r in src.execute("SELECT user, id FROM marks")}
dst_marks = {(r[0], r[1]) for r in dst.execute("SELECT user, id FROM marks")}
assert src_marks <= dst_marks, (src_marks - dst_marks)
src_reviews = {(r[0], r[1], r[2], r[3]) for r in src.execute("SELECT user, id, mode, lang FROM reviews")}
dst_reviews = {(r[0], r[1], r[2], r[3]) for r in dst.execute("SELECT user, id, mode, lang FROM reviews")}
assert src_reviews <= dst_reviews, (src_reviews - dst_reviews)
manifest = [line for line in (Path(sys.argv[4]) / "file-list.txt").read_text(encoding="utf-8").splitlines() if line]
assert manifest, "empty manifest"
for name in manifest:
    if name.endswith("_AI_enhanced_English.jsonl"):
        path = Path(sys.argv[3]) / name
        assert path.is_file(), path
        for line in path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                json.loads(line)
print(f"shadow verified: marks={len(dst_marks)} reviews={len(dst_reviews)} manifest={len(manifest)}")
src.close(); dst.close()
PY
```

## 2. Host Enablement & `systemd --user` Installation

1. Enable user lingering so timers and `arxiv-api.service` stay active after logout:
   ```bash
   sudo loginctl enable-linger "$USER"
   ```
2. Set permissions and run the real preflight **as the service user**. It validates
   the strict env grammar, filesystem/permissions, API bind, and the actual Codex
   config loader plus `auth.json` / `OPENAI_API_KEY`:
   ```bash
   chmod 700 "${ARXIV_STORE_DIR:-./var}"
   [ -f "${ARXIV_STORE_DIR:-./var}/store.sqlite3" ] && chmod 600 "${ARXIV_STORE_DIR:-./var}/store.sqlite3"
   ./scripts/check-env.sh
   "$CODEX_CLI_PATH" --version
   ```
3. Install `deploy/systemd/*` units (adjust paths if the repository is not at `$HOME/daily-arXiv-self-hosted`):
   ```bash
   mkdir -p ~/.config/systemd/user
   cp -f deploy/systemd/daily-arxiv.slice ~/.config/systemd/user/
   cp -f deploy/systemd/*.service deploy/systemd/*.timer ~/.config/systemd/user/
   systemctl --user daemon-reload
   ```
4. Retire legacy cron **before** starting the new writers, so only one scheduler owns ingestion:
   ```bash
   crontab -l | grep -v 'cron-wrapper.sh' | crontab -
   ```
5. Recreate the frontend Compose service from the repository root with the same
   env file, so `API_UPSTREAM` defaults to the configured `REVIEW_PORT`:
   ```bash
   docker compose --env-file .env.local -f deploy/docker-compose.yml up -d
   ```
   If the docker bridge host differs, set `API_UPSTREAM` in `.env.local` as well.
6. Enable the API and timers:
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
for p in /logs/ /app.log /tests/ /var/ /deploy/ /var/store.sqlite3; do
  code=$(curl -s -o /dev/null -w '%{http_code}' "https://your-host.example${p}")
  echo "$p -> HTTP $code"
  test "$code" = "403" -o "$code" = "404"
done
```

## 4. Sequenced Retention Cutover

1. Sample expired candidates with a zero-write dry-run first (`CLEANUP_DRY_RUN`
   defaults to `true`, so scheduled runs will not delete until `.env.local` sets
   `CLEANUP_DRY_RUN=false`):
   ```bash
   ./scripts/retention-wrapper.sh --dry-run
   ```
2. Execute one supervised live retention run and inspect the audit row and rebuilt
   `data/` + `assets/file-list.txt`:
   ```bash
   ./scripts/retention-wrapper.sh --live
   .venv/bin/python -c "
   import sqlite3, os
   db = os.path.join(os.environ.get('ARXIV_STORE_DIR', 'var'), 'store.sqlite3')
   c = sqlite3.connect(db)
   print(c.execute('SELECT run_id, cutoff_date, deleted_papers, rebuilt_files, status FROM retention_runs ORDER BY started_at DESC LIMIT 5').fetchall())
   "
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
   .venv/bin/python -c "
   import sqlite3, os
   db = os.path.join(os.environ.get('ARXIV_STORE_DIR', 'var'), 'store.sqlite3')
   c = sqlite3.connect(db)
   print(c.execute('SELECT run_id, cutoff_date, deleted_papers, rebuilt_files, status FROM retention_runs ORDER BY started_at DESC LIMIT 5').fetchall())
   "
   ```
   A healthy first run reports `status='ok'` (or `skipped` if a producer/publisher
   lock was busy, in which case a one-shot `600s` resume timer is scheduled).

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
