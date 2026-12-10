# Self-Hosted Daily arXiv — Post-Cutover Rollout Runbook

This runbook documents the operator-executed steps to validate, install, enable, and observe the SQLite (`WAL`) + `systemd --user` runtime on the target host.

Manual commands below assume the repository root and the same environment the units receive:

```bash
cd ~/daily-arXiv-self-hosted
set -a
. ./.env.local
set +a
```

## 1. Backup & Shadow Migration Drill

Copy sanitized production state (`var/store.sqlite3`, `data/*.jsonl`, `assets/file-list.txt`) into an isolated staging directory before touching live data:

```bash
STAGE=/tmp/arxiv-shadow-stage
rm -rf "$STAGE"
mkdir -p "$STAGE/var" "$STAGE/data" "$STAGE/assets"
cp -a var/store.sqlite3 "$STAGE/var/" 2>/dev/null || true
cp -a data/*.jsonl "$STAGE/data/" 2>/dev/null || true
cp -a assets/file-list.txt "$STAGE/assets/" 2>/dev/null || true
chmod 700 "$STAGE/var"
[ -f "$STAGE/var/store.sqlite3" ] && chmod 600 "$STAGE/var/store.sqlite3"

# Dry-run migration check
ARXIV_STORE_DIR="$STAGE/var" DATA_DIR="$STAGE/data" ASSETS_DIR="$STAGE/assets" \
  .venv/bin/python scripts/migrate_jsonl_to_db.py --dry-run

# Live shadow migration + full static rebuild verification
ARXIV_STORE_DIR="$STAGE/var" DATA_DIR="$STAGE/data" ASSETS_DIR="$STAGE/assets" \
  .venv/bin/python scripts/migrate_jsonl_to_db.py

ARXIV_STORE_DIR="$STAGE/var" DATA_DIR="$STAGE/data" ASSETS_DIR="$STAGE/assets" \
  .venv/bin/python -m publisher.publisher --rebuild-all
```

## 2. Host Enablement & `systemd --user` Installation

1. Enable user lingering so timers and `arxiv-api.service` stay active after logout:
   ```bash
   sudo loginctl enable-linger "$USER"
   ```
2. Verify directory permissions (`0700` store dir, `0600` SQLite DB), local filesystem, `.env.local` syntax, `REVIEW_BIND`, `CODEX_CLI_PATH`, and `CODEX_HOME`:
   ```bash
   chmod 700 "${ARXIV_STORE_DIR:-./var}"
   [ -f "${ARXIV_STORE_DIR:-./var}/store.sqlite3" ] && chmod 600 "${ARXIV_STORE_DIR:-./var}/store.sqlite3"
   ./scripts/check-env.sh
   ```
3. Verify Codex CLI zero-retry custom provider configuration and authentication under `$CODEX_HOME` (`config.toml` with `request_max_retries = 0`, `stream_max_retries = 0`, and `auth.json` or API key):
   ```bash
   "$CODEX_CLI_PATH" --version
   test -f "$CODEX_HOME/config.toml"
   ```
4. Install `deploy/systemd/*` units (adjust paths if the repository is not at `$HOME/daily-arXiv-self-hosted`):
   ```bash
   mkdir -p ~/.config/systemd/user
   cp -f deploy/systemd/daily-arxiv.slice ~/.config/systemd/user/
   cp -f deploy/systemd/*.service deploy/systemd/*.timer ~/.config/systemd/user/
   systemctl --user daemon-reload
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

Retire legacy cron (`scripts/cron-wrapper.sh`) so no duplicate scheduler competes
with `systemd --user`:

```bash
crontab -l | grep -v 'cron-wrapper.sh' | crontab -
```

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

Enforce hard invariants (`OOM Kill = 0`, `CODEX_MAX_CONCURRENT = 1`, non-growing swap) and observe directional memory telemetry (`daily-arxiv.slice` `MemoryPeak < 1 GB`, `MemAvailable >= 300-400 MB`) across 24h and 7d before deciding whether to add slice memory limits:

```bash
systemctl --user show daily-arxiv.slice -p MemoryCurrent -p MemoryPeak -p CPUUsageNSec
free -m
swapon --show
journalctl --user -u 'arxiv-*' --since '24 hours ago' --no-pager | tail -n 100
```
