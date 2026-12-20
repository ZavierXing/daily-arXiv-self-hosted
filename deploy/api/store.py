"""
持久化层 —— 一个 sqlite 文件装下「已标记」和「审稿结果」。

为什么是 sqlite 而不是继续用 JSON:
  * JSON 每次写都要全量读改写,攒到几千条会开始拖;sqlite 是单行更新。
  * 两张表在同一个库里,「已标记的论文 + 它的审稿结论」一条 SQL 就能取,
    这正是这次要打通的东西。
  * 事务保证并发写不会互相覆盖(审稿是多线程的)。

放在哪:
  默认 <仓库>/var/store.sqlite3,可用 ARXIV_STORE_DIR 覆盖。
  **不用 $HOME 默认值** —— 那会在家目录留下没人认领的孤儿文件。
  该目录已 gitignore:审稿意见和标记是各人自己的数据,不进版本库。

⚠️ 绝不要把 ARXIV_STORE_DIR 指到 /srv/scratch 之类的 sshfs 挂载点:
   sqlite 在 FUSE 上锁语义不可靠,会静默损坏数据。必须是本地盘。

多用户:
  所有表以 (user, ...) 为主键。user 取自 nginx 转发的 X-Auth-User
  (basic auth 的 $remote_user),没有就落到 'default'。
  现在只有一个账号,但表结构已经分好,加人不用改 schema。
"""
import hashlib
import json
import logging
import math
import os
import re
import sqlite3
import sys
import time
import uuid
from contextlib import contextmanager
from typing import Any, Iterator

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.abspath(os.path.join(HERE, "..", ".."))
if REPO not in sys.path:
    sys.path.insert(0, REPO)

from consumer.queue import ACCOUNT_RECOVERY_OUTCOMES  # noqa: E402
from storage.db import conn as db_conn, write_tx  # noqa: E402
from storage.locks import (  # noqa: E402
    BoundedIOHandle,
    BoundedIOTimeoutError,
    LockAcquisitionError,
    dispatch_confined_unlink_async,
    file_lock,
    list_confined_files,
    read_confined_file_bytes,
    unlink_confined_file,
    write_confined_file,
)
from storage.migrate import initialize_database as _init_db  # noqa: E402
from storage.schema import LEGACY_REC, normalize_arxiv_id  # noqa: E402

logger = logging.getLogger(__name__)

_INITIAL_STORE_ENV = os.environ.get("ARXIV_STORE_DIR", "")
STORE_DIR = _INITIAL_STORE_ENV or os.path.join(REPO, "var")
_DEFAULT_DB_PATH = os.path.join(STORE_DIR, "store.sqlite3")
DB_PATH = _DEFAULT_DB_PATH

MODE_RANK = {"quick": 1, "normal": 2, "deep": 3}
_CURATED_MARK_FIELDS = (
    "recordKind",
    "curated",
    "quality_rank",
    "quality_score",
    "quality_coverage",
    "quality_rule_version",
    "quality_tags",
)
MARK_FIELDS = (
    "title",
    "url",
    "date",
    "categories",
    "relevance_score",
    "topic",
    *_CURATED_MARK_FIELDS,
)
REVIEW_CLEANUP_SUBDIR = "review_cleanup_pending"
_SAFE_CLEANUP_SEG_RE = re.compile(r"[^A-Za-z0-9._-]+")
_VALID_CLEANUP_OUTCOMES = frozenset({"success", "review_failed", "review_parse_error"})
_VALID_CLEANUP_LANGS = frozenset({"zh-CN", "en"})
_SQLITE_INT64_MIN = -(2**63)
_SQLITE_INT64_MAX = 2**63 - 1


def _resolve_store_dir() -> str:
    env_dir = os.environ.get("ARXIV_STORE_DIR", "").strip()
    if env_dir:
        return env_dir
    if DB_PATH != _DEFAULT_DB_PATH:
        return os.path.dirname(os.path.abspath(DB_PATH))
    return STORE_DIR


def _resolve_db_path() -> str:
    if DB_PATH != _DEFAULT_DB_PATH:
        return DB_PATH
    env_dir = os.environ.get("ARXIV_STORE_DIR", "").strip()
    if env_dir and env_dir != _INITIAL_STORE_ENV:
        return os.path.join(env_dir, "store.sqlite3")
    return DB_PATH


def initialize_database():
    """Initialize or migrate the SQLite database once at process startup."""
    return _init_db(db_path=_resolve_db_path(), store_dir=_resolve_store_dir())


def migrate(c=None):
    """Compatibility wrapper that runs full transactional migration under lock."""
    return initialize_database()


def conn(busy_timeout_ms: int = 15000, *, deadline_mono: float | None = None):
    """Open a configured SQLite connection without running DDL or migrations."""
    return db_conn(
        db_path=_resolve_db_path(),
        store_dir=_resolve_store_dir(),
        busy_timeout_ms=busy_timeout_ms,
        deadline_mono=deadline_mono,
    )


@contextmanager
def _open_conn(busy_timeout_ms: int = 15000, *, deadline_mono: float | None = None) -> Iterator:
    c = conn(busy_timeout_ms=busy_timeout_ms, deadline_mono=deadline_mono)
    try:
        yield c
    finally:
        c.close()


def _bounded_lock_timeout(deadline_mono: float | None, cap_s: float) -> float:
    if deadline_mono is None:
        return float(cap_s)
    rem = deadline_mono - time.monotonic()
    if rem <= 0:
        raise LockAcquisitionError("Stage lock budget exhausted before acquiring publish.lock")
    return min(float(cap_s), rem)


@contextmanager
def _publish_locked_conn(
    *,
    lock_timeout: float,
    busy_timeout_ms: int,
    deadline_mono: float | None = None,
) -> Iterator[tuple[sqlite3.Connection, str]]:
    """Acquire publish.lock and open SQLite connection strictly within one monotonic deadline."""
    sdir = _resolve_store_dir()
    eff_lock = _bounded_lock_timeout(deadline_mono, lock_timeout)
    with file_lock("publish", store_dir=sdir, timeout=eff_lock):
        if deadline_mono is not None and (deadline_mono - time.monotonic()) <= 0:
            raise LockAcquisitionError("Stage budget exhausted while waiting for publish.lock")
        with _open_conn(busy_timeout_ms=busy_timeout_ms, deadline_mono=deadline_mono) as c:
            yield c, sdir


def now_ms() -> int:
    return int(time.time() * 1000)


def _normalize_sections_and_recommend(result: dict) -> tuple[dict, str | None]:
    raw_sec = result.get("sections") or {}
    sec = dict(raw_sec) if isinstance(raw_sec, dict) else {}
    raw_rec = sec.get("recommend")
    if raw_rec is not None:
        norm_rec = LEGACY_REC.get(raw_rec, raw_rec)
        sec["recommend"] = norm_rec
    else:
        norm_rec = None
    return sec, norm_rec


# --------------------------------------------------------------------------- #
# Marks
# --------------------------------------------------------------------------- #


def _sanitize_curated_mark_meta(meta: Any) -> dict[str, Any] | None:
    if not isinstance(meta, dict):
        return None
    if meta.get("curated") is not True:
        return None
    record_kind = meta.get("recordKind")
    if record_kind is not None and record_kind != "curated":
        return None
    rank = meta.get("quality_rank")
    if isinstance(rank, bool) or not isinstance(rank, int) or rank < 1:
        return None
    score = meta.get("quality_score")
    coverage = meta.get("quality_coverage")
    if (
        isinstance(score, bool)
        or not isinstance(score, (int, float))
        or not math.isfinite(float(score))
        or not 0 <= float(score) <= 100
    ):
        return None
    if (
        isinstance(coverage, bool)
        or not isinstance(coverage, (int, float))
        or not math.isfinite(float(coverage))
        or not 0 <= float(coverage) <= 1
    ):
        return None
    out: dict[str, Any] = {
        "curated": True,
        "recordKind": "curated",
        "quality_rank": int(rank),
        "quality_score": score,
        "quality_coverage": coverage,
    }
    if "quality_rule_version" in meta:
        rule_version = meta.get("quality_rule_version")
        if not isinstance(rule_version, str) or not rule_version.strip():
            return None
        out["quality_rule_version"] = rule_version
    if "quality_tags" in meta:
        tags = meta.get("quality_tags")
        if not isinstance(tags, list) or any(
            not isinstance(tag, str) or not tag for tag in tags
        ):
            return None
        out["quality_tags"] = list(tags)
    return out


def _encode_curated_mark_meta(meta: Any) -> str | None:
    sanitized = _sanitize_curated_mark_meta(meta)
    if sanitized is None:
        return None
    return json.dumps(
        sanitized, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    )


def _decode_curated_mark_meta(raw: Any) -> dict[str, Any]:
    if not isinstance(raw, str) or not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except Exception:
        return {}
    sanitized = _sanitize_curated_mark_meta(parsed)
    return sanitized or {}


def _write_mark_metadata(
    c: sqlite3.Connection,
    user: str,
    base_id: str,
    meta_json: str | None,
    *,
    preserve_existing: bool = False,
) -> None:
    if meta_json is None:
        if preserve_existing:
            return
        c.execute(
            "DELETE FROM mark_metadata WHERE user=? AND id=?", (user, base_id)
        )
        return
    if preserve_existing:
        c.execute(
            """INSERT INTO mark_metadata (user, id, meta_json)
               VALUES (?,?,?)
               ON CONFLICT(user, id) DO NOTHING""",
            (user, base_id, meta_json),
        )
        return
    c.execute(
        """INSERT INTO mark_metadata (user, id, meta_json)
           VALUES (?,?,?)
           ON CONFLICT(user, id) DO UPDATE SET meta_json=excluded.meta_json""",
        (user, base_id, meta_json),
    )


def mark_put(user: str, pid: str, meta: dict) -> int:
    base_id = normalize_arxiv_id(pid)
    cats = meta.get("categories")
    cats_json = json.dumps(cats, ensure_ascii=False) if cats is not None else None
    meta_json = _encode_curated_mark_meta(meta)
    ts = now_ms()
    with _open_conn() as c:
        with write_tx(c):
            row = c.execute(
                "SELECT marked_at FROM marks WHERE user=? AND id=?", (user, base_id)
            ).fetchone()
            marked_at = int(row["marked_at"]) if row else ts
            c.execute(
                """INSERT INTO marks (user, id, title, url, date, categories, relevance_score, topic, marked_at)
                   VALUES (?,?,?,?,?,?,?,?,?)
                   ON CONFLICT(user, id) DO UPDATE SET
                     title=excluded.title, url=excluded.url, date=excluded.date,
                     categories=excluded.categories, relevance_score=excluded.relevance_score,
                     topic=excluded.topic""",
                (
                    user,
                    base_id,
                    meta.get("title"),
                    meta.get("url"),
                    meta.get("date"),
                    cats_json,
                    meta.get("relevance_score"),
                    meta.get("topic"),
                    marked_at,
                ),
            )
            _write_mark_metadata(c, user, base_id, meta_json)
    return marked_at


def mark_delete(user: str, pid: str) -> bool:
    """Idempotently delete a mark without checking papers (allows orphan mark cleanup)."""
    base_id = normalize_arxiv_id(pid)
    with _open_conn() as c:
        with write_tx(c):
            cur = c.execute("DELETE FROM marks WHERE user=? AND id=?", (user, base_id))
            c.execute(
                "DELETE FROM mark_metadata WHERE user=? AND id=?", (user, base_id)
            )
            return cur.rowcount > 0


def mark_list(user: str) -> list[dict]:
    with _open_conn() as c:
        rows = c.execute(
            "SELECT * FROM marks WHERE user=? ORDER BY marked_at DESC", (user,)
        ).fetchall()

        ids = [r["id"] for r in rows]
        reviews: dict[str, dict] = {}
        metadata: dict[str, dict[str, Any]] = {}
        if ids:
            placeholders = ",".join("?" * len(ids))
            for mr in c.execute(
                f"SELECT id, meta_json FROM mark_metadata "
                f"WHERE user=? AND id IN ({placeholders})",
                (user, *ids),
            ).fetchall():
                decoded = _decode_curated_mark_meta(mr["meta_json"])
                if decoded:
                    metadata[str(mr["id"])] = decoded
            for rv in c.execute(
                f"SELECT id, mode, lang, venue, model, rating, recommend, confidence "
                f"FROM reviews WHERE user=? AND id IN ({placeholders})",
                (user, *ids),
            ):
                prev = reviews.get(rv["id"])
                if prev is None or MODE_RANK.get(rv["mode"], 0) > MODE_RANK.get(prev["mode"], 0):
                    reviews[rv["id"]] = dict(rv)

        out = []
        for r in rows:
            item = {k: r[k] for k in r.keys()}
            if item.get("categories"):
                try:
                    item["categories"] = json.loads(item["categories"])
                except Exception:
                    item["categories"] = []
            item.update(metadata.get(str(r["id"]), {}))
            rv = reviews.get(r["id"])
            if rv:
                rv.pop("id", None)
                item["review"] = rv
            out.append(item)
        return out


def mark_count(user: str) -> int:
    with _open_conn() as c:
        return int(c.execute("SELECT COUNT(*) n FROM marks WHERE user=?", (user,)).fetchone()["n"])


def load_paper_from_db(pid: str, *, busy_timeout_ms: int = 3000) -> dict | None:
    """Load paper title, summary, and categories from SQLite at papers.latest_version."""
    base_id = normalize_arxiv_id(pid)
    with _open_conn(busy_timeout_ms=busy_timeout_ms) as c:
        row = c.execute(
            """SELECT p.arxiv_id, p.latest_version, p.categories_json, pv.title, pv.summary
               FROM papers p
               JOIN paper_versions pv
                 ON pv.arxiv_id = p.arxiv_id
                AND pv.version = p.latest_version
               WHERE p.arxiv_id = ?""",
            (base_id,),
        ).fetchone()
        if row is None:
            return None
        try:
            cats = json.loads(row["categories_json"] or "[]")
            if not isinstance(cats, list):
                cats = []
        except Exception:
            cats = []
        return {
            "id": base_id,
            "version": int(row["latest_version"]),
            "title": (row["title"] or "")[:600],
            "abstract": (row["summary"] or "")[:8000],
            "categories": cats,
        }


def mark_put_checked(
    user: str,
    pid: str,
    meta: dict,
    *,
    lock_timeout: float = 2.0,
    busy_timeout_ms: int = 3000,
    deadline_mono: float | None = None,
) -> tuple[bool, int | None]:
    """Serialize mark upsert under publish.lock and reject missing/deleted papers."""
    base_id = normalize_arxiv_id(pid)
    cats = meta.get("categories")
    cats_json = json.dumps(cats, ensure_ascii=False) if cats is not None else None
    meta_json = _encode_curated_mark_meta(meta)
    ts = now_ms()
    with _publish_locked_conn(
        lock_timeout=lock_timeout,
        busy_timeout_ms=busy_timeout_ms,
        deadline_mono=deadline_mono,
    ) as (c, _sdir):
        with write_tx(c, deadline_mono=deadline_mono, busy_cap_ms=busy_timeout_ms):
            exists = c.execute(
                "SELECT 1 FROM papers WHERE arxiv_id = ?", (base_id,)
            ).fetchone()
            if exists is None:
                return False, None
            row = c.execute(
                "SELECT marked_at FROM marks WHERE user=? AND id=?", (user, base_id)
            ).fetchone()
            marked_at = int(row["marked_at"]) if row else ts
            c.execute(
                """INSERT INTO marks (user, id, title, url, date, categories, relevance_score, topic, marked_at)
                   VALUES (?,?,?,?,?,?,?,?,?)
                   ON CONFLICT(user, id) DO UPDATE SET
                     title=excluded.title, url=excluded.url, date=excluded.date,
                     categories=excluded.categories, relevance_score=excluded.relevance_score,
                     topic=excluded.topic""",
                (
                    user,
                    base_id,
                    meta.get("title"),
                    meta.get("url"),
                    meta.get("date"),
                    cats_json,
                    meta.get("relevance_score"),
                    meta.get("topic"),
                    marked_at,
                ),
            )
            _write_mark_metadata(c, user, base_id, meta_json)
            return True, marked_at


def mark_delete_locked(
    user: str,
    pid: str,
    *,
    lock_timeout: float = 2.0,
    busy_timeout_ms: int = 3000,
    deadline_mono: float | None = None,
) -> bool:
    """Serialize orphan-safe mark deletion under publish.lock."""
    base_id = normalize_arxiv_id(pid)
    with _publish_locked_conn(
        lock_timeout=lock_timeout,
        busy_timeout_ms=busy_timeout_ms,
        deadline_mono=deadline_mono,
    ) as (c, _sdir):
        with write_tx(c, deadline_mono=deadline_mono, busy_cap_ms=busy_timeout_ms):
            cur = c.execute("DELETE FROM marks WHERE user=? AND id=?", (user, base_id))
            c.execute(
                "DELETE FROM mark_metadata WHERE user=? AND id=?", (user, base_id)
            )
            return cur.rowcount > 0


def _upsert_review_in_tx(
    c: sqlite3.Connection,
    *,
    user: str,
    base_id: str,
    mode: str,
    lang: str,
    result: dict,
) -> None:
    sec, norm_rec = _normalize_sections_and_recommend(result)
    ts = int(result.get("created_at") or now_ms())
    raw_elapsed = result.get("elapsed")
    elapsed_val = float(raw_elapsed) if raw_elapsed is not None else None
    c.execute(
        """INSERT INTO reviews (user, id, mode, lang, venue, model, title, sections,
                                rating, recommend, confidence, elapsed, created_at)
           VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
           ON CONFLICT(user, id, mode, lang) DO UPDATE SET
             venue=excluded.venue, model=excluded.model, title=excluded.title,
             sections=excluded.sections, rating=excluded.rating,
             recommend=excluded.recommend, confidence=excluded.confidence,
             elapsed=excluded.elapsed, created_at=excluded.created_at""",
        (
            user,
            base_id,
            mode,
            lang,
            result.get("venue"),
            result.get("model"),
            result.get("title"),
            json.dumps(sec, ensure_ascii=False, allow_nan=False),
            sec.get("rating"),
            norm_rec,
            sec.get("confidence"),
            elapsed_val,
            ts,
        ),
    )


def _cleanup_key_tag(user: str, base_id: str, mode: str, lang: str) -> str:
    raw = json.dumps(
        [str(user), str(base_id), str(mode), str(lang)],
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:16]


def persist_pending_review_cleanup(
    *,
    kind: str,
    request_id: str,
    user: str | None = None,
    pid: str | None = None,
    mode: str | None = None,
    lang: str | None = None,
    attempt_id: int | None = None,
    result: dict | None = None,
    outcome: str = "review_failed",
    error_class: str | None = None,
    store_dir: str | None = None,
    deadline_mono: float | None = None,
    mono_fn: Any = time.monotonic,
    on_timeout: Any = None,
) -> str:
    """Persist a confined post-call Review cleanup/completion record when SQLite/publish.lock fails."""
    if kind not in ("release", "complete"):
        raise ValueError(f"Unsupported pending Review cleanup kind {kind!r}")
    sdir = store_dir or _resolve_store_dir()
    ts = now_ms()
    norm_pid = normalize_arxiv_id(pid) if pid else None
    safe_req = _SAFE_CLEANUP_SEG_RE.sub("_", str(request_id or "req"))[:32] or "req"
    subdir_rel: str | None = None
    if (
        isinstance(user, str)
        and user.strip()
        and norm_pid
        and isinstance(mode, str)
        and mode.strip()
        and isinstance(lang, str)
        and lang.strip()
    ):
        tag = _cleanup_key_tag(user.strip(), norm_pid, mode.strip(), lang.strip())
        file_name = f"rk-{tag}-{ts:016d}-{uuid.uuid4().hex[:8]}-{safe_req}.json"
        subdir_rel = tag
        rel_path = f"{tag}/{file_name}"
    else:
        file_name = f"{ts:016d}-{uuid.uuid4().hex[:8]}-{safe_req}.json"
        rel_path = file_name
    payload = {
        "kind": kind,
        "request_id": str(request_id),
        "user": user,
        "pid": norm_pid,
        "mode": mode,
        "lang": lang,
        "attempt_id": int(attempt_id) if attempt_id is not None else None,
        "outcome": str(outcome),
        "error_class": error_class,
        "result": result,
        "created_at": ts,
    }
    raw_bytes = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
    write_confined_file(
        sdir,
        REVIEW_CLEANUP_SUBDIR,
        file_name,
        raw_bytes,
        subdir_rel=subdir_rel,
        dir_mode=0o700,
        file_mode=0o600,
        deadline_mono=deadline_mono,
        mono_fn=mono_fn,
        on_timeout=on_timeout,
    )
    return rel_path


def _complete_review_attempt_in_tx(
    c: sqlite3.Connection,
    *,
    kind: str = "complete",
    user: str | None = None,
    base_id: str | None = None,
    mode: str | None = None,
    lang: str | None = None,
    request_id: str,
    attempt_id: int | None = None,
    result: dict | None = None,
    outcome: str = "success",
    error_class: str | None = None,
    ts: int | None = None,
) -> str:
    """Apply fenced Review completion or key/request-fenced release inside an open publish.lock write tx."""
    if not request_id:
        return "missing_request_id"
    if kind == "release":
        if user is not None and base_id is not None and mode is not None and lang is not None:
            c.execute(
                """DELETE FROM review_inflight
                   WHERE request_id = ? AND user = ? AND arxiv_id = ? AND mode = ? AND lang = ?""",
                (request_id, user, base_id, mode, lang),
            )
        else:
            c.execute("DELETE FROM review_inflight WHERE request_id = ?", (request_id,))
        return "released"

    assert user is not None and base_id is not None and mode is not None and lang is not None
    eff_ts = int(ts if ts is not None else now_ms())
    att_row = (
        c.execute(
            """SELECT attempt_id, source, arxiv_id, run_id, worker_id, consumed_at, outcome
               FROM llm_attempts
               WHERE attempt_id = ?""",
            (int(attempt_id),),
        ).fetchone()
        if attempt_id is not None
        else None
    )
    inflight_row = c.execute(
        """SELECT request_id, expires_at FROM review_inflight
           WHERE user = ? AND arxiv_id = ? AND mode = ? AND lang = ?""",
        (user, base_id, mode, lang),
    ).fetchone()
    paper_row = c.execute(
        "SELECT 1 FROM papers WHERE arxiv_id = ?",
        (base_id,),
    ).fetchone()

    if attempt_id is not None:
        if att_row is None:
            known_attempt_row = c.execute(
                """SELECT attempt_id FROM llm_attempts
                   WHERE source = 'api_review'
                     AND arxiv_id = ?
                     AND run_id = ?
                     AND worker_id = ?
                   LIMIT 1""",
                (base_id, request_id, request_id),
            ).fetchone()
            live_reservation_for_req = (
                paper_row is not None
                and inflight_row is not None
                and inflight_row["request_id"] == request_id
                and int(inflight_row["expires_at"]) >= eff_ts
            )
            if not live_reservation_for_req and paper_row is not None:
                req_inflight = c.execute(
                    "SELECT expires_at FROM review_inflight WHERE request_id = ?",
                    (request_id,),
                ).fetchone()
                if req_inflight is not None and int(req_inflight["expires_at"]) >= eff_ts:
                    live_reservation_for_req = True
            if paper_row is not None and (known_attempt_row is not None or live_reservation_for_req):
                logger.warning(
                    "Refusing review attempt cleanup for nonexistent attempt_id=%s because request_id=%s owns a known attempt or live reservation (paper=%s)",
                    attempt_id,
                    request_id,
                    base_id,
                )
                return "attempt_mismatch"
            logger.warning(
                "Late review completion discarded because attempt_id=%s was already removed (paper=%s, request_id=%s)",
                attempt_id,
                base_id,
                request_id,
            )
            if inflight_row is not None and inflight_row["request_id"] == request_id:
                c.execute("DELETE FROM review_inflight WHERE request_id = ?", (request_id,))
            return "attempt_deleted"
        if (
            str(att_row["source"] or "") != "api_review"
            or str(att_row["arxiv_id"] or "") != base_id
            or str(att_row["run_id"] or "") != request_id
            or str(att_row["worker_id"] or "") != request_id
        ):
            logger.warning(
                "Refusing mismatched review attempt cleanup (attempt_id=%s source=%s paper=%s req=%s, cleanup had paper=%s req=%s)",
                attempt_id,
                att_row["source"],
                att_row["arxiv_id"],
                att_row["run_id"],
                base_id,
                request_id,
            )
            return "attempt_mismatch"

    if (
        att_row is not None
        and att_row["outcome"] in ACCOUNT_RECOVERY_OUTCOMES
        and att_row["consumed_at"] is None
    ):
        if inflight_row is not None and inflight_row["request_id"] == request_id:
            c.execute("DELETE FROM review_inflight WHERE request_id = ?", (request_id,))
        return "account_outcome_preserved"

    if inflight_row is None or inflight_row["request_id"] != request_id:
        if (
            attempt_id is not None
            and att_row is not None
            and att_row["outcome"] is None
            and att_row["consumed_at"] is None
        ):
            c.execute(
                """UPDATE llm_attempts
                   SET outcome = 'discarded_stale_request',
                       error_class = 'discarded_stale_request',
                       finished_at = ?,
                       outcome_at = ?,
                       consumed_at = ?
                   WHERE attempt_id = ?
                     AND source = 'api_review'
                     AND arxiv_id = ?
                     AND run_id = ?
                     AND worker_id = ?
                     AND outcome IS NULL
                     AND consumed_at IS NULL""",
                (eff_ts, eff_ts, eff_ts, int(attempt_id), base_id, request_id, request_id),
            )
        return "discarded_stale_request"

    if att_row is not None and att_row["consumed_at"] is not None:
        if inflight_row is not None and inflight_row["request_id"] == request_id:
            c.execute("DELETE FROM review_inflight WHERE request_id = ?", (request_id,))
        return "already_consumed"

    c.execute("DELETE FROM review_inflight WHERE request_id = ?", (request_id,))

    if paper_row is None:
        if attempt_id is not None:
            c.execute(
                """UPDATE llm_attempts
                   SET outcome = 'discarded_paper_deleted',
                       error_class = 'discarded_paper_deleted',
                       finished_at = ?,
                       outcome_at = ?,
                       consumed_at = ?
                   WHERE attempt_id = ?
                     AND source = 'api_review'
                     AND arxiv_id = ?
                     AND run_id = ?
                     AND worker_id = ?
                     AND outcome IS NULL
                     AND consumed_at IS NULL""",
                (eff_ts, eff_ts, eff_ts, int(attempt_id), base_id, request_id, request_id),
            )
        return "discarded_paper_deleted"

    if outcome == "success":
        if result is None:
            raise ValueError("complete_review_attempt(outcome='success') requires result")
        _upsert_review_in_tx(
            c,
            user=user,
            base_id=base_id,
            mode=mode,
            lang=lang,
            result=result,
        )

    if attempt_id is not None:
        eff_err = error_class or (None if outcome == "success" else outcome)
        c.execute(
            """UPDATE llm_attempts
               SET outcome = ?,
                   error_class = ?,
                   finished_at = ?,
                   outcome_at = ?,
                   consumed_at = ?
               WHERE attempt_id = ?
                 AND source = 'api_review'
                 AND arxiv_id = ?
                 AND run_id = ?
                 AND worker_id = ?
                 AND outcome IS NULL
                 AND consumed_at IS NULL""",
            (outcome, eff_err, eff_ts, eff_ts, eff_ts, int(attempt_id), base_id, request_id, request_id),
        )
    return outcome


def _is_valid_utf8_text(val: Any, *, max_len: int | None = None, require_nonempty: bool = False) -> bool:
    if not isinstance(val, str) or "\x00" in val:
        return False
    if require_nonempty and not val.strip():
        return False
    if max_len is not None and len(val) > max_len:
        return False
    try:
        val.encode("utf-8", errors="strict")
    except UnicodeEncodeError:
        return False
    return True


def _is_valid_sqlite_int(val: Any, *, min_val: int = _SQLITE_INT64_MIN, max_val: int = _SQLITE_INT64_MAX) -> bool:
    return isinstance(val, int) and not isinstance(val, bool) and min_val <= val <= max_val


def _validate_json_value_for_sqlite(val: Any, *, depth: int = 0) -> bool:
    """Recursively ensure val can be JSON-serialized and UTF-8 encoded without SQLite binding errors."""
    if depth > 64:
        return False
    if val is None or isinstance(val, bool):
        return True
    if isinstance(val, int):
        try:
            json.dumps(val, allow_nan=False)
        except (TypeError, ValueError, OverflowError):
            return False
        return True
    if isinstance(val, float):
        return math.isfinite(val)
    if isinstance(val, str):
        return _is_valid_utf8_text(val)
    if isinstance(val, list):
        return all(_validate_json_value_for_sqlite(item, depth=depth + 1) for item in val)
    if isinstance(val, dict):
        for k, v in val.items():
            if not _is_valid_utf8_text(k):
                return False
            if not _validate_json_value_for_sqlite(v, depth=depth + 1):
                return False
        return True
    return False


def _validate_review_result_dict(result: Any) -> bool:
    if not isinstance(result, dict):
        return False
    created_at = result.get("created_at")
    if created_at is not None and not _is_valid_sqlite_int(created_at, min_val=0, max_val=_SQLITE_INT64_MAX):
        return False
    for text_key in ("venue", "model", "title"):
        tv = result.get(text_key)
        if tv is not None and not _is_valid_utf8_text(tv):
            return False
    elapsed = result.get("elapsed")
    if elapsed is not None:
        if isinstance(elapsed, bool) or not isinstance(elapsed, (int, float)):
            return False
        try:
            elapsed_f = float(elapsed)
        except (OverflowError, ValueError):
            return False
        if not math.isfinite(elapsed_f) or elapsed_f < 0.0:
            return False
    raw_sec = result.get("sections")
    if raw_sec is not None:
        if not isinstance(raw_sec, dict):
            return False
        rec_val = raw_sec.get("recommend")
        if rec_val is not None and not _is_valid_utf8_text(rec_val):
            return False
        for int_key in ("rating", "confidence"):
            iv = raw_sec.get(int_key)
            if iv is not None and not _is_valid_sqlite_int(iv):
                return False
        if not _validate_json_value_for_sqlite(raw_sec):
            return False
    try:
        sec, norm_rec = _normalize_sections_and_recommend(result)
        sec_json = json.dumps(sec, ensure_ascii=False, allow_nan=False)
        sec_json.encode("utf-8", errors="strict")
        if "\x00" in sec_json:
            return False
        if norm_rec is not None and not _is_valid_utf8_text(norm_rec):
            return False
    except (TypeError, ValueError, UnicodeEncodeError, OverflowError):
        return False
    return True


def _validate_cleanup_record(rec: Any) -> dict[str, Any] | None:
    if not isinstance(rec, dict):
        return None
    kind = rec.get("kind")
    req_id = rec.get("request_id")
    if kind not in ("release", "complete") or not _is_valid_utf8_text(req_id, max_len=256, require_nonempty=True):
        return None
    user = rec.get("user")
    pid = rec.get("pid")
    mode = rec.get("mode")
    lang = rec.get("lang")
    att_id = rec.get("attempt_id")
    if att_id is not None and not _is_valid_sqlite_int(att_id, min_val=1, max_val=_SQLITE_INT64_MAX):
        return None

    norm_pid: str | None = None
    if pid is not None:
        if not _is_valid_utf8_text(pid, max_len=128, require_nonempty=True):
            return None
        try:
            norm_pid = normalize_arxiv_id(pid.strip())
        except Exception:
            return None

    res_key: tuple[str, str, str, str] | None = None
    has_any_key_field = any(v is not None for v in (user, pid, mode, lang))
    if has_any_key_field:
        if not (
            _is_valid_utf8_text(user, max_len=256, require_nonempty=True)
            and norm_pid is not None
            and _is_valid_utf8_text(mode, max_len=64, require_nonempty=True)
            and _is_valid_utf8_text(lang, max_len=64, require_nonempty=True)
            and mode.strip() in MODE_RANK
            and lang.strip() in _VALID_CLEANUP_LANGS
        ):
            return None
        res_key = (user.strip(), norm_pid, mode.strip(), lang.strip())

    outcome = rec.get("outcome")
    result = rec.get("result")
    err_cls = rec.get("error_class")
    if err_cls is not None and not _is_valid_utf8_text(err_cls, max_len=256):
        return None
    if kind == "complete":
        if res_key is None:
            return None
        if res_key[2] not in MODE_RANK or res_key[3] not in _VALID_CLEANUP_LANGS:
            return None
        if not isinstance(outcome, str) or outcome not in _VALID_CLEANUP_OUTCOMES:
            return None
        if outcome == "success" and (att_id is None or not _validate_review_result_dict(result)):
            return None

    return {
        "kind": kind,
        "request_id": req_id.strip(),
        "res_key": res_key,
        "attempt_id": att_id,
        "result": result,
        "outcome": outcome if isinstance(outcome, str) and outcome in _VALID_CLEANUP_OUTCOMES else "review_failed",
        "error_class": err_cls,
    }


def replay_pending_review_cleanups_in_tx(
    c: sqlite3.Connection,
    *,
    store_dir: str | None = None,
    reservation_key: tuple[str, str, str, str] | None = None,
    deadline_mono: float | None = None,
    max_files: int | None = 32,
) -> list[str]:
    """Replay validated Review cleanup records inside a publish.lock write tx (per-key subdir on hot path)."""
    if deadline_mono is not None and (deadline_mono - time.monotonic()) <= 0:
        raise LockAcquisitionError("Stage budget exhausted before pending Review cleanup replay")
    sdir = store_dir or _resolve_store_dir()
    if reservation_key is not None:
        tag = _cleanup_key_tag(*reservation_key)
        files = list_confined_files(
            sdir,
            REVIEW_CLEANUP_SUBDIR,
            suffix=".json",
            subdir_rel=tag,
            recursive=False,
            deadline_mono=deadline_mono,
        )
    else:
        files = list_confined_files(
            sdir,
            REVIEW_CLEANUP_SUBDIR,
            suffix=".json",
            recursive=True,
            deadline_mono=deadline_mono,
        )
    if max_files is not None and max_files > 0:
        files = files[:max_files]

    validated_records: list[tuple[str, dict[str, Any]]] = []
    for fname in files:
        if deadline_mono is not None and (deadline_mono - time.monotonic()) <= 0:
            raise LockAcquisitionError("Stage budget exhausted while reading pending Review cleanup records")
        try:
            raw = read_confined_file_bytes(
                sdir,
                REVIEW_CLEANUP_SUBDIR,
                fname,
                deadline_mono=deadline_mono,
            )
        except BoundedIOTimeoutError:
            raise
        except FileNotFoundError:
            continue
        except Exception as exc:
            logger.warning("Skipping corrupt Review cleanup record %r: %s", fname, exc)
            continue
        try:
            raw_obj = json.loads(raw.decode("utf-8"))
        except Exception as exc:
            logger.warning("Skipping corrupt Review cleanup record %r: %s", fname, exc)
            continue
        parsed = _validate_cleanup_record(raw_obj)
        if parsed is None:
            logger.warning("Skipping malformed Review cleanup record %r", fname)
            continue
        if reservation_key is not None and parsed["res_key"] != reservation_key:
            continue
        validated_records.append((fname, parsed))

    applied: list[str] = []
    for fname, parsed in validated_records:
        if deadline_mono is not None and (deadline_mono - time.monotonic()) <= 0:
            raise LockAcquisitionError("Stage budget exhausted during pending Review cleanup replay")
        res_key = parsed["res_key"]
        comp_status = _complete_review_attempt_in_tx(
            c,
            kind=parsed["kind"],
            user=res_key[0] if res_key else None,
            base_id=res_key[1] if res_key else None,
            mode=res_key[2] if res_key else None,
            lang=res_key[3] if res_key else None,
            request_id=parsed["request_id"],
            attempt_id=parsed["attempt_id"],
            result=parsed["result"],
            outcome=parsed["outcome"],
            error_class=parsed["error_class"],
            ts=now_ms(),
        )
        if comp_status == "attempt_mismatch":
            continue
        applied.append(fname)
    return applied


def unlink_replayed_review_cleanups(
    filenames: list[str],
    *,
    store_dir: str | None = None,
    deadline_mono: float | None = None,
    async_unlink: bool = False,
) -> int:
    """Remove replayed Review cleanup files after COMMIT, offloaded when async_unlink=True."""
    sdir = store_dir or _resolve_store_dir()
    if async_unlink:
        dispatch_confined_unlink_async(sdir, REVIEW_CLEANUP_SUBDIR, filenames)
        return 0
    removed = 0
    for fname in filenames:
        try:
            if unlink_confined_file(
                sdir,
                REVIEW_CLEANUP_SUBDIR,
                fname,
                deadline_mono=deadline_mono,
            ):
                removed += 1
        except BoundedIOTimeoutError:
            raise
        except Exception as exc:
            logger.warning(
                "Post-COMMIT cleanup unlink failed for %r (%s); retaining for idempotent retry",
                fname,
                exc,
            )
    return removed


def drain_pending_review_cleanups_locked(
    c: sqlite3.Connection,
    *,
    store_dir: str | None = None,
    deadline_mono: float | None = None,
    busy_timeout_ms: int = 3000,
) -> int:
    """Replay and unlink pending Review cleanup records when caller already holds publish.lock."""
    sdir = store_dir or _resolve_store_dir()
    with write_tx(c, deadline_mono=deadline_mono, busy_cap_ms=busy_timeout_ms):
        applied = replay_pending_review_cleanups_in_tx(
            c,
            store_dir=sdir,
            deadline_mono=deadline_mono,
            max_files=None,
        )
    if not applied:
        return 0
    unlink_replayed_review_cleanups(applied, store_dir=sdir, deadline_mono=deadline_mono, async_unlink=False)
    return len(applied)


def reserve_review_inflight(
    user: str,
    pid: str,
    mode: str,
    lang: str,
    *,
    ttl_seconds: int = 2130,
    lock_timeout: float = 2.0,
    busy_timeout_ms: int = 3000,
    deadline_mono: float | None = None,
    async_unlink: bool = True,
) -> tuple[str, dict | None, str | None]:
    """Replay deferred cleanups, check latest SQLite paper, cache, and inflight reservation under publish.lock."""
    base_id = normalize_arxiv_id(pid)
    with _publish_locked_conn(
        lock_timeout=lock_timeout,
        busy_timeout_ms=busy_timeout_ms,
        deadline_mono=deadline_mono,
    ) as (c, sdir):
        replayed: list[str] = []
        outcome_tuple: tuple[str, dict | None, str | None] | None = None
        with write_tx(c, deadline_mono=deadline_mono, busy_cap_ms=busy_timeout_ms):
            replayed = replay_pending_review_cleanups_in_tx(
                c,
                store_dir=sdir,
                reservation_key=(user, base_id, mode, lang),
                deadline_mono=deadline_mono,
            )

            # Check latest-version SQLite paper existence BEFORE cache return so orphan migrated rows 404 safely.
            p_row = c.execute(
                """SELECT p.arxiv_id, p.latest_version, p.categories_json, pv.title, pv.summary
                   FROM papers p
                   JOIN paper_versions pv
                     ON pv.arxiv_id = p.arxiv_id
                    AND pv.version = p.latest_version
                   WHERE p.arxiv_id = ?""",
                (base_id,),
            ).fetchone()
            if p_row is None:
                outcome_tuple = ("not_found", None, None)
            else:
                hit = c.execute(
                    "SELECT * FROM reviews WHERE user=? AND id=? AND mode=? AND lang=?",
                    (user, base_id, mode, lang),
                ).fetchone()
                if hit is not None:
                    outcome_tuple = ("cached", _review_row(hit), None)
                else:
                    ts = now_ms()
                    expired_rows = c.execute(
                        """SELECT request_id FROM review_inflight
                           WHERE user = ? AND arxiv_id = ? AND mode = ? AND lang = ?
                             AND expires_at < ?""",
                        (user, base_id, mode, lang, ts),
                    ).fetchall()
                    if expired_rows:
                        c.execute(
                            """DELETE FROM review_inflight
                               WHERE user = ? AND arxiv_id = ? AND mode = ? AND lang = ?
                                 AND expires_at < ?""",
                            (user, base_id, mode, lang, ts),
                        )
                        for er in expired_rows:
                            c.execute(
                                """UPDATE llm_attempts
                                   SET outcome = 'expired_review_inflight',
                                       error_class = 'expired_review_inflight',
                                       finished_at = ?,
                                       outcome_at = ?,
                                       consumed_at = ?
                                   WHERE source = 'api_review'
                                     AND run_id = ?
                                     AND outcome IS NULL
                                     AND consumed_at IS NULL""",
                                (ts, ts, ts, str(er["request_id"])),
                            )

                    active = c.execute(
                        """SELECT request_id FROM review_inflight
                           WHERE user = ? AND arxiv_id = ? AND mode = ? AND lang = ?""",
                        (user, base_id, mode, lang),
                    ).fetchone()
                    if active is not None:
                        outcome_tuple = ("conflict", None, None)
                    else:
                        request_id = uuid.uuid4().hex
                        expires_at = ts + int(ttl_seconds) * 1000
                        c.execute(
                            """INSERT INTO review_inflight (
                                   user, arxiv_id, mode, lang, request_id, started_at, expires_at
                               ) VALUES (?, ?, ?, ?, ?, ?, ?)""",
                            (user, base_id, mode, lang, request_id, ts, expires_at),
                        )
                        try:
                            cats = json.loads(p_row["categories_json"] or "[]")
                            if not isinstance(cats, list):
                                cats = []
                        except Exception:
                            cats = []
                        paper_info = {
                            "id": base_id,
                            "version": int(p_row["latest_version"]),
                            "title": (p_row["title"] or "")[:600],
                            "abstract": (p_row["summary"] or "")[:8000],
                            "categories": cats,
                        }
                        outcome_tuple = ("reserved", paper_info, request_id)
        if replayed:
            unlink_replayed_review_cleanups(replayed, store_dir=sdir, async_unlink=async_unlink)
        assert outcome_tuple is not None
        return outcome_tuple


def release_review_inflight(
    request_id: str,
    *,
    lock_timeout: float = 2.0,
    busy_timeout_ms: int = 3000,
    deadline_mono: float | None = None,
) -> int:
    """Release a review_inflight reservation strictly fenced by request_id under publish.lock."""
    if not request_id:
        return 0
    with _publish_locked_conn(
        lock_timeout=lock_timeout,
        busy_timeout_ms=busy_timeout_ms,
        deadline_mono=deadline_mono,
    ) as (c, _sdir):
        with write_tx(c, deadline_mono=deadline_mono, busy_cap_ms=busy_timeout_ms):
            cur = c.execute(
                "DELETE FROM review_inflight WHERE request_id = ?",
                (request_id,),
            )
            return int(cur.rowcount or 0)


def complete_review_attempt(
    *,
    user: str,
    pid: str,
    mode: str,
    lang: str,
    request_id: str,
    attempt_id: int | None,
    result: dict | None = None,
    outcome: str = "success",
    error_class: str | None = None,
    lock_timeout: float = 6.0,
    busy_timeout_ms: int = 3000,
    deadline_mono: float | None = None,
) -> str:
    """Atomically finalize review_inflight, llm_attempts, and reviews under publish.lock with request_id fencing."""
    base_id = normalize_arxiv_id(pid)
    with _publish_locked_conn(
        lock_timeout=lock_timeout,
        busy_timeout_ms=busy_timeout_ms,
        deadline_mono=deadline_mono,
    ) as (c, _sdir):
        with write_tx(c, deadline_mono=deadline_mono, busy_cap_ms=busy_timeout_ms):
            return _complete_review_attempt_in_tx(
                c,
                kind="complete",
                user=user,
                base_id=base_id,
                mode=mode,
                lang=lang,
                request_id=request_id,
                attempt_id=attempt_id,
                result=result,
                outcome=outcome,
                error_class=error_class,
                ts=now_ms(),
            )


# --------------------------------------------------------------------------- #
# Reviews
# --------------------------------------------------------------------------- #


def review_put(user: str, pid: str, mode: str, lang: str, result: dict) -> None:
    base_id = normalize_arxiv_id(pid)
    with _open_conn() as c:
        with write_tx(c):
            _upsert_review_in_tx(
                c,
                user=user,
                base_id=base_id,
                mode=mode,
                lang=lang,
                result=result,
            )


def _review_row(r) -> dict:
    return {
        "id": r["id"],
        "mode": r["mode"],
        "lang": r["lang"],
        "venue": r["venue"],
        "model": r["model"],
        "title": r["title"],
        "elapsed": r["elapsed"],
        "created_at": r["created_at"],
        "sections": json.loads(r["sections"]),
    }


def review_get(user: str, pid: str, mode: str, lang: str) -> dict | None:
    base_id = normalize_arxiv_id(pid)
    with _open_conn() as c:
        r = c.execute(
            "SELECT * FROM reviews WHERE user=? AND id=? AND mode=? AND lang=?",
            (user, base_id, mode, lang),
        ).fetchone()
        return _review_row(r) if r else None


def review_all(user: str, pid: str, lang: str | None = None) -> dict[str, dict]:
    base_id = normalize_arxiv_id(pid)
    with _open_conn() as c:
        if lang:
            rows = c.execute(
                "SELECT * FROM reviews WHERE user=? AND id=? AND lang=?",
                (user, base_id, lang),
            ).fetchall()
        else:
            rows = c.execute(
                "SELECT * FROM reviews WHERE user=? AND id=?", (user, base_id)
            ).fetchall()
        return {r["mode"]: _review_row(r) for r in rows}


def review_count(user: str | None = None) -> int:
    with _open_conn() as c:
        if user:
            return int(
                c.execute("SELECT COUNT(*) n FROM reviews WHERE user=?", (user,)).fetchone()["n"]
            )
        return int(c.execute("SELECT COUNT(*) n FROM reviews").fetchone()["n"])


# --------------------------------------------------------------------------- #
# Legacy JSON import helpers
# --------------------------------------------------------------------------- #


def import_marks_json(path: str, user: str) -> int:
    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)
    n = 0
    with _open_conn() as c:
        with write_tx(c):
            for pid, meta in (data or {}).items():
                base_id = normalize_arxiv_id(str(pid))
                cats = meta.get("categories")
                c.execute(
                    """INSERT INTO marks (user, id, title, url, date, categories,
                                          relevance_score, topic, marked_at)
                       VALUES (?,?,?,?,?,?,?,?,?)
                       ON CONFLICT(user, id) DO UPDATE SET
                         marked_at = MIN(marks.marked_at, excluded.marked_at)""",
                    (
                        user,
                        base_id,
                        meta.get("title"),
                        meta.get("url"),
                        meta.get("date"),
                        json.dumps(cats, ensure_ascii=False) if cats is not None else None,
                        meta.get("relevance_score"),
                        meta.get("topic"),
                        int(meta.get("marked_at") or now_ms()),
                    ),
                )
                meta_json = _encode_curated_mark_meta(meta)
                if meta_json is not None:
                    _write_mark_metadata(
                        c, user, base_id, meta_json, preserve_existing=True
                    )
                n += 1
    return n


def import_reviews_json(path: str, user: str, lang: str | None = None) -> int:
    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)
    fallback_lang = lang or os.environ.get("REVIEW_DEFAULT_LANG", "zh-CN") or "zh-CN"
    n = 0
    for key, result in (data or {}).items():
        if "|" not in key or not isinstance(result, dict):
            continue
        parts = key.split("|")
        if len(parts) == 3:
            pid, mode, key_lang = parts
        elif len(parts) == 2:
            pid, mode = parts
            key_lang = None
        else:
            pid, mode = key.rsplit("|", 1)
            key_lang = None
        resolved_lang = str(result.get("lang") or key_lang or fallback_lang)
        review_put(user, pid, mode, resolved_lang, result)
        n += 1
    return n


def rekey_user(src: str, dst: str) -> tuple[int, int]:
    with _open_conn() as c:
        with write_tx(c):
            src_mark_ids = [
                str(row["id"])
                for row in c.execute(
                    "SELECT id FROM marks WHERE user=?", (src,)
                ).fetchall()
            ]
            dst_mark_ids = {
                str(row["id"])
                for row in c.execute(
                    "SELECT id FROM marks WHERE user=?", (dst,)
                ).fetchall()
            }
            moved_mark_ids = [
                mark_id for mark_id in src_mark_ids if mark_id not in dst_mark_ids
            ]
            n1 = c.execute(
                "UPDATE OR IGNORE marks SET user=? WHERE user=?", (dst, src)
            ).rowcount
            n2 = c.execute(
                "UPDATE OR IGNORE reviews SET user=? WHERE user=?", (dst, src)
            ).rowcount
            for mark_id in moved_mark_ids:
                c.execute(
                    "UPDATE OR IGNORE mark_metadata SET user=? WHERE user=? AND id=?",
                    (dst, src, mark_id),
                )
            c.execute("DELETE FROM marks WHERE user=?", (src,))
            c.execute("DELETE FROM mark_metadata WHERE user=?", (src,))
            c.execute("DELETE FROM reviews WHERE user=?", (src,))
            return int(n1), int(n2)


def users() -> list[tuple[str, int]]:
    with _open_conn() as c:
        rows = c.execute(
            "SELECT user, COUNT(*) n FROM marks GROUP BY user "
            "UNION ALL SELECT user, COUNT(*) FROM reviews GROUP BY user"
        ).fetchall()
        return [(r["user"], int(r["n"])) for r in rows]
