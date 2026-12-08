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
import json
import os
import sys
import time
from contextlib import contextmanager
from typing import Iterator

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.abspath(os.path.join(HERE, "..", ".."))
if REPO not in sys.path:
    sys.path.insert(0, REPO)

from storage.db import conn as db_conn, write_tx  # noqa: E402
from storage.migrate import initialize_database as _init_db  # noqa: E402
from storage.schema import LEGACY_REC, normalize_arxiv_id  # noqa: E402

_INITIAL_STORE_ENV = os.environ.get("ARXIV_STORE_DIR", "")
STORE_DIR = _INITIAL_STORE_ENV or os.path.join(REPO, "var")
_DEFAULT_DB_PATH = os.path.join(STORE_DIR, "store.sqlite3")
DB_PATH = _DEFAULT_DB_PATH

MODE_RANK = {"quick": 1, "normal": 2, "deep": 3}
MARK_FIELDS = ("title", "url", "date", "categories", "relevance_score", "topic")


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


def conn(busy_timeout_ms: int = 15000):
    """Open a configured SQLite connection without running DDL or migrations."""
    return db_conn(db_path=_resolve_db_path(), busy_timeout_ms=busy_timeout_ms)


@contextmanager
def _open_conn(busy_timeout_ms: int = 15000) -> Iterator:
    c = conn(busy_timeout_ms=busy_timeout_ms)
    try:
        yield c
    finally:
        c.close()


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


def mark_put(user: str, pid: str, meta: dict) -> int:
    base_id = normalize_arxiv_id(pid)
    cats = meta.get("categories")
    cats_json = json.dumps(cats, ensure_ascii=False) if cats is not None else None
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
    return marked_at


def mark_delete(user: str, pid: str) -> bool:
    """Idempotently delete a mark without checking papers (allows orphan mark cleanup)."""
    base_id = normalize_arxiv_id(pid)
    with _open_conn() as c:
        with write_tx(c):
            cur = c.execute("DELETE FROM marks WHERE user=? AND id=?", (user, base_id))
            return cur.rowcount > 0


def mark_list(user: str) -> list[dict]:
    with _open_conn() as c:
        rows = c.execute(
            "SELECT * FROM marks WHERE user=? ORDER BY marked_at DESC", (user,)
        ).fetchall()

        ids = [r["id"] for r in rows]
        reviews: dict[str, dict] = {}
        if ids:
            placeholders = ",".join("?" * len(ids))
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
            rv = reviews.get(r["id"])
            if rv:
                rv.pop("id", None)
                item["review"] = rv
            out.append(item)
        return out


def mark_count(user: str) -> int:
    with _open_conn() as c:
        return int(c.execute("SELECT COUNT(*) n FROM marks WHERE user=?", (user,)).fetchone()["n"])


# --------------------------------------------------------------------------- #
# Reviews
# --------------------------------------------------------------------------- #


def review_put(user: str, pid: str, mode: str, lang: str, result: dict) -> None:
    base_id = normalize_arxiv_id(pid)
    sec, norm_rec = _normalize_sections_and_recommend(result)
    ts = int(result.get("created_at") or now_ms())
    with _open_conn() as c:
        with write_tx(c):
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
                    json.dumps(sec, ensure_ascii=False),
                    sec.get("rating"),
                    norm_rec,
                    sec.get("confidence"),
                    result.get("elapsed"),
                    ts,
                ),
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
            n1 = c.execute("UPDATE OR IGNORE marks SET user=? WHERE user=?", (dst, src)).rowcount
            n2 = c.execute("UPDATE OR IGNORE reviews SET user=? WHERE user=?", (dst, src)).rowcount
            c.execute("DELETE FROM marks WHERE user=?", (src,))
            c.execute("DELETE FROM reviews WHERE user=?", (src,))
            return int(n1), int(n2)


def users() -> list[tuple[str, int]]:
    with _open_conn() as c:
        rows = c.execute(
            "SELECT user, COUNT(*) n FROM marks GROUP BY user "
            "UNION ALL SELECT user, COUNT(*) FROM reviews GROUP BY user"
        ).fetchall()
        return [(r["user"], int(r["n"])) for r in rows]
