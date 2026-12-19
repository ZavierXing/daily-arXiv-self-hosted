#!/usr/bin/env python3
"""Build the explicit trusted author/institution snapshot from OpenAlex works.

No manual author list is required: the script runs a bounded set of domain
queries, aggregates cited works, and selects the highest weighted authors and
institutions.  The output is a reproducible JSON snapshot consumed by the
publisher's explicit relevance boost.
"""

from __future__ import annotations

import argparse
import collections
import datetime as _dt
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Mapping, Sequence

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from publisher.trusted_entities import normalize_entity_name

DEFAULT_QUERIES = (
    '"GPU kernel"',
    '"CUDA kernel"',
    '"kernel fusion"',
    '"operator fusion"',
    '"kernel optimization"',
    '"FlashAttention"',
    '"attention kernel"',
    '"LLM inference"',
    '"LLM serving"',
    '"KV cache"',
    '"speculative decoding"',
    '"LLM quantization"',
    '"inference engine"',
    '"distributed training"',
    '"pipeline parallelism"',
    '"tensor parallelism"',
    '"RLHF"',
    '"reinforcement learning from human feedback"',
    '"LLM training"',
    '"kernel generation"',
    '"CUDA optimization"',
    '"deep learning compiler"',
    '"tensor compiler"',
    '"inference optimization"',
    '"agent optimization"',
    '"kernel benchmark"',
)
DEFAULT_FROM_DATE = "2020-01-01"
DEFAULT_PER_QUERY = 30
DEFAULT_MIN_WORKS = 2
DEFAULT_MAX_AUTHORS = 60
DEFAULT_MAX_INSTITUTIONS = 30
CAP_PER_WORK = 500
BASE_WORK_CREDIT = 50


def _http_json(
    url: str,
    *,
    timeout_s: float,
    retries: int = 5,
    sleep_s: float = 1.0,
) -> Any:
    last_exc: Exception | None = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(
                url,
                headers={
                    "Accept": "application/json",
                    "User-Agent": "daily-arxiv-trusted-entities-builder/1.0",
                },
            )
            with urllib.request.urlopen(req, timeout=timeout_s) as response:
                return json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            last_exc = exc
            if exc.code not in (429, 500, 502, 503, 504) or attempt + 1 >= retries:
                raise
            retry_after = exc.headers.get("Retry-After") if exc.headers else None
            delay = sleep_s * (2**attempt)
            if retry_after:
                try:
                    delay = max(delay, float(retry_after))
                except ValueError:
                    pass
            time.sleep(min(delay, 60.0))
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as exc:
            last_exc = exc
            if attempt + 1 >= retries:
                raise
            time.sleep(min(sleep_s * (2**attempt), 60.0))
    assert last_exc is not None
    raise last_exc


def fetch_works(
    queries: Sequence[str],
    *,
    from_date: str,
    to_date: str,
    per_query: int,
    sleep_s: float,
    timeout_s: float,
) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]]]:
    works: dict[str, dict[str, Any]] = {}
    query_meta: list[dict[str, Any]] = []
    for query in queries:
        search_filter = (
            f"from_publication_date:{from_date},"
            f"to_publication_date:{to_date},"
            f"title_and_abstract.search:{query}"
        )
        params = urllib.parse.urlencode(
            {
                "filter": search_filter,
                "sort": "cited_by_count:desc",
                "per-page": int(per_query),
            }
        )
        url = f"https://api.openalex.org/works?{params}"
        payload = _http_json(url, timeout_s=timeout_s, sleep_s=sleep_s)
        rows = payload.get("results") if isinstance(payload, dict) else None
        if not isinstance(rows, list):
            raise RuntimeError(f"OpenAlex returned invalid works payload for {query!r}")
        count = (payload.get("meta") or {}).get("count")
        query_meta.append({"query": query, "total_count": count, "fetched": len(rows)})
        for work in rows:
            if not isinstance(work, Mapping):
                continue
            work_id = work.get("id")
            if isinstance(work_id, str) and work_id and work_id not in works:
                works[work_id] = dict(work)
        time.sleep(sleep_s)
    return works, query_meta


def _work_credit(citations: Any) -> int:
    if isinstance(citations, bool) or not isinstance(citations, int) or citations < 0:
        citations = 0
    return min(citations, CAP_PER_WORK) + BASE_WORK_CREDIT


def _split_name_tokens(value: str) -> list[str]:
    return value.replace(",", " ").split()


def _name_aliases(name: str) -> list[str]:
    aliases: set[str] = set()
    if name.strip():
        aliases.add(name.strip())
    if "," in name:
        last, first = name.split(",", 1)
        last_norm = normalize_entity_name(last)
        first_norm = normalize_entity_name(first)
        if first_norm and last_norm:
            aliases.add(f"{first_norm} {last_norm}")
    tokens = _split_name_tokens(name)
    if len(tokens) >= 3:
        # OpenAlex display names may include a middle name while arXiv uses first + last.
        aliases.add(f"{tokens[0]} {tokens[-1]}")
    return sorted(alias for alias in aliases if normalize_entity_name(alias))


def _aggregate_works(
    works: Mapping[str, Mapping[str, Any]],
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    authors: dict[str, dict[str, Any]] = {}
    institutions: dict[str, dict[str, Any]] = {}
    for work in works.values():
        citations = work.get("cited_by_count")
        if isinstance(citations, bool) or not isinstance(citations, int):
            citations = 0
        credit = _work_credit(citations)
        title = str(work.get("display_name") or "").strip()
        year = work.get("publication_year")
        authorships = work.get("authorships")
        if not isinstance(authorships, list):
            continue
        for authorship in authorships:
            if not isinstance(authorship, Mapping):
                continue
            author = authorship.get("author")
            if not isinstance(author, Mapping):
                continue
            author_id = author.get("id")
            author_name = author.get("display_name")
            if not isinstance(author_id, str) or not author_id:
                continue
            if not isinstance(author_name, str) or not author_name.strip():
                continue
            author_id = author_id.rsplit("/", 1)[-1]
            rec = authors.setdefault(
                author_id,
                {
                    "openalex_id": author_id,
                    "name": author_name.strip(),
                    "works": 0,
                    "cited_by_count": 0,
                    "score": 0,
                    "institution_counts": collections.Counter(),
                    "examples": [],
                },
            )
            rec["works"] += 1
            rec["cited_by_count"] += citations
            rec["score"] += credit
            if title and len(rec["examples"]) < 3:
                rec["examples"].append(
                    {"title": title[:240], "year": year, "cited_by_count": citations}
                )
            raw_institutions = authorship.get("institutions")
            if isinstance(raw_institutions, list):
                for institution in raw_institutions:
                    if not isinstance(institution, Mapping):
                        continue
                    inst_id = institution.get("id")
                    inst_name = institution.get("display_name")
                    if not isinstance(inst_id, str) or not inst_id:
                        continue
                    if not isinstance(inst_name, str) or not inst_name.strip():
                        continue
                    inst_id = inst_id.rsplit("/", 1)[-1]
                    rec["institution_counts"][inst_name.strip()] += 1
                    irec = institutions.setdefault(
                        inst_id,
                        {
                            "openalex_id": inst_id,
                            "name": inst_name.strip(),
                            "works": 0,
                            "cited_by_count": 0,
                            "score": 0,
                            "country_code": institution.get("country_code"),
                        },
                    )
                    irec["works"] += 1
                    irec["cited_by_count"] += citations
                    irec["score"] += credit
    return authors, institutions


def build_snapshot(
    works: Mapping[str, Mapping[str, Any]],
    *,
    queries: Sequence[str],
    from_date: str,
    to_date: str,
    per_query: int,
    min_works: int,
    max_authors: int,
    max_institutions: int,
    generated_at: str | None = None,
) -> dict[str, Any]:
    authors_map, institutions_map = _aggregate_works(works)
    author_candidates = [
        rec for rec in authors_map.values() if int(rec["works"]) >= int(min_works)
    ]
    author_candidates.sort(
        key=lambda rec: (
            -int(rec["score"]),
            -int(rec["works"]),
            -int(rec["cited_by_count"]),
            str(rec["name"]).casefold(),
            str(rec["openalex_id"]),
        )
    )
    selected_authors: list[dict[str, Any]] = []
    selected_names: set[str] = set()
    for rec in author_candidates:
        normalized = normalize_entity_name(rec["name"])
        if not normalized or normalized in selected_names:
            continue
        selected_names.add(normalized)
        top_institutions = [
            name for name, _count in rec["institution_counts"].most_common(5)
        ]
        selected_authors.append(
            {
                "name": rec["name"],
                "openalex_id": rec["openalex_id"],
                "aliases": _name_aliases(rec["name"]),
                "institutions": top_institutions,
                "works": int(rec["works"]),
                "cited_by_count": int(rec["cited_by_count"]),
                "score": int(rec["score"]),
                "examples": rec["examples"],
            }
        )
        if len(selected_authors) >= max_authors:
            break

    institution_candidates = list(institutions_map.values())
    institution_candidates.sort(
        key=lambda rec: (
            -int(rec["score"]),
            -int(rec["works"]),
            -int(rec["cited_by_count"]),
            str(rec["name"]).casefold(),
            str(rec["openalex_id"]),
        )
    )
    selected_institutions: list[dict[str, Any]] = []
    seen_institution_names: set[str] = set()
    for rec in institution_candidates:
        normalized = normalize_entity_name(rec["name"])
        if not normalized or normalized in seen_institution_names:
            continue
        seen_institution_names.add(normalized)
        aliases = [rec["name"]]
        if "(" in rec["name"] and rec["name"].endswith(")"):
            base = rec["name"].split("(", 1)[0].strip()
            if base:
                aliases.append(base)
        entry = {
            "name": rec["name"],
            "openalex_id": rec["openalex_id"],
            "aliases": aliases,
            "works": int(rec["works"]),
            "cited_by_count": int(rec["cited_by_count"]),
            "score": int(rec["score"]),
        }
        if isinstance(rec.get("country_code"), str):
            entry["country_code"] = rec["country_code"]
        selected_institutions.append(entry)
        if len(selected_institutions) >= max_institutions:
            break

    return {
        "schema_version": 1,
        "source": "OpenAlex Works API",
        "source_url": "https://api.openalex.org/works",
        "generator": "scripts/build_trusted_entities.py",
        "generated_at": generated_at
        or _dt.datetime.now(_dt.timezone.utc).replace(microsecond=0).isoformat(),
        "queries": list(queries),
        "selection": {
            "from_publication_date": from_date,
            "to_publication_date": to_date,
            "per_query": int(per_query),
            "min_works": int(min_works),
            "max_authors": int(max_authors),
            "max_institutions": int(max_institutions),
            "source_work_count": len(works),
            "score_formula": (
                "sum(min(cited_by_count, 500) + 50) across unique retrieved works"
            ),
        },
        "boost": {
            "per_match": 1,
            "max_boost": 1,
            "score_cap": 10,
            "min_relevance": 7,
        },
        "authors": selected_authors,
        "institutions": selected_institutions,
    }


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        default=str(Path("ai") / "trusted_entities.json"),
        help="Output JSON path",
    )
    parser.add_argument("--per-query", type=int, default=DEFAULT_PER_QUERY)
    parser.add_argument("--min-works", type=int, default=DEFAULT_MIN_WORKS)
    parser.add_argument("--max-authors", type=int, default=DEFAULT_MAX_AUTHORS)
    parser.add_argument(
        "--max-institutions", type=int, default=DEFAULT_MAX_INSTITUTIONS
    )
    parser.add_argument("--from-date", default=DEFAULT_FROM_DATE)
    parser.add_argument("--to-date", default=_dt.date.today().isoformat())
    parser.add_argument("--sleep", type=float, default=1.0)
    parser.add_argument("--timeout", type=float, default=30.0)
    parser.add_argument("--query", action="append", dest="queries", default=None)
    args = parser.parse_args(list(argv) if argv is not None else None)

    queries = tuple(args.queries) if args.queries else DEFAULT_QUERIES
    works, query_meta = fetch_works(
        queries,
        from_date=args.from_date,
        to_date=args.to_date,
        per_query=args.per_query,
        sleep_s=args.sleep,
        timeout_s=args.timeout,
    )
    snapshot = build_snapshot(
        works,
        queries=queries,
        from_date=args.from_date,
        to_date=args.to_date,
        per_query=args.per_query,
        min_works=args.min_works,
        max_authors=args.max_authors,
        max_institutions=args.max_institutions,
    )
    snapshot["query_stats"] = query_meta
    output = Path(args.output)
    if not output.is_absolute():
        output = Path(__file__).resolve().parent.parent / output
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary = output.with_suffix(output.suffix + ".tmp")
    temporary.write_text(
        json.dumps(snapshot, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    os.replace(temporary, output)
    print(
        json.dumps(
            {
                "output": str(output),
                "works": len(works),
                "authors": len(snapshot["authors"]),
                "institutions": len(snapshot["institutions"]),
                "queries": len(queries),
            },
            ensure_ascii=False,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
