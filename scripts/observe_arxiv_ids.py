"""Poll export.arxiv.org serially and retain raw Atom XML + JSON sidecars for category monitoring."""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from storage.schema import parse_arxiv_id_version  # noqa: E402

MIN_DELAY_SECONDS = 3.5
ATOM_NS = {"a": "http://www.w3.org/2005/Atom", "arxiv": "http://arxiv.org/schemas/atom"}


def _parse_atom_entries(raw_xml: bytes) -> list[dict[str, Any]]:
    root = ET.fromstring(raw_xml)
    entries: list[dict[str, Any]] = []
    for elem in root.findall("a:entry", ATOM_NS):
        raw_id = (elem.findtext("a:id", "", ATOM_NS) or "").strip()
        base_id, version, _ = parse_arxiv_id_version(raw_id)
        published = (elem.findtext("a:published", "", ATOM_NS) or "").strip()
        updated = (elem.findtext("a:updated", "", ATOM_NS) or "").strip()
        pri_el = elem.find("arxiv:primary_category", ATOM_NS)
        primary_cat = pri_el.attrib.get("term", "").strip() if pri_el is not None else ""
        cats = [
            c.attrib.get("term", "").strip()
            for c in elem.findall("a:category", ATOM_NS)
            if c.attrib.get("term", "").strip()
        ]
        if primary_cat and primary_cat not in cats:
            cats = [primary_cat] + cats
        entries.append(
            {
                "arxiv_id": base_id,
                "version": version,
                "raw_id": raw_id,
                "published": published,
                "updated": updated,
                "primary_category": primary_cat,
                "categories": cats,
            }
        )
    return entries


def _fetch_url(url: str, *, timeout: float = 45.0) -> bytes:
    req = urllib.request.Request(
        url,
        headers={"User-Agent": "daily-arxiv-self-hosted-monitor/1.0"},
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.read()


def observe_ids(
    base_ids: list[str],
    *,
    out_dir: Path,
    delay_seconds: float = MIN_DELAY_SECONDS,
    batch_size: int = 20,
    fetch_fn: Any = None,
) -> dict[str, Any]:
    if not base_ids:
        raise ValueError("At least one base arXiv ID is required")
    eff_delay = max(MIN_DELAY_SECONDS, float(delay_seconds))
    out_dir.mkdir(parents=True, exist_ok=True)
    fetcher = fetch_fn or _fetch_url

    # Load previous observations by arxiv_id to detect newly gained categories
    prior_by_id: dict[str, list[str]] = {}
    for sidecar in sorted(out_dir.glob("*.json")):
        try:
            prev = json.loads(sidecar.read_text(encoding="utf-8"))
        except Exception:
            continue
        for item in prev.get("entries", []):
            aid = item.get("arxiv_id")
            if aid:
                prior_by_id[aid] = list(item.get("categories") or [])

    written_files: list[dict[str, str]] = []
    diffs: list[dict[str, Any]] = []
    cleaned_ids = [parse_arxiv_id_version(i)[0] for i in base_ids if str(i).strip()]

    for batch_idx in range(0, len(cleaned_ids), max(1, batch_size)):
        if batch_idx > 0:
            time.sleep(eff_delay)
        chunk = cleaned_ids[batch_idx : batch_idx + max(1, batch_size)]
        qs = urllib.parse.urlencode(
            {"id_list": ",".join(chunk), "start": 0, "max_results": len(chunk)}
        )
        url = f"https://export.arxiv.org/api/query?{qs}"
        now_dt = datetime.now(timezone.utc)
        raw_xml = fetcher(url)
        entries = _parse_atom_entries(raw_xml)

        stamp = now_dt.strftime("%Y%m%dT%H%M%SZ")
        base_stem = f"obs-{stamp}-b{batch_idx // max(1, batch_size)}"
        stem = base_stem
        seq = 1
        while (out_dir / f"{stem}.json").exists() or (out_dir / f"{stem}.atom.xml").exists():
            stem = f"{base_stem}-{seq}"
            seq += 1
        xml_path = out_dir / f"{stem}.atom.xml"
        json_path = out_dir / f"{stem}.json"
        xml_path.write_bytes(raw_xml)

        payload = {
            "observed_at_utc": now_dt.isoformat(),
            "url": url,
            "requested_ids": chunk,
            "entries": entries,
        }
        json_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        written_files.append({"xml": str(xml_path), "json": str(json_path)})

        for entry in entries:
            aid = entry["arxiv_id"]
            prev_cats = prior_by_id.get(aid)
            cur_cats = entry["categories"]
            if prev_cats is not None and set(cur_cats) != set(prev_cats):
                diffs.append(
                    {
                        "arxiv_id": aid,
                        "version": entry["version"],
                        "updated": entry["updated"],
                        "previous_categories": prev_cats,
                        "current_categories": cur_cats,
                        "gained_categories": sorted(set(cur_cats) - set(prev_cats)),
                        "sidecar": str(json_path),
                    }
                )

    return {
        "observed_ids": len(cleaned_ids),
        "batches": len(written_files),
        "files": written_files,
        "category_diffs": diffs,
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Observe live arXiv Atom records for category changes")
    ap.add_argument("--ids", required=True, help="Comma-separated base arXiv IDs")
    ap.add_argument("--out-dir", required=True, help="Untracked output directory for Atom + JSON sidecars")
    ap.add_argument("--delay", type=float, default=MIN_DELAY_SECONDS, help="Minimum delay >= 3.5s between HTTP calls")
    ap.add_argument("--batch-size", type=int, default=20, help="IDs per id_list query")
    args = ap.parse_args(argv)

    ids = [part.strip() for part in args.ids.split(",") if part.strip()]
    summary = observe_ids(
        ids,
        out_dir=Path(args.out_dir),
        delay_seconds=args.delay,
        batch_size=args.batch_size,
    )
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
