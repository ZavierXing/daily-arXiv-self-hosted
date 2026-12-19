from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import pytest

from publisher.publisher import format_jsonl_record
from publisher.trusted_entities import (
    TrustedEntitiesError,
    apply_relevance_boost,
    load_trusted_entities,
    match_trusted_entities,
)


def _write_snapshot(tmp_path: Path) -> Path:
    payload = {
        "schema_version": 1,
        "authors": [
            {
                "name": "Tri Dao",
                "openalex_id": "A1",
                "aliases": ["Dao, Tri"],
                "institutions": ["Princeton University"],
            },
            {
                "name": "Ion Gabriel Stoica",
                "openalex_id": "A2",
                "aliases": ["Ion Gabriel Stoica"],
                "institutions": ["University of California, Berkeley"],
            },
            {
                "name": "Wei Wang",
                "openalex_id": "A3",
                "aliases": [],
                "institutions": [],
            },
            {
                "name": "Wei Wang",
                "openalex_id": "A4",
                "aliases": [],
                "institutions": [],
            },
            {
                "name": "Christopher Ré",
                "openalex_id": "A5",
                "aliases": [],
                "institutions": [],
            },
        ],
        "institutions": [
            {
                "name": "Princeton University",
                "openalex_id": "I1",
                "aliases": ["Princeton University"],
            }
        ],
        "boost": {
            "per_match": 1,
            "max_boost": 1,
            "score_cap": 10,
            "min_relevance": 7,
        },
    }
    path = tmp_path / "trusted.json"
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


def _row(authors: list[str], relevance: int = 9) -> dict[str, object]:
    return {
        "arxiv_id": "2605.19269",
        "version": 2,
        "title": "CODA",
        "summary": "Summary",
        "authors_json": json.dumps(authors),
        "categories_json": json.dumps(["cs.LG"]),
        "primary_category": "cs.LG",
        "abs": "https://arxiv.org/abs/2605.19269",
        "pdf": None,
        "payload_json": json.dumps(
            {
                "tldr": "T",
                "motivation": "M",
                "method": "X",
                "result": "R",
                "conclusion": "C",
                "topic": "Kernels",
                "relevance_reason": "Relevant",
                "deep": False,
                "trend_tags": [],
                "content_tags": ["KERNEL"],
            }
        ),
        "relevance": relevance,
    }


def test_trusted_entities_normalized_matching_and_ambiguity(tmp_path: Path) -> None:
    entities = load_trusted_entities(_write_snapshot(tmp_path))
    authors, institutions = match_trusted_entities(
        entities,
        ["TRI DAO", "Ion Stoica", "Wei Wang", "Christopher Re"],
    )
    assert authors == ("Christopher Ré", "Ion Gabriel Stoica", "Tri Dao")
    assert "Princeton University" in institutions
    assert "University of California, Berkeley" in institutions


def test_trusted_boost_respects_min_relevance_cap_and_affiliations(
    tmp_path: Path,
) -> None:
    path = _write_snapshot(tmp_path)
    entities = load_trusted_entities(path)

    score, fields = apply_relevance_boost(
        9,
        ["Han Guo", "Tri Dao"],
        entities=entities,
    )
    assert score == 10
    assert fields["base_relevance_score"] == 9
    assert fields["trusted_relevance_boost"] == 1
    assert fields["trusted_author_matches"] == ["Tri Dao"]
    assert "Princeton University" in fields["trusted_institution_matches"]

    low_score, low_fields = apply_relevance_boost(
        6, ["Tri Dao"], entities=entities
    )
    assert low_score == 6
    assert low_fields == {}

    capped_score, capped_fields = apply_relevance_boost(
        10, ["Tri Dao"], entities=entities
    )
    assert capped_score == 10
    assert capped_fields["base_relevance_score"] == 10
    assert capped_fields["trusted_relevance_boost"] == 1

    affiliation_score, affiliation_fields = apply_relevance_boost(
        9,
        ["Unknown Author"],
        affiliations=["Princeton University"],
        entities=entities,
    )
    assert affiliation_score == 10
    assert affiliation_fields["trusted_author_matches"] == []
    assert affiliation_fields["trusted_institution_matches"] == [
        "Princeton University"
    ]


def test_publisher_format_applies_trusted_boost_and_keeps_provenance(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = _write_snapshot(tmp_path)
    monkeypatch.setenv("TRUSTED_ENTITIES_PATH", str(path))
    boosted = format_jsonl_record(_row(["Han Guo", "Tri Dao"]))
    assert boosted["relevance_score"] == 10
    assert boosted["base_relevance_score"] == 9
    assert boosted["trusted_relevance_boost"] == 1
    assert boosted["trusted_author_matches"] == ["Tri Dao"]

    unboosted = format_jsonl_record(_row(["Alice Researcher"]))
    assert unboosted["relevance_score"] == 9
    assert "base_relevance_score" not in unboosted
    assert "trusted_author_matches" not in unboosted


def test_repository_snapshot_boosts_coda() -> None:
    entities = load_trusted_entities()
    score, fields = apply_relevance_boost(
        9,
        [
            "Han Guo",
            "Jack Zhang",
            "Arjun Menon",
            "Driss Guessous",
            "Vijay Thakkar",
            "Yoon Kim",
            "Tri Dao",
        ],
        entities=entities,
    )
    assert score == 10
    assert "Tri Dao" in fields["trusted_author_matches"]


def test_malformed_trusted_snapshot_fails_closed(tmp_path: Path) -> None:
    path = tmp_path / "bad.json"
    path.write_text("{not json", encoding="utf-8")
    with pytest.raises(TrustedEntitiesError):
        load_trusted_entities(path)

    missing = tmp_path / "missing.json"
    with pytest.raises(TrustedEntitiesError):
        load_trusted_entities(missing)

    path.write_text(json.dumps({"schema_version": 2}), encoding="utf-8")
    with pytest.raises(TrustedEntitiesError):
        load_trusted_entities(path)


def test_build_snapshot_is_deterministic_from_openalex_works() -> None:
    script_path = Path(__file__).resolve().parent.parent / "scripts" / "build_trusted_entities.py"
    spec = importlib.util.spec_from_file_location("build_trusted_entities", script_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    works = {
        "https://openalex.org/W1": {
            "id": "https://openalex.org/W1",
            "display_name": "Work One",
            "publication_year": 2024,
            "cited_by_count": 100,
            "authorships": [
                {
                    "author": {"id": "https://openalex.org/A10", "display_name": "Alice Author"},
                    "institutions": [
                        {"id": "https://openalex.org/I1", "display_name": "Example University"}
                    ],
                },
                {
                    "author": {"id": "https://openalex.org/A11", "display_name": "Bob Same"},
                    "institutions": [],
                },
            ],
        },
        "https://openalex.org/W2": {
            "id": "https://openalex.org/W2",
            "display_name": "Work Two",
            "publication_year": 2025,
            "cited_by_count": 50,
            "authorships": [
                {
                    "author": {"id": "https://openalex.org/A10", "display_name": "Alice Author"},
                    "institutions": [
                        {"id": "https://openalex.org/I1", "display_name": "Example University"}
                    ],
                },
                {
                    "author": {"id": "https://openalex.org/A12", "display_name": "Bob Same"},
                    "institutions": [],
                },
                {
                    "author": {"id": "https://openalex.org/A13", "display_name": "Only Once"},
                    "institutions": [],
                },
            ],
        },
    }
    snapshot = module.build_snapshot(
        works,
        queries=['"example"'],
        from_date="2020-01-01",
        to_date="2026-12-18",
        per_query=30,
        min_works=2,
        max_authors=10,
        max_institutions=10,
        generated_at="2026-12-18T00:00:00+00:00",
    )
    assert snapshot["schema_version"] == 1
    assert [a["name"] for a in snapshot["authors"]] == ["Alice Author"]
    assert snapshot["authors"][0]["works"] == 2
    assert snapshot["authors"][0]["score"] == 250
    assert snapshot["institutions"][0]["name"] == "Example University"
    assert snapshot["selection"]["source_work_count"] == 2
