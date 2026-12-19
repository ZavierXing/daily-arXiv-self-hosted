from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest

from quality.registry import (
    ALIAS_MATCH_EXACT,
    ALIAS_MATCH_UNIQUE,
    ALIAS_STATUS_AMBIGUOUS,
    ALIAS_STATUS_RESOLVED,
    ALIAS_STATUS_UNRESOLVED,
    AuthorRecord,
    KIND_AUTHORS,
    KIND_LABS,
    KIND_ORGANIZATIONS,
    KIND_PROJECTS,
    MAX_ALIAS_LENGTH,
    MAX_ALIASES_PER_ENTITY,
    MAX_JSON_FILE_BYTES,
    REGISTRY_ENTITY_KINDS,
    REGISTRY_SCHEMA_VERSION,
    RegistryBundle,
    RegistryFormatError,
    RegistryValidationError,
    RegistryVersionError,
    create_registry_bundle,
    load_registry_bundle,
    normalize_registry_alias,
    parse_registry_bundle,
    write_registry_bundle,
)

FIXTURE_DIR = Path(__file__).resolve().parent / "fixtures" / "registry_v1"


def _docs() -> dict[str, dict]:
    return load_registry_bundle(FIXTURE_DIR).to_documents()


def _record(
    kind_doc: dict, collection_key: str, id_field: str, entity_id: str
) -> dict:
    for record in kind_doc[collection_key]:
        if record[id_field] == entity_id:
            return record
    raise AssertionError(f"missing test fixture record {entity_id}")


def _write_docs(directory: Path, docs: dict[str, dict]) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    for name, document in docs.items():
        filename = "manifest.json" if name == "manifest" else f"{name}.json"
        (directory / filename).write_text(
            json.dumps(document, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )


def _assert_validation_error(docs: dict, code: str) -> None:
    with pytest.raises(RegistryValidationError) as exc_info:
        parse_registry_bundle(docs)
    assert exc_info.value.code == code


def _single_entity_bundle(kind: str, name: str, aliases: list[str]):
    common = {
        "name": name,
        "aliases": aliases,
        "provenance": ["reviewed_seed"],
        "confidence": 0.5,
        "updated_at": "2026-12-19",
    }
    organizations = []
    authors = []
    labs = []
    projects = []
    if kind == KIND_ORGANIZATIONS:
        organizations.append(
            {"openalex_id": "I1", "type": "company", **common}
        )
    elif kind == KIND_AUTHORS:
        authors.append(
            {"openalex_id": "A1", "tier": "B", **common}
        )
    elif kind == KIND_LABS:
        organizations.append(
            {
                "openalex_id": "I1",
                "name": "Example Organization",
                "aliases": [],
                "type": "company",
                "provenance": ["reviewed_seed"],
                "confidence": 0.5,
                "updated_at": "2026-12-19",
            }
        )
        labs.append(
            {"id": "lab1", "organization_id": "I1", **common}
        )
    else:
        projects.append(
            {
                "project_id": "project1",
                "repo": "example/project",
                "core_contributors": [],
                **common,
            }
        )
    return create_registry_bundle(
        authors=authors,
        organizations=organizations,
        labs=labs,
        projects=projects,
        sources=["reviewed_seed"],
        generated_at="2026-12-19",
    )


def _encode_document(document: dict) -> bytes:
    return (
        json.dumps(
            document,
            ensure_ascii=False,
            allow_nan=False,
            sort_keys=True,
            indent=2,
        )
        + "\n"
    ).encode("utf-8")


def _canonical_authors_document(raw_authors: list[dict]) -> dict:
    records = []
    for raw in raw_authors:
        aliases = sorted(
            set(raw["aliases"]) | {normalize_registry_alias(raw["name"])}
        )
        records.append(
            {
                "aliases": aliases,
                "confidence": float(raw["confidence"]),
                "github_login": raw.get("github_login"),
                "lab_ids": sorted(set(raw.get("lab_ids", []))),
                "name": raw["name"],
                "openalex_id": raw["openalex_id"],
                "organization_ids": sorted(
                    set(raw.get("organization_ids", []))
                ),
                "provenance": sorted(set(raw["provenance"])),
                "project_ids": sorted(set(raw.get("project_ids", []))),
                "tier": raw["tier"],
                "updated_at": raw["updated_at"],
            }
        )
    return {
        "schema_version": REGISTRY_SCHEMA_VERSION,
        "ambiguous_aliases": [],
        "authors": records,
    }


def _authors_bundle_at_size(
    target_size: int, *, multibyte: bool = False
) -> tuple:
    if target_size > 1_000_000:
        author_count = 1006
        padding = 45
    else:
        author_count = 1
        padding = 0
    alias_count = 60
    raw_authors = []
    for index in range(author_count):
        name = f"Person {index}"
        if multibyte and index == author_count - 1:
            name = f"Person é {index}"
        raw_authors.append(
            {
                "openalex_id": f"A{index + 1}",
                "name": name,
                "aliases": [
                    f"x{index} {alias_index}" + "a" * padding
                    for alias_index in range(alias_count)
                ],
                "organization_ids": [],
                "lab_ids": [],
                "project_ids": [],
                "tier": "B",
                "provenance": ["p"],
                "confidence": 0.5,
                "updated_at": "2026-12-19",
            }
        )
    expected_document = _canonical_authors_document(raw_authors)
    current_size = len(_encode_document(expected_document))
    delta = target_size - current_size
    assert 0 <= delta
    last_aliases = raw_authors[-1]["aliases"]
    remaining = delta
    for index, alias in enumerate(last_aliases):
        if remaining == 0:
            break
        room = MAX_ALIAS_LENGTH - len(alias)
        if room <= 0:
            continue
        added = min(room, remaining)
        last_aliases[index] = alias + "a" * added
        remaining -= added
    assert remaining == 0
    bundle = create_registry_bundle(
        authors=raw_authors,
        organizations=[],
        labs=[],
        projects=[],
        sources=["reviewed_seed"],
        generated_at="2026-12-19",
    )
    payload = _encode_document(bundle.to_documents()[KIND_AUTHORS])
    assert len(payload) == target_size
    return bundle, payload


def test_reviewed_seed_loads_with_linked_records_and_manifest() -> None:
    bundle = load_registry_bundle(FIXTURE_DIR)

    assert bundle.schema_version == REGISTRY_SCHEMA_VERSION
    assert bundle.snapshot_id.startswith("sha256:")
    assert len(bundle.snapshot_id) == len("sha256:") + 64
    assert bundle.generated_at == "2026-12-19"
    assert bundle.sources == ("openalex", "reviewed_seed")
    assert bundle.entity_ids(KIND_AUTHORS) == (
        "A1001",
        "A1002",
        "A1003",
        "A1004",
    )
    assert bundle.entity_ids(KIND_ORGANIZATIONS) == ("I1001", "I1002", "I1003")
    assert bundle.entity_ids(KIND_LABS) == ("flash-attention-lab",)
    assert bundle.entity_ids(KIND_PROJECTS) == ("flash-attention",)

    author = bundle.get_author("A1001")
    assert author is not None
    assert author.name == "Tri Dao"
    assert author.tier == "A"
    assert author.github_login == "tri-dao"
    assert "tri dao" in author.aliases
    assert "dao tri" in author.aliases
    assert author.organization_ids == ("I1002", "I1003")
    assert author.lab_ids == ("flash-attention-lab",)
    assert author.project_ids == ("flash-attention",)

    organization = bundle.get_organization("I1001")
    assert organization is not None
    assert organization.organization_type == "company"
    assert "nvidia corporation" in organization.aliases

    lab = bundle.get_lab("flash-attention-lab")
    assert lab is not None
    assert lab.organization_id == "I1002"
    assert lab.leader_ids == ("A1001",)
    assert lab.member_ids == ("A1001",)

    project = bundle.get_project("flash-attention")
    assert project is not None
    assert project.repo == "Dao-AILab/flash-attention"
    assert project.urls == ("https://github.com/Dao-AILab/flash-attention",)
    assert project.organization_id == "I1002"
    assert len(project.core_contributors) == 1
    contributor = project.core_contributors[0]
    assert contributor.author_id == "A1001"
    assert contributor.role == "maintainer"
    assert contributor.evidence == "github_maintainer"

    declarations = bundle.ambiguous_declarations(KIND_AUTHORS)
    assert len(declarations) == 1
    assert declarations[0].alias == "wei ming chen"
    assert declarations[0].target_ids == ("A1002", "A1003")
    assert declarations[0].provenance == (
        "openalex_author_search",
        "reviewed_seed",
    )

    documents = bundle.to_documents()
    assert documents["manifest"]["snapshot_id"] == bundle.snapshot_id
    assert documents["manifest"]["counts"] == {
        "authors": 4,
        "organizations": 3,
        "labs": 1,
        "projects": 1,
    }


def test_alias_normalization_and_exact_evidence_disambiguation() -> None:
    assert normalize_registry_alias("  Christopher Ré  ") == "christopher re"
    assert normalize_registry_alias("TRI--DAO") == "tri dao"
    assert normalize_registry_alias("Wei-Ming,  Chen") == "wei ming chen"
    assert normalize_registry_alias("Ｗｅｉ　Ｃｈｅｎ") == "wei chen"
    assert normalize_registry_alias("   ---   ") == ""
    assert normalize_registry_alias(42) == ""

    bundle = load_registry_bundle(FIXTURE_DIR)

    unique = bundle.resolve_alias(KIND_AUTHORS, "  TRI DAO ")
    assert unique.status == ALIAS_STATUS_RESOLVED
    assert unique.entity_ids == ("A1001",)
    assert unique.declared_ambiguous is False
    assert unique.matched_via == ALIAS_MATCH_UNIQUE

    ambiguous = bundle.resolve_alias(KIND_AUTHORS, "WEI-MING CHEN")
    assert ambiguous.status == ALIAS_STATUS_AMBIGUOUS
    assert ambiguous.entity_ids == ("A1002", "A1003")
    assert ambiguous.declared_ambiguous is True

    resolved = bundle.resolve_alias(
        KIND_AUTHORS, "Wei Ming Chen", exact_ids=["A1003", "A9999"]
    )
    assert resolved.status == ALIAS_STATUS_RESOLVED
    assert resolved.entity_ids == ("A1003",)
    assert resolved.declared_ambiguous is True
    assert resolved.matched_via == ALIAS_MATCH_EXACT

    both = bundle.resolve_alias(
        KIND_AUTHORS, "Wei Ming Chen", exact_ids=["A1002", "A1003"]
    )
    assert both.status == ALIAS_STATUS_AMBIGUOUS
    assert both.entity_ids == ("A1002", "A1003")

    unmatched = bundle.resolve_alias(
        KIND_AUTHORS, "Wei Ming Chen", exact_ids=["A9999"]
    )
    assert unmatched.status == ALIAS_STATUS_UNRESOLVED
    assert unmatched.entity_ids == ()
    assert unmatched.declared_ambiguous is True

    missing = bundle.resolve_alias(KIND_AUTHORS, "Nobody Here")
    assert missing.status == ALIAS_STATUS_UNRESOLVED
    assert missing.entity_ids == ()

    empty = bundle.resolve_alias(KIND_AUTHORS, "---")
    assert empty.status == ALIAS_STATUS_UNRESOLVED

    with pytest.raises(RegistryValidationError) as exc_info:
        bundle.resolve_alias("institutions", "NVIDIA")
    assert exc_info.value.code == "invalid_field"


def test_canonical_snapshot_id_is_order_and_normalization_stable(
    tmp_path: Path,
) -> None:
    bundle = load_registry_bundle(FIXTURE_DIR)
    docs = bundle.to_documents()

    shuffled = copy.deepcopy(docs)
    shuffled["authors"]["authors"].reverse()
    shuffled["organizations"]["organizations"].reverse()
    for record in shuffled["authors"]["authors"]:
        record["aliases"].reverse()
        record["provenance"].reverse()
    shuffled["authors"]["ambiguous_aliases"].reverse()
    first_author = shuffled["authors"]["authors"][-1]
    assert first_author["openalex_id"] == "A1001"
    first_author["aliases"] = [
        "  DAO,   Tri  " if alias == "dao tri" else alias
        for alias in first_author["aliases"]
    ]
    shuffled["labs"]["labs"][0]["focus"].reverse()
    shuffled["manifest"]["generated_at"] = "2026-12-20"

    rebuilt = parse_registry_bundle(shuffled)
    assert rebuilt.snapshot_id == bundle.snapshot_id
    assert rebuilt.generated_at == "2026-12-20"

    created = create_registry_bundle(
        authors=docs["authors"]["authors"],
        organizations=docs["organizations"]["organizations"],
        labs=docs["labs"]["labs"],
        projects=docs["projects"]["projects"],
        sources=docs["manifest"]["sources"],
        generated_at=docs["manifest"]["generated_at"],
        ambiguous_aliases={
            KIND_AUTHORS: docs["authors"]["ambiguous_aliases"],
        },
    )
    assert created.snapshot_id == bundle.snapshot_id

    first = tmp_path / "bundle-a"
    second = tmp_path / "bundle-b"
    write_registry_bundle(first, bundle)
    write_registry_bundle(second, parse_registry_bundle(docs))
    for filename in (
        "manifest.json",
        "authors.json",
        "organizations.json",
        "labs.json",
        "projects.json",
    ):
        assert (first / filename).read_bytes() == (second / filename).read_bytes()
    reloaded = load_registry_bundle(first)
    assert reloaded.snapshot_id == bundle.snapshot_id
    assert reloaded.resolve_alias(KIND_AUTHORS, "Tri Dao").entity_ids == ("A1001",)


def test_declared_external_ambiguous_alias_without_entity_alias_is_retained() -> None:
    docs = _docs()
    docs["authors"]["ambiguous_aliases"].append(
        {
            "alias": "Shared Alias",
            "targets": ["A1001", "A1004"],
            "provenance": ["reviewed_seed"],
        }
    )
    bundle = create_registry_bundle(
        authors=docs[KIND_AUTHORS]["authors"],
        organizations=docs[KIND_ORGANIZATIONS]["organizations"],
        labs=docs[KIND_LABS]["labs"],
        projects=docs[KIND_PROJECTS]["projects"],
        sources=docs["manifest"]["sources"],
        generated_at=docs["manifest"]["generated_at"],
        ambiguous_aliases={
            KIND_AUTHORS: docs[KIND_AUTHORS]["ambiguous_aliases"],
        },
    )
    resolution = bundle.resolve_alias(KIND_AUTHORS, "shared-alias")
    assert resolution.status == ALIAS_STATUS_AMBIGUOUS
    assert resolution.entity_ids == ("A1001", "A1004")
    assert resolution.declared_ambiguous is True
    exact = bundle.resolve_alias(
        KIND_AUTHORS, "Shared Alias", exact_ids=["A1004"]
    )
    assert exact.status == ALIAS_STATUS_RESOLVED
    assert exact.entity_ids == ("A1004",)
    assert exact.matched_via == ALIAS_MATCH_EXACT


def test_unsupported_and_invalid_schema_versions_are_distinct() -> None:
    for document_name in (
        "manifest",
        KIND_AUTHORS,
        KIND_ORGANIZATIONS,
        KIND_LABS,
        KIND_PROJECTS,
    ):
        docs = _docs()
        docs[document_name]["schema_version"] = 2
        with pytest.raises(RegistryVersionError) as exc_info:
            parse_registry_bundle(docs)
        assert exc_info.value.code == "unsupported_schema_version"
        assert exc_info.value.path == f"{document_name}.schema_version"
        assert not isinstance(exc_info.value, RegistryValidationError)

    for bad_version in ("1", True, None, 1.0):
        docs = _docs()
        docs[KIND_AUTHORS]["schema_version"] = bad_version
        _assert_validation_error(docs, "invalid_schema_version")

    docs = _docs()
    del docs[KIND_LABS]["schema_version"]
    _assert_validation_error(docs, "invalid_schema_version")


def test_declared_ambiguous_aliases_require_multiple_targets_and_provenance() -> None:
    docs = _docs()
    docs["authors"]["ambiguous_aliases"][0]["targets"] = ["A1002"]
    _assert_validation_error(docs, "invalid_ambiguous_alias")

    docs = _docs()
    docs["authors"]["ambiguous_aliases"][0]["targets"] = ["A1002", "A1002"]
    _assert_validation_error(docs, "invalid_ambiguous_alias")

    docs = _docs()
    del docs["authors"]["ambiguous_aliases"][0]["provenance"]
    _assert_validation_error(docs, "missing_provenance")

    docs = _docs()
    docs["authors"]["ambiguous_aliases"][0]["provenance"] = []
    _assert_validation_error(docs, "missing_provenance")

    docs = _docs()
    docs["authors"]["ambiguous_aliases"][0]["targets"] = ["A1002", "A9999"]
    _assert_validation_error(docs, "missing_reference")

    docs = _docs()
    docs["authors"]["ambiguous_aliases"].append(
        copy.deepcopy(docs["authors"]["ambiguous_aliases"][0])
    )
    _assert_validation_error(docs, "invalid_ambiguous_alias")

    docs = _docs()
    docs["authors"]["ambiguous_aliases"][0]["alias"] = "---"
    _assert_validation_error(docs, "invalid_alias")


def test_duplicate_ids_and_undeclared_alias_conflicts_rejected() -> None:
    cases = [
        (KIND_AUTHORS, "authors"),
        (KIND_ORGANIZATIONS, "organizations"),
        (KIND_LABS, "labs"),
        (KIND_PROJECTS, "projects"),
    ]
    for kind, collection_key in cases:
        docs = _docs()
        records = docs[kind][collection_key]
        records.append(copy.deepcopy(records[0]))
        _assert_validation_error(docs, "duplicate_id")

    docs = _docs()
    docs["authors"]["ambiguous_aliases"] = []
    _assert_validation_error(docs, "alias_conflict")

    docs = _docs()
    docs["authors"]["authors"][-1]["aliases"].append("Tri Dao")
    _assert_validation_error(docs, "alias_conflict")

    docs = _docs()
    _record(docs[KIND_AUTHORS], "authors", "openalex_id", "A1004")[
        "aliases"
    ].append("Wei Ming Chen")
    _assert_validation_error(docs, "alias_conflict")

    docs = _docs()
    _record(docs[KIND_AUTHORS], "authors", "openalex_id", "A1001")[
        "aliases"
    ].append("Wei Ming Chen")
    _assert_validation_error(docs, "alias_conflict")

    docs = _docs()
    docs["authors"]["ambiguous_aliases"].append(
        {
            "alias": "Dao, Tri",
            "targets": ["A1002", "A1003"],
            "provenance": ["reviewed_seed"],
        }
    )
    _assert_validation_error(docs, "alias_conflict")


def test_invalid_entity_fields_references_and_bounds_rejected() -> None:
    def author(docs: dict, entity_id: str = "A1001") -> dict:
        return _record(docs[KIND_AUTHORS], "authors", "openalex_id", entity_id)

    def organization(docs: dict, entity_id: str = "I1001") -> dict:
        return _record(
            docs[KIND_ORGANIZATIONS], "organizations", "openalex_id", entity_id
        )

    def lab(docs: dict) -> dict:
        return docs[KIND_LABS]["labs"][0]

    def project(docs: dict) -> dict:
        return docs[KIND_PROJECTS]["projects"][0]

    mutations = [
        (
            "missing_author_organization_ref",
            lambda d: author(d).__setitem__("organization_ids", ["I9999"]),
            "missing_reference",
        ),
        (
            "missing_author_lab_ref",
            lambda d: author(d).__setitem__("lab_ids", ["missing-lab"]),
            "missing_reference",
        ),
        (
            "missing_author_project_ref",
            lambda d: author(d).__setitem__("project_ids", ["missing-project"]),
            "missing_reference",
        ),
        (
            "missing_lab_organization_ref",
            lambda d: lab(d).__setitem__("organization_id", "I9999"),
            "missing_reference",
        ),
        (
            "missing_lab_leader_ref",
            lambda d: lab(d).__setitem__("leader_ids", ["A9999"]),
            "missing_reference",
        ),
        (
            "missing_lab_member_ref",
            lambda d: lab(d).__setitem__("member_ids", ["A9999"]),
            "missing_reference",
        ),
        (
            "missing_project_organization_ref",
            lambda d: project(d).__setitem__("organization_id", "I9999"),
            "missing_reference",
        ),
        (
            "missing_project_contributor_ref",
            lambda d: project(d)["core_contributors"][0].__setitem__(
                "author_id", "A9999"
            ),
            "missing_reference",
        ),
        (
            "invalid_author_tier",
            lambda d: author(d).__setitem__("tier", "C"),
            "invalid_field",
        ),
        (
            "invalid_organization_type",
            lambda d: organization(d).__setitem__("type", "government"),
            "invalid_field",
        ),
        (
            "invalid_contributor_role",
            lambda d: project(d)["core_contributors"][0].__setitem__(
                "role", "owner"
            ),
            "invalid_field",
        ),
        (
            "missing_contributor_evidence",
            lambda d: project(d)["core_contributors"][0].pop("evidence"),
            "missing_field",
        ),
        (
            "missing_aliases",
            lambda d: author(d).pop("aliases"),
            "missing_field",
        ),
        (
            "missing_author_provenance",
            lambda d: author(d).pop("provenance"),
            "missing_provenance",
        ),
        (
            "empty_organization_provenance",
            lambda d: organization(d).__setitem__("provenance", []),
            "missing_provenance",
        ),
        (
            "missing_confidence",
            lambda d: author(d).pop("confidence"),
            "missing_field",
        ),
        (
            "confidence_out_of_range",
            lambda d: author(d).__setitem__("confidence", 1.2),
            "invalid_field",
        ),
        (
            "confidence_boolean",
            lambda d: author(d).__setitem__("confidence", True),
            "invalid_field",
        ),
        (
            "confidence_non_finite",
            lambda d: author(d).__setitem__("confidence", float("nan")),
            "invalid_field",
        ),
        (
            "confidence_huge_integer",
            lambda d: author(d).__setitem__("confidence", 10**400),
            "invalid_field",
        ),
        (
            "surrogate_name",
            lambda d: author(d).__setitem__("name", "Tri \ud800 Dao"),
            "invalid_field",
        ),
        (
            "surrogate_alias",
            lambda d: author(d)["aliases"].append("dao\ud800tri"),
            "invalid_field",
        ),
        (
            "surrogate_provenance",
            lambda d: author(d)["provenance"].append("source\ud800"),
            "invalid_field",
        ),
        (
            "surrogate_url",
            lambda d: project(d)["urls"].append("https://example.invalid/\ud800"),
            "invalid_field",
        ),
        (
            "expanded_alias_length",
            lambda d: author(d)["aliases"].append("ß" * 200),
            "invalid_alias",
        ),
        (
            "expanded_name_alias_length",
            lambda d: author(d).__setitem__("name", "a" * 300),
            "invalid_alias",
        ),
        (
            "missing_updated_at",
            lambda d: author(d).pop("updated_at"),
            "missing_field",
        ),
        (
            "invalid_calendar_date",
            lambda d: author(d).__setitem__("updated_at", "2026-02-30"),
            "invalid_field",
        ),
        (
            "invalid_date_shape",
            lambda d: author(d).__setitem__("updated_at", "2026-12-1"),
            "invalid_field",
        ),
        (
            "invalid_alias_empty_normalization",
            lambda d: author(d)["aliases"].append("---"),
            "invalid_alias",
        ),
        (
            "invalid_alias_type",
            lambda d: author(d)["aliases"].append(5),
            "invalid_field",
        ),
        (
            "too_many_aliases",
            lambda d: author(d).__setitem__(
                "aliases", [f"alias {index}" for index in range(65)]
            ),
            "too_many_entries",
        ),
        (
            "invalid_author_openalex_id",
            lambda d: author(d).__setitem__("openalex_id", "A-bad"),
            "invalid_field",
        ),
        (
            "invalid_organization_openalex_id",
            lambda d: organization(d).__setitem__("openalex_id", "X123"),
            "invalid_field",
        ),
        (
            "invalid_lab_id",
            lambda d: lab(d).__setitem__("id", "Bad Lab"),
            "invalid_field",
        ),
        (
            "invalid_project_repo",
            lambda d: project(d).__setitem__("repo", "not-a-repo"),
            "invalid_field",
        ),
        (
            "invalid_project_url_scheme",
            lambda d: project(d).__setitem__(
                "urls", ["ftp://example.invalid/repo"]
            ),
            "invalid_field",
        ),
        (
            "invalid_github_login",
            lambda d: author(d).__setitem__("github_login", "-bad"),
            "invalid_field",
        ),
        (
            "unexpected_field",
            lambda d: author(d).__setitem__("surprise", True),
            "invalid_field",
        ),
        (
            "empty_author_name",
            lambda d: author(d).__setitem__("name", "   "),
            "invalid_field",
        ),
        (
            "punctuation_only_name",
            lambda d: author(d).__setitem__("name", "---"),
            "invalid_alias",
        ),
    ]
    for name, mutate, expected_code in mutations:
        docs = _docs()
        mutate(docs)
        try:
            _assert_validation_error(docs, expected_code)
        except AssertionError as exc:
            raise AssertionError(f"case {name} failed: {exc}") from exc


def test_manifest_snapshot_and_count_mismatches_rejected() -> None:
    docs = _docs()
    docs["manifest"]["snapshot_id"] = "sha256:" + "a" * 64
    _assert_validation_error(docs, "snapshot_id_mismatch")

    docs = _docs()
    docs["manifest"]["counts"]["authors"] = 99
    _assert_validation_error(docs, "manifest_count_mismatch")

    docs = _docs()
    docs["manifest"]["snapshot_id"] = "sha256:abc"
    _assert_validation_error(docs, "invalid_manifest")

    docs = _docs()
    docs["manifest"]["generated_at"] = "2026-02-30"
    _assert_validation_error(docs, "invalid_manifest")

    docs = _docs()
    docs["manifest"]["sources"] = []
    _assert_validation_error(docs, "invalid_manifest")

    docs = _docs()
    docs["manifest"]["sources"] = [f"source-{index}" for index in range(65)]
    _assert_validation_error(docs, "invalid_manifest")

    docs = _docs()
    docs["manifest"]["sources"] = ["valid", 5]
    _assert_validation_error(docs, "invalid_manifest")

    docs = _docs()
    del docs["manifest"]["counts"]["projects"]
    _assert_validation_error(docs, "invalid_manifest")

    docs = _docs()
    docs["manifest"]["counts"]["authors"] = True
    _assert_validation_error(docs, "invalid_manifest")

    docs = _docs()
    docs["manifest"]["unexpected"] = "x"
    _assert_validation_error(docs, "invalid_field")


def test_empty_bundle_missing_document_and_bypass_rejected() -> None:
    docs = _docs()
    docs[KIND_AUTHORS]["authors"] = []
    docs[KIND_ORGANIZATIONS]["organizations"] = []
    docs[KIND_LABS]["labs"] = []
    docs[KIND_PROJECTS]["projects"] = []
    docs["authors"]["ambiguous_aliases"] = []
    _assert_validation_error(docs, "empty_bundle")

    docs = _docs()
    del docs[KIND_PROJECTS]
    with pytest.raises(RegistryFormatError) as exc_info:
        parse_registry_bundle(docs)
    assert exc_info.value.code == "missing_document"

    docs = _docs()
    docs["extra"] = {"schema_version": 1}
    with pytest.raises(RegistryFormatError) as exc_info:
        parse_registry_bundle(docs)
    assert exc_info.value.code == "invalid_root"

    docs = _docs()
    docs[KIND_AUTHORS] = []
    with pytest.raises(RegistryFormatError) as exc_info:
        parse_registry_bundle(docs)
    assert exc_info.value.code == "invalid_root"

    docs = _docs()
    docs["manifest"]["snapshot_id"] = "sha256:" + "b" * 64
    _assert_validation_error(docs, "snapshot_id_mismatch")


def test_loading_fails_closed_for_missing_malformed_and_oversized_files(
    tmp_path: Path,
) -> None:
    missing_dir = tmp_path / "missing"
    with pytest.raises(RegistryFormatError) as exc_info:
        load_registry_bundle(missing_dir)
    assert exc_info.value.code == "missing_file"

    file_path = tmp_path / "bundle-file"
    file_path.write_text("{}", encoding="utf-8")
    with pytest.raises(RegistryFormatError) as exc_info:
        load_registry_bundle(file_path)
    assert exc_info.value.code == "missing_file"

    docs = _docs()
    without_manifest = tmp_path / "without-manifest"
    _write_docs(without_manifest, {key: docs[key] for key in docs if key != "manifest"})
    with pytest.raises(RegistryFormatError) as exc_info:
        load_registry_bundle(without_manifest)
    assert exc_info.value.code == "missing_file"

    malformed = tmp_path / "malformed"
    _write_docs(malformed, docs)
    (malformed / "authors.json").write_text("{not json", encoding="utf-8")
    with pytest.raises(RegistryFormatError) as exc_info:
        load_registry_bundle(malformed)
    assert exc_info.value.code == "invalid_json"

    duplicate_key = tmp_path / "duplicate-key"
    _write_docs(duplicate_key, docs)
    (duplicate_key / "authors.json").write_text(
        '{"schema_version": 1, "schema_version": 1, "authors": []}',
        encoding="utf-8",
    )
    with pytest.raises(RegistryFormatError) as exc_info:
        load_registry_bundle(duplicate_key)
    assert exc_info.value.code == "invalid_json"

    non_standard = tmp_path / "nan"
    _write_docs(non_standard, docs)
    raw = json.dumps(docs["authors"]).replace("0.98", "NaN", 1)
    (non_standard / "authors.json").write_text(raw, encoding="utf-8")
    with pytest.raises(RegistryFormatError) as exc_info:
        load_registry_bundle(non_standard)
    assert exc_info.value.code == "invalid_json"

    oversized = tmp_path / "oversized"
    _write_docs(oversized, docs)
    (oversized / "authors.json").write_bytes(b" " * (4 * 1024 * 1024 + 1))
    with pytest.raises(RegistryFormatError) as exc_info:
        load_registry_bundle(oversized)
    assert exc_info.value.code == "file_too_large"

    missing_kind_file = tmp_path / "missing-kind"
    _write_docs(missing_kind_file, docs)
    (missing_kind_file / "labs.json").unlink()
    with pytest.raises(RegistryFormatError) as exc_info:
        load_registry_bundle(missing_kind_file)
    assert exc_info.value.code == "missing_file"

    surrogate = tmp_path / "surrogate"
    _write_docs(surrogate, docs)
    surrogate_docs = _docs()
    surrogate_docs[KIND_AUTHORS]["authors"][0]["name"] = "Tri \ud800 Dao"
    (surrogate / "authors.json").write_text(
        json.dumps(surrogate_docs[KIND_AUTHORS]),
        encoding="utf-8",
    )
    with pytest.raises(RegistryValidationError) as exc_info:
        load_registry_bundle(surrogate)
    assert exc_info.value.code == "invalid_field"


def test_normalized_alias_union_is_bounded_for_every_entity_kind(
    tmp_path: Path,
) -> None:
    for kind in REGISTRY_ENTITY_KINDS:
        raw_with_room = [f"alias-{index}" for index in range(63)]
        bundle = _single_entity_bundle(kind, "Person", raw_with_room)
        entity_id = bundle.entity_ids(kind)[0]
        if kind == KIND_AUTHORS:
            record = bundle.get_author(entity_id)
        elif kind == KIND_ORGANIZATIONS:
            record = bundle.get_organization(entity_id)
        elif kind == KIND_LABS:
            record = bundle.get_lab(entity_id)
        else:
            record = bundle.get_project(entity_id)
        assert record is not None
        assert len(record.aliases) == MAX_ALIASES_PER_ENTITY
        assert "person" in record.aliases

        destination = tmp_path / kind
        write_registry_bundle(destination, bundle)
        reloaded = load_registry_bundle(destination)
        assert reloaded.snapshot_id == bundle.snapshot_id
        assert reloaded.canonical_payload() == bundle.canonical_payload()

        raw_including_name = ["Person"] + [
            f"alias-{index}" for index in range(63)
        ]
        including = _single_entity_bundle(kind, "Person", raw_including_name)
        including_record = None
        if kind == KIND_AUTHORS:
            including_record = including.get_author(
                including.entity_ids(kind)[0]
            )
        elif kind == KIND_ORGANIZATIONS:
            including_record = including.get_organization(
                including.entity_ids(kind)[0]
            )
        elif kind == KIND_LABS:
            including_record = including.get_lab(
                including.entity_ids(kind)[0]
            )
        else:
            including_record = including.get_project(
                including.entity_ids(kind)[0]
            )
        assert including_record is not None
        assert len(including_record.aliases) == MAX_ALIASES_PER_ENTITY

        raw_without_room = [f"alias-{index}" for index in range(64)]
        with pytest.raises(RegistryValidationError) as exc_info:
            _single_entity_bundle(kind, "Person", raw_without_room)
        assert exc_info.value.code == "too_many_entries"
        assert exc_info.value.path.endswith(".aliases")


def _direct_oversized_bundle() -> RegistryBundle:
    authors = []
    for index in range(1007):
        aliases = sorted(
            {f"person {index}"}
            | {
                f"x{index} {alias_index}" + "a" * 45
                for alias_index in range(60)
            }
        )
        authors.append(
            AuthorRecord(
                openalex_id=f"A{index + 1}",
                name=f"Person {index}",
                aliases=tuple(aliases),
                organization_ids=(),
                lab_ids=(),
                project_ids=(),
                github_login=None,
                tier="B",
                provenance=("p",),
                confidence=0.5,
                updated_at="2026-12-19",
            )
        )
    return RegistryBundle(
        schema_version=REGISTRY_SCHEMA_VERSION,
        snapshot_id="sha256:" + "0" * 64,
        generated_at="2026-12-19",
        sources=("reviewed_seed",),
        authors=tuple(authors),
        organizations=(),
        labs=(),
        projects=(),
        ambiguous_aliases={},
        alias_index={},
        author_map={},
        organization_map={},
        lab_map={},
        project_map={},
    )


def test_writer_enforces_serialized_byte_ceiling_and_reloads_identically(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    small_limit = 10000
    monkeypatch.setattr("quality.registry.MAX_JSON_FILE_BYTES", small_limit)

    exact_bundle, exact_payload = _authors_bundle_at_size(small_limit)
    exact_dir = tmp_path / "exact"
    write_registry_bundle(exact_dir, exact_bundle)
    assert (exact_dir / "authors.json").read_bytes() == exact_payload
    reloaded = load_registry_bundle(exact_dir)
    assert reloaded.snapshot_id == exact_bundle.snapshot_id
    assert reloaded.canonical_payload() == exact_bundle.canonical_payload()

    multibyte_bundle, multibyte_payload = _authors_bundle_at_size(
        small_limit, multibyte=True
    )
    assert len(multibyte_payload.decode("utf-8")) < len(multibyte_payload)
    multibyte_dir = tmp_path / "multibyte"
    write_registry_bundle(multibyte_dir, multibyte_bundle)
    assert (multibyte_dir / "authors.json").read_bytes() == multibyte_payload
    reloaded_multibyte = load_registry_bundle(multibyte_dir)
    assert reloaded_multibyte.snapshot_id == multibyte_bundle.snapshot_id
    assert (
        reloaded_multibyte.canonical_payload()
        == multibyte_bundle.canonical_payload()
    )

    existing_dir = tmp_path / "existing"
    write_registry_bundle(existing_dir, load_registry_bundle(FIXTURE_DIR))
    before = {
        path.name: path.read_bytes() for path in existing_dir.iterdir()
    }
    oversized_bundle, _ = _authors_bundle_at_size(small_limit + 1)
    with pytest.raises(RegistryFormatError) as exc_info:
        write_registry_bundle(existing_dir, oversized_bundle)
    assert exc_info.value.code == "file_too_large"
    assert exc_info.value.path == "authors.json"
    after = {
        path.name: path.read_bytes() for path in existing_dir.iterdir()
    }
    assert after == before

    missing_dir = tmp_path / "not-created"
    with pytest.raises(RegistryFormatError) as exc_info:
        write_registry_bundle(missing_dir, oversized_bundle)
    assert exc_info.value.code == "file_too_large"
    assert not missing_dir.exists()

    monkeypatch.undo()
    real_dir = tmp_path / "real-limit-existing"
    write_registry_bundle(real_dir, load_registry_bundle(FIXTURE_DIR))
    real_before = {
        path.name: path.read_bytes() for path in real_dir.iterdir()
    }
    with pytest.raises(RegistryFormatError) as exc_info:
        write_registry_bundle(real_dir, _direct_oversized_bundle())
    assert exc_info.value.code == "file_too_large"
    assert exc_info.value.path == "authors.json"
    assert {
        path.name: path.read_bytes() for path in real_dir.iterdir()
    } == real_before


def test_create_bundle_rejects_malformed_inputs_and_normalizes_zero() -> None:
    docs = _docs()
    standard_author = copy.deepcopy(docs[KIND_AUTHORS]["authors"][0])
    standard_author["organization_ids"] = []
    standard_author["lab_ids"] = []
    standard_author["project_ids"] = []

    def build(**overrides):
        arguments = {
            "authors": [standard_author],
            "organizations": [],
            "labs": [],
            "projects": [],
            "sources": ["reviewed_seed"],
            "generated_at": "2026-12-19",
            "ambiguous_aliases": None,
        }
        arguments.update(overrides)
        return create_registry_bundle(**arguments)

    with pytest.raises(RegistryValidationError) as exc_info:
        build(ambiguous_aliases={"institutions": []})
    assert exc_info.value.code == "invalid_field"

    with pytest.raises(RegistryValidationError) as exc_info:
        build(ambiguous_aliases=["not-a-mapping"])
    assert exc_info.value.code == "invalid_field"

    with pytest.raises(RegistryValidationError) as exc_info:
        build(ambiguous_aliases={KIND_AUTHORS: None})
    assert exc_info.value.code == "invalid_field"

    with pytest.raises(RegistryValidationError) as exc_info:
        build(sources="reviewed_seed")
    assert exc_info.value.code == "invalid_field"

    with pytest.raises(RegistryValidationError) as exc_info:
        build(authors="not-a-list")
    assert exc_info.value.code == "invalid_field"

    positive_zero = copy.deepcopy(standard_author)
    positive_zero["confidence"] = 0.0
    negative_zero = copy.deepcopy(standard_author)
    negative_zero["confidence"] = -0.0
    assert build(authors=[positive_zero]).snapshot_id == build(
        authors=[negative_zero]
    ).snapshot_id


def test_quality_package_lazy_exports_registry_api() -> None:
    import quality

    assert quality.load_registry_bundle is load_registry_bundle
    assert quality.RegistryBundle.__module__ == "quality.registry"
