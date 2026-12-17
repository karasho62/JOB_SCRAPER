from __future__ import annotations

import csv
from datetime import UTC, datetime
import io

import pytest
from sqlalchemy import create_engine, event, func, select
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker

from app.models.offertoday_coverage import (
    OFFERTODAY_COVERAGE_TABLES,
    OfferTodayKeywordCsvReview,
    OfferTodayKeywordEntry,
    OfferTodayKeywordMutationLog,
)
from app.models.source_classification import (
    SOURCE_CLASSIFICATION_TABLES,
    SourceClassification,
)
from app.services.offertoday_keyword_catalog import (
    OFFERTODAY_KEYWORD_CSV_COLUMNS,
    OfferTodayKeywordCatalog,
    OfferTodayKeywordCatalogError,
    initial_offertoday_it_keywords,
    normalize_offertoday_keyword,
)


@compiles(UUID, "sqlite")
def compile_uuid_for_sqlite(_type, _compiler, **_kwargs):
    return "CHAR(32)"


@pytest.fixture
def catalog_db():
    engine = create_engine("sqlite:///:memory:")

    @event.listens_for(engine, "connect")
    def enable_foreign_keys(dbapi_connection, _connection_record):
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()

    tables = (*SOURCE_CLASSIFICATION_TABLES, *OFFERTODAY_COVERAGE_TABLES)
    SourceClassification.metadata.create_all(engine, tables=tables)
    db = sessionmaker(bind=engine)()
    try:
        yield db
    finally:
        db.close()
        engine.dispose()


def _classification(
    db,
    *,
    identity: str = "offertoday:118000",
    label: str = "Information Technology",
    top_level: bool = True,
    active: bool = True,
) -> SourceClassification:
    row = SourceClassification(
        source_site="offertoday",
        classification_id=identity,
        native_id=identity.rsplit(":", 1)[-1],
        label=label,
        depth=0 if top_level else 1,
        is_top_level=top_level,
        is_active=active,
        query_metadata={},
    )
    db.add(row)
    db.flush()
    return row


def _csv_bytes(rows: list[dict[str, object]]) -> bytes:
    output = io.StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=OFFERTODAY_KEYWORD_CSV_COLUMNS)
    writer.writeheader()
    for row in rows:
        writer.writerow(row)
    return output.getvalue().encode("utf-8")


def _row(
    keyword: str,
    *,
    enabled: str = "true",
    notes: str = "",
    classification_id: str = "offertoday:118000",
    classification_label: str = "Information Technology",
) -> dict[str, object]:
    return {
        "classification_id": classification_id,
        "classification_label": classification_label,
        "keyword": keyword,
        "enabled": enabled,
        "notes": notes,
        "last_new_job_ids": "999",
        "last_duplicate_rate": "0.99",
        "last_run_at": "2026-07-29T00:00:00Z",
    }


def test_initial_pack_is_exactly_127_case_insensitive_identities():
    keywords = initial_offertoday_it_keywords()

    assert len(keywords) == 127
    assert len({normalize_offertoday_keyword(item) for item in keywords}) == 127
    assert not {"a", "z", "0", "9"}.intersection(
        normalize_offertoday_keyword(item) for item in keywords
    )
    assert normalize_offertoday_keyword("  Java\tScript  ") == "java script"


def test_bootstrap_initial_it_pack_is_idempotent(catalog_db):
    _classification(catalog_db)
    catalog = OfferTodayKeywordCatalog(catalog_db)

    assert catalog.bootstrap_initial_it_pack() == 127
    catalog_db.commit()
    assert catalog.bootstrap_initial_it_pack() == 0
    assert catalog_db.scalar(select(func.count()).select_from(OfferTodayKeywordEntry)) == 127


def test_invalid_case_only_duplicate_csv_is_non_mutating(catalog_db):
    _classification(catalog_db)
    catalog = OfferTodayKeywordCatalog(catalog_db)

    preview = catalog.preview_csv(
        _csv_bytes([_row("Java"), _row("  java  ")]),
        actor="operator",
    )

    assert not preview.valid
    assert [item.code for item in preview.errors] == ["KEYWORD_DUPLICATE"]
    assert catalog_db.scalar(select(func.count()).select_from(OfferTodayKeywordEntry)) == 0
    assert catalog_db.scalar(select(func.count()).select_from(OfferTodayKeywordCsvReview)) == 0


def test_preview_confirm_merges_subset_ignores_runtime_columns_and_is_single_use(
    catalog_db,
):
    classification = _classification(catalog_db)
    existing = OfferTodayKeywordEntry(
        source_classification_id=classification.id,
        keyword="Python",
        normalized_keyword="python",
        enabled=True,
        notes="old",
        created_by="seed",
        updated_by="seed",
        last_new_job_ids=4,
        last_duplicate_rate=0.25,
        last_run_at=datetime(2026, 7, 1, tzinfo=UTC),
    )
    omitted = OfferTodayKeywordEntry(
        source_classification_id=classification.id,
        keyword="Rust",
        normalized_keyword="rust",
        enabled=True,
        notes="must remain",
        created_by="seed",
        updated_by="seed",
    )
    catalog_db.add_all((existing, omitted))
    catalog_db.commit()
    catalog = OfferTodayKeywordCatalog(catalog_db)

    payload = _csv_bytes(
        [
            _row(
                "PYTHON",
                enabled="false",
                notes="disabled by operator",
                classification_label="Stale label",
            ),
            _row("Go", notes="new"),
        ]
    )
    preview = catalog.preview_csv(payload, actor="operator")

    assert preview.valid
    assert [item["action"] for item in preview.diff] == ["disable", "add"]
    assert preview.resulting_enabled_counts == {"offertoday:118000": 2}
    assert preview.workload_impact["enabled_keyword_delta"] == 0
    assert [warning["code"] for warning in preview.warnings] == [
        "CLASSIFICATION_LABEL_STALE"
    ]

    # Runtime-owned evidence does not change authored catalog authority.
    existing.last_new_job_ids = 77
    existing.last_duplicate_rate = 0.5
    existing.last_run_at = datetime(2026, 7, 29, tzinfo=UTC)
    catalog_db.commit()

    result = catalog.confirm_csv(
        confirmation_token=preview.confirmation_token or "",
        csv_hash=preview.csv_hash,
        actor="operator",
    )
    assert result["added"] == 1
    assert result["disabled"] == 1
    entries = {item["normalized_keyword"]: item for item in catalog.list_entries()}
    assert entries["python"]["keyword"] == "PYTHON"
    assert entries["python"]["enabled"] is False
    assert entries["python"]["last_new_job_ids"] == 77
    assert entries["rust"]["enabled"] is True
    assert entries["go"]["enabled"] is True
    log = catalog_db.scalar(select(OfferTodayKeywordMutationLog))
    assert (log.added_count, log.updated_count, log.disabled_count) == (1, 0, 1)

    with pytest.raises(OfferTodayKeywordCatalogError) as exc_info:
        catalog.confirm_csv(
            confirmation_token=preview.confirmation_token or "",
            csv_hash=preview.csv_hash,
            actor="operator",
        )
    assert exc_info.value.code == "KEYWORD_CSV_REVIEW_STALE"


def test_preview_rejects_enabled_count_above_150(catalog_db):
    _classification(catalog_db)
    catalog = OfferTodayKeywordCatalog(catalog_db)

    preview = catalog.preview_csv(
        _csv_bytes([_row(f"keyword {index}") for index in range(151)]),
        actor="operator",
    )

    assert not preview.valid
    assert preview.resulting_enabled_counts == {"offertoday:118000": 151}
    assert [item.code for item in preview.errors] == ["ENABLED_LIMIT_EXCEEDED"]


def test_preview_is_stale_after_authored_catalog_change(catalog_db):
    classification = _classification(catalog_db)
    catalog = OfferTodayKeywordCatalog(catalog_db)
    preview = catalog.preview_csv(_csv_bytes([_row("Python")]), actor="operator")
    catalog_db.add(
        OfferTodayKeywordEntry(
            source_classification_id=classification.id,
            keyword="Rust",
            normalized_keyword="rust",
            enabled=True,
            notes="concurrent change",
            created_by="other",
            updated_by="other",
        )
    )
    catalog_db.commit()

    with pytest.raises(OfferTodayKeywordCatalogError) as exc_info:
        catalog.confirm_csv(
            confirmation_token=preview.confirmation_token or "",
            csv_hash=preview.csv_hash,
            actor="operator",
        )

    assert exc_info.value.code == "KEYWORD_CSV_REVIEW_STALE"
    assert catalog_db.scalar(select(func.count()).select_from(OfferTodayKeywordMutationLog)) == 0


def test_completed_execution_updates_runtime_evidence_without_catalog_identity(
    catalog_db,
):
    classification = _classification(catalog_db)
    entry = OfferTodayKeywordEntry(
        source_classification_id=classification.id,
        keyword="Java",
        normalized_keyword="java",
        enabled=True,
        notes="",
        created_by="operator",
        updated_by="operator",
    )
    catalog_db.add(entry)
    catalog_db.commit()
    run_at = datetime(2026, 7, 29, 12, 0, tzinfo=UTC)
    catalog = OfferTodayKeywordCatalog(catalog_db)
    authored = catalog.catalog_updated_at()
    original_fingerprint = catalog.catalog_fingerprint()

    updated = OfferTodayKeywordCatalog(
        catalog_db
    ).record_completed_execution_evidence(
        classification_id="offertoday:118000",
        normalized_keyword="java",
        newly_contributed_job_ids=12,
        duplicate_rate=0.75,
        run_at=run_at,
    )

    assert updated is True
    assert entry.last_new_job_ids == 12
    assert entry.last_duplicate_rate == 0.75
    assert entry.last_run_at == run_at
    assert entry.keyword == "Java"
    assert entry.enabled is True
    assert catalog.catalog_updated_at() == authored
    assert catalog.catalog_fingerprint() == original_fingerprint
    assert not catalog.record_completed_execution_evidence(
        classification_id="offertoday:118000", normalized_keyword="java",
        newly_contributed_job_ids=99, duplicate_rate=0.1, run_at=run_at.replace(hour=11),
    )
    assert entry.last_new_job_ids == 12
    entry.notes = "operator edit"
    catalog_db.flush()
    assert catalog.catalog_updated_at() > authored
    assert catalog.catalog_fingerprint() != original_fingerprint


def test_csv_round_trip_preserves_authored_rows(catalog_db):
    classification = _classification(catalog_db)
    catalog_db.add(
        OfferTodayKeywordEntry(
            source_classification_id=classification.id,
            keyword="C#",
            normalized_keyword="c#",
            enabled=False,
            notes="keep, comma and spelling",
            created_by="operator",
            updated_by="operator",
            last_new_job_ids=3,
            last_duplicate_rate=0.75,
            last_run_at=datetime(2026, 7, 29, tzinfo=UTC),
        )
    )
    catalog_db.commit()
    catalog = OfferTodayKeywordCatalog(catalog_db)

    exported = catalog.export_csv().encode("utf-8")
    preview = catalog.preview_csv(exported, actor="operator")

    assert preview.valid
    assert [item["action"] for item in preview.diff] == ["unchanged"]
    assert preview.resulting_enabled_counts == {"offertoday:118000": 0}


def test_snapshot_includes_empty_packs_and_historical_entries_but_only_runs_active_terms(catalog_db):
    from app.source_classifications.domain import payload_fingerprint

    active = _classification(catalog_db)
    _classification(catalog_db, identity="offertoday:119000")
    inactive = _classification(catalog_db, identity="offertoday:120000", active=False)
    rows = [(active, "C++", True), (active, "Rust", False), (inactive, "分析", True)]
    authored = []
    for owner, word, enabled in rows:
        authored.append(dict(
            classification_id=owner.classification_id, keyword=word,
            normalized_keyword=word.casefold(), enabled=enabled, notes="keep",
        ))
        catalog_db.add(OfferTodayKeywordEntry(
            source_classification_id=owner.id, keyword=word, normalized_keyword=word.casefold(),
            enabled=enabled, notes="keep", created_by="qa", updated_by="qa",
        ))
    catalog_db.commit()
    catalog = OfferTodayKeywordCatalog(catalog_db)
    snapshot = catalog.snapshot(include_evidence=True)
    assert snapshot.enabled == {
        "offertoday:118000": (("C++", "c++"),), "offertoday:119000": (),
    }
    expected = payload_fingerprint({
        "active_top_level_classification_ids": ["offertoday:118000", "offertoday:119000"],
        "entries": authored,
    })
    assert snapshot.fingerprint == expected == catalog.catalog_fingerprint(for_update=True)
    assert snapshot.updated_at == catalog.catalog_updated_at()
    assert [row["keyword"] for row in snapshot.items] == ["C++", "Rust", "分析"]
