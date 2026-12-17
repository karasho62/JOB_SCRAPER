from __future__ import annotations

import pytest
from sqlalchemy import create_engine
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker

from app.crawl_control.contracts import AuthoredCrawlScopeV1, ListingSettingsV1
from app.crawl_control.errors import ScopeRuleInvalidError, WorkloadCapExceededError
from app.crawl_control.scope_service import CrawlScopeService
from app.models.offertoday_coverage import OFFERTODAY_COVERAGE_TABLES
from app.models.source_classification import (
    SOURCE_CLASSIFICATION_TABLES,
    SourceClassification,
)
from app.models.offertoday_coverage import OfferTodayKeywordEntry
from app.services.offertoday_taxonomy_resolver import OfferTodayTaxonomyResolver
from app.source_classifications.adapters.offertoday import (
    OfferTodaySourceClassificationAdapter,
)
from app.services.source_classification_registry import (
    ObservedSourceClassification,
    SourceClassificationRegistry,
)
from app.source_classifications.domain import SourceQueryTarget


class JobsDBAdapter:
    source_site = "jobsdb"

    @staticmethod
    def compile(node):
        return (
            SourceQueryTarget(
                adapter="jobsdb.classification",
                classification_id=node.classification_id,
                payload={"native_id": int(node.native_id)},
            ),
        )


class OfferTodayAdapter:
    source_site = "offertoday"

    @staticmethod
    def compile(node):
        return (
            SourceQueryTarget(
                adapter="offertoday.category",
                classification_id=node.classification_id,
                payload={
                    "category_code": int(node.native_id),
                    "endpoint": "browse",
                    "keyword": "",
                    "rcd_type": 7,
                },
            ),
        )


@compiles(UUID, "sqlite")
def compile_uuid_for_sqlite(_type, _compiler, **_kwargs):
    return "CHAR(32)"


@pytest.fixture()
def scope_db():
    engine = create_engine("sqlite:///:memory:")
    tables = (*SOURCE_CLASSIFICATION_TABLES, *OFFERTODAY_COVERAGE_TABLES)
    SourceClassification.metadata.create_all(engine, tables=tables)
    factory = sessionmaker(bind=engine)
    db = factory()
    try:
        yield db
    finally:
        db.close()
        SourceClassification.metadata.drop_all(engine, tables=reversed(tables))
        engine.dispose()


def _seed(db):
    SourceClassificationRegistry(db).synchronize(
        "jobsdb",
        (
            ObservedSourceClassification(
                classification_id="jobsdb:6281",
                native_id="6281",
                label="Information Technology",
                depth=0,
                query_metadata={"queryable": True, "supports_exact": True},
            ),
            ObservedSourceClassification(
                classification_id="jobsdb:1200",
                native_id="1200",
                label="Accounting",
                depth=0,
                query_metadata={"queryable": True, "supports_exact": True},
            ),
            ObservedSourceClassification(
                classification_id="jobsdb:6287",
                native_id="6287",
                label="Developers",
                depth=1,
                parent_classification_id="jobsdb:6281",
                query_metadata={"queryable": True, "supports_exact": True},
            ),
        ),
        complete=True,
    )
    db.commit()


def _seed_offertoday(db):
    payload = {
        "code": 0,
        "data": {
            "en": {
                "POSITION": {
                    "children": [
                        {
                            "code": 118000,
                            "name": "Information Technology",
                            "level": 1,
                            "parentCode": 0,
                            "children": [
                                {
                                    "code": 118000,
                                    "name": "All Information Technology",
                                    "level": 2,
                                    "parentCode": 118000,
                                    "children": [],
                                },
                                {
                                    "code": 118001,
                                    "name": "Developers",
                                    "level": 2,
                                    "parentCode": 118000,
                                    "children": [],
                                },
                            ],
                        },
                        {
                            "code": 119000,
                            "name": "Sales",
                            "level": 1,
                            "parentCode": 0,
                            "children": [
                                {
                                    "code": 119000,
                                    "name": "All Sales",
                                    "level": 2,
                                    "parentCode": 119000,
                                    "children": [],
                                }
                            ],
                        },
                    ]
                }
            }
        },
    }
    adapter = OfferTodaySourceClassificationAdapter(
        taxonomy_payload_provider=lambda: payload
    )
    OfferTodayTaxonomyResolver(db, adapter=adapter).refresh_or_last_verified()
    root = db.query(SourceClassification).filter_by(
        classification_id="offertoday:118000"
    ).one()
    db.add_all(
        (
            OfferTodayKeywordEntry(
                source_classification_id=root.id,
                keyword="Python",
                normalized_keyword="python",
                enabled=True,
                notes="",
                created_by="test",
                updated_by="test",
            ),
            OfferTodayKeywordEntry(
                source_classification_id=root.id,
                keyword="Java",
                normalized_keyword="java",
                enabled=True,
                notes="",
                created_by="test",
                updated_by="test",
            ),
        )
    )
    db.commit()


def test_authored_scope_is_only_all_or_selected_top_level_ids():
    selected = AuthoredCrawlScopeV1(
        source_site="jobsdb",
        mode="selected",
        classification_ids=("jobsdb:6281", "jobsdb:6281"),
    )
    assert selected.classification_ids == ("jobsdb:6281",)

    with pytest.raises(ValueError, match="Selected scope requires"):
        AuthoredCrawlScopeV1(source_site="jobsdb", mode="selected")
    with pytest.raises(ValueError, match="belong to source_site"):
        AuthoredCrawlScopeV1(
            source_site="jobsdb",
            mode="selected",
            classification_ids=("offertoday:118000",),
        )


def test_selected_scope_resolves_active_root_and_query_snapshot(scope_db):
    _seed(scope_db)
    service = CrawlScopeService(scope_db, adapters={"jobsdb": JobsDBAdapter()})

    preview = service.preview(
        AuthoredCrawlScopeV1(
            source_site="jobsdb",
            mode="selected",
            classification_ids=("jobsdb:6281",),
        ),
        listing_settings=ListingSettingsV1(
            crawl_mode="headless",
            page_depth=2,
            run_page_cap=2,
        ),
    )

    assert preview.resolved_scope.authored_scope.classification_ids == (
        "jobsdb:6281",
    )
    assert preview.resolved_scope.query_targets[0].parameter_payload == {
        "native_id": 6281
    }
    assert preview.listing_workload is not None
    assert preview.listing_workload.estimated_max_pages == 2


def test_all_scope_uses_every_active_root_but_never_children(scope_db):
    _seed(scope_db)
    row = scope_db.query(SourceClassification).filter_by(
        classification_id="jobsdb:1200"
    ).one()
    row.is_active = False
    scope_db.commit()
    service = CrawlScopeService(scope_db, adapters={"jobsdb": JobsDBAdapter()})

    resolved = service.resolve_for_run(
        AuthoredCrawlScopeV1(source_site="jobsdb", mode="all")
    )

    assert resolved.authored_scope.classification_ids == ()
    assert tuple(
        item.classification_id for item in resolved.selected_classifications
    ) == ("jobsdb:6281",)


def test_selected_scope_rejects_inactive_or_child_classification(scope_db):
    _seed(scope_db)
    service = CrawlScopeService(scope_db, adapters={"jobsdb": JobsDBAdapter()})

    for classification_id in ("jobsdb:6287", "jobsdb:9999"):
        with pytest.raises(ScopeRuleInvalidError, match="not top-level"):
            service.preview(
                AuthoredCrawlScopeV1(
                    source_site="jobsdb",
                    mode="selected",
                    classification_ids=(classification_id,),
                )
            )


def test_listing_workload_cap_still_uses_compiled_query_target_count(scope_db):
    _seed(scope_db)
    service = CrawlScopeService(scope_db, adapters={"jobsdb": JobsDBAdapter()})

    with pytest.raises(WorkloadCapExceededError):
        service.preview(
            AuthoredCrawlScopeV1(source_site="jobsdb", mode="all"),
            listing_settings=ListingSettingsV1(
                crawl_mode="headless",
                page_depth=2,
                run_page_cap=3,
            ),
        )
    with pytest.raises(ScopeRuleInvalidError, match="cannot exceed 1000"):
        service.preview(
            AuthoredCrawlScopeV1(
                source_site="jobsdb",
                mode="selected",
                classification_ids=("jobsdb:6281",),
            ),
            listing_settings=ListingSettingsV1(
                crawl_mode="headless",
                page_depth=1001,
                run_page_cap=1001,
            ),
        )


def test_offertoday_requires_one_root_and_uses_operator_cap_above_generic_ceiling(
    scope_db,
):
    _seed_offertoday(scope_db)
    service = CrawlScopeService(
        scope_db,
        adapters={"offertoday": OfferTodayAdapter()},
    )
    selected_scope = AuthoredCrawlScopeV1(
        source_site="offertoday",
        mode="selected",
        classification_ids=("offertoday:118000",),
    )

    preview = service.preview(
        selected_scope,
        listing_settings=ListingSettingsV1(
            crawl_mode="headless",
            page_depth=2000,
            run_page_cap=8000,
        ),
    )

    assert preview.resolved_scope.query_target_count == 4
    assert [
        target.parameters.target_kind
        for target in preview.resolved_scope.query_targets
    ] == ["native_top_level", "native_child", "keyword", "keyword"]
    assert [
        target.classification_id for target in preview.resolved_scope.query_targets
    ] == [
        "offertoday:118000",
        "offertoday:118001",
        "offertoday:118000",
        "offertoday:118000",
    ]
    assert preview.listing_workload is not None
    assert preview.listing_workload.estimated_max_pages == 8000
    assert preview.listing_workload.system_run_page_cap == 1_000_000_000
    assert preview.listing_workload.dispatchable is True

    with pytest.raises(WorkloadCapExceededError):
        service.preview(
            selected_scope,
            listing_settings=ListingSettingsV1(
                crawl_mode="headless",
                page_depth=2000,
                run_page_cap=7999,
            ),
        )
    with pytest.raises(ScopeRuleInvalidError, match="technical aggregate"):
        service.preview(
            selected_scope,
            listing_settings=ListingSettingsV1(
                crawl_mode="headless",
                page_depth=(1_000_000_000 // 4) + 1,
                run_page_cap=1_000_000_000,
            ),
        )
    with pytest.raises(ScopeRuleInvalidError, match="exactly one"):
        service.preview(
            AuthoredCrawlScopeV1(source_site="offertoday", mode="all"),
            listing_settings=ListingSettingsV1(
                crawl_mode="headless",
                page_depth=1,
                run_page_cap=72,
            ),
        )
    assert len(
        service.resolve_for_run(
            AuthoredCrawlScopeV1(source_site="offertoday", mode="all")
        ).selected_classifications
    ) == 2


def test_offertoday_detail_selected_scope_expands_active_children(scope_db):
    _seed_offertoday(scope_db)
    root = scope_db.query(SourceClassification).filter_by(
        classification_id="offertoday:118000"
    ).one()
    scope_db.add(
        SourceClassification(
            source_site="offertoday",
            classification_id="offertoday:118002",
            native_id="118002",
            label="Inactive Subcategory",
            parent_id=root.id,
            depth=1,
            is_top_level=False,
            is_active=False,
            query_metadata={"queryable": True, "supports_exact": True},
        )
    )
    scope_db.commit()

    service = CrawlScopeService(
        scope_db,
        adapters={"offertoday": OfferTodayAdapter()},
    )
    resolved = service.resolve_for_run(
        AuthoredCrawlScopeV1(
            source_site="offertoday",
            mode="selected",
            classification_ids=("offertoday:118000",),
        )
    )

    assert resolved.authored_scope.classification_ids == ("offertoday:118000",)
    assert [
        item.classification_id for item in resolved.selected_classifications
    ] == ["offertoday:118000", "offertoday:118001"]
    assert resolved.selected_classifications[1].native_path == (
        "Information Technology",
        "Developers",
    )
    assert [target.classification_id for target in resolved.query_targets] == [
        "offertoday:118000",
        "offertoday:118001",
    ]

    all_resolved = service.resolve_for_run(
        AuthoredCrawlScopeV1(source_site="offertoday", mode="all")
    )
    assert [
        item.classification_id for item in all_resolved.selected_classifications
    ] == ["offertoday:118000", "offertoday:119000"]


@pytest.mark.parametrize("with_table", [False, True])
def test_linkedin_sweep_reads_keyword_packs_once_and_preserves_empty_packs(scope_db, with_table):
    from sqlalchemy import event

    from app.models.linkedin_coverage import LinkedInKeywordEntry
    from app.source_classifications.adapters.linkedin import LinkedInSourceClassificationAdapter

    adapter = LinkedInSourceClassificationAdapter()
    registry = SourceClassificationRegistry(scope_db)
    registry.synchronize_catalog(adapter.discover(), complete=True, compiler=adapter)
    roots = registry.list_top_level("linkedin")
    assert len(roots) > 10
    key = roots[0].classification_id
    if with_table:
        LinkedInKeywordEntry.__table__.create(scope_db.get_bind())
        for keyword, enabled in (("Rust", True), ("C++", True), ("Go", False)):
            scope_db.add(LinkedInKeywordEntry(
                source_classification_id=roots[0].id, keyword=keyword, normalized_keyword=keyword.casefold(),
                enabled=enabled, created_by="test", updated_by="test", notes="",
            ))
        scope_db.commit()

    calls = []

    def capture(_conn, _cursor, sql, *_args):
        calls.append(sql)

    engine = scope_db.get_bind()
    event.listen(engine, "before_cursor_execute", capture)
    try:
        result = CrawlScopeService(scope_db, adapters={"linkedin": adapter}).preview(
            AuthoredCrawlScopeV1(source_site="linkedin", mode="all"),
            listing_settings=ListingSettingsV1(crawl_mode="headless", page_depth=1, run_page_cap=1000),
        ).resolved_scope
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert sum("linkedin_keyword_entries" in sql and sql.startswith("SELECT") for sql in calls) == int(with_table)
    assert len(calls) <= 5
    first = [t.parameters.keyword for t in result.query_targets if t.classification_id == key]
    assert list(dict.fromkeys(first)) == (["C++", "Rust"] if with_table else [""])
    assert all(not t.parameters.keyword for t in result.query_targets if t.classification_id != key)
    assert len({t.parameters.keyword_catalog_fingerprint for t in result.query_targets}) == 1


def test_linkedin_catalog_errors_do_not_fall_back_to_a_keywordless_run(scope_db, monkeypatch):
    from sqlalchemy.exc import SQLAlchemyError

    from app.source_classifications.adapters.linkedin import LinkedInSourceClassificationAdapter

    adapter = LinkedInSourceClassificationAdapter()
    registry = SourceClassificationRegistry(scope_db)
    registry.synchronize_catalog(adapter.discover(), complete=True, compiler=adapter)

    def fail(_db):
        raise SQLAlchemyError("catalog connection lost")

    monkeypatch.setattr("app.crawl_control.scope_service.sa_inspect", fail)
    with pytest.raises(SQLAlchemyError, match="catalog connection lost"):
        CrawlScopeService(scope_db, adapters={"linkedin": adapter}).preview(
            AuthoredCrawlScopeV1(source_site="linkedin", mode="all"),
            listing_settings=ListingSettingsV1(crawl_mode="headless", page_depth=1, run_page_cap=1000),
        )
