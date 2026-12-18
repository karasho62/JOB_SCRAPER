from __future__ import annotations

from sqlalchemy import create_engine, event, func, select
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
import pytest

from app.models.offertoday_coverage import (
    OFFERTODAY_COVERAGE_TABLES,
    OfferTodayTaxonomySnapshot,
)
from app.models.source_classification import (
    SOURCE_CLASSIFICATION_TABLES,
    SourceClassification,
)
from app.services.offertoday_taxonomy_resolver import (
    OfferTodayTaxonomyResolver,
    OfferTodayTaxonomyUnavailableError,
)
from app.source_classifications.adapters.offertoday import (
    OfferTodaySourceClassificationAdapter,
)


@compiles(UUID, "sqlite")
def compile_uuid_for_sqlite(_type, _compiler, **_kwargs):
    return "CHAR(32)"


@pytest.fixture
def taxonomy_db():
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


def _payload(*child_codes: int):
    children = [
        {
            "code": 118000,
            "name": "All Information Technology",
            "level": 2,
            "parentCode": 118000,
            "children": [],
        }
    ]
    children.extend(
        {
            "code": code,
            "name": f"Child {code}",
            "level": 2,
            "parentCode": 118000,
            "children": [],
        }
        for code in child_codes
    )
    return {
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
                            "children": children,
                        }
                    ]
                }
            }
        },
    }


def _adapter(provider):
    return OfferTodaySourceClassificationAdapter(
        live_discovery=True,
        taxonomy_payload_provider=provider,
    )


def test_refresh_persists_verified_snapshot_and_inactivates_removed_child(taxonomy_db):
    current = _payload(118001, 118002)
    resolver = OfferTodayTaxonomyResolver(
        taxonomy_db,
        adapter=_adapter(lambda: current),
    )
    first = resolver.refresh_or_last_verified()
    taxonomy_db.commit()
    current = _payload(118001)
    second = resolver.refresh_or_last_verified()

    assert first.freshness == second.freshness == "fresh"
    rows = {
        row.classification_id: row
        for row in taxonomy_db.scalars(select(SourceClassification))
    }
    assert rows["offertoday:118001"].is_active is True
    assert rows["offertoday:118002"].is_active is False
    assert taxonomy_db.scalar(
        select(func.count()).select_from(OfferTodayTaxonomySnapshot)
    ) == 2


def test_failed_refresh_returns_last_verified_snapshot_with_warning(taxonomy_db):
    resolver = OfferTodayTaxonomyResolver(
        taxonomy_db,
        adapter=_adapter(lambda: _payload(118001)),
    )
    fresh = resolver.refresh_or_last_verified()
    taxonomy_db.commit()

    def fail():
        raise TimeoutError("source unavailable")

    stale = OfferTodayTaxonomyResolver(
        taxonomy_db,
        adapter=_adapter(fail),
    ).refresh_or_last_verified()

    assert stale.freshness == "stale"
    assert stale.fingerprint == fresh.fingerprint
    assert stale.warning["code"] == "OFFERTODAY_TAXONOMY_STALE"
    assert stale.warning["refresh_error_type"] == "TimeoutError"


def test_failed_refresh_without_snapshot_blocks(taxonomy_db):
    def fail():
        raise TimeoutError("source unavailable")

    resolver = OfferTodayTaxonomyResolver(taxonomy_db, adapter=_adapter(fail))

    with pytest.raises(OfferTodayTaxonomyUnavailableError):
        resolver.refresh_or_last_verified()


def test_offertoday_live_taxonomy_fetch_disables_session_trust_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import requests

    monkeypatch.setenv("ALL_PROXY", "socks5h://127.0.0.1:7890")
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:7890")
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:7890")

    observed: list[tuple[bool, dict[str, str]]] = []

    def fake_send(self, request, **kwargs):
        observed.append((self.trust_env, dict(kwargs.get("proxies") or {})))
        resp = requests.Response()
        resp.status_code = 200
        resp._content = b'{"code": 0, "data": {"en": {"POSITION": {"children": []}}}}'
        resp.headers["Content-Type"] = "application/json"
        resp.url = request.url
        return resp

    monkeypatch.setattr(requests.Session, "send", fake_send)

    payload = OfferTodaySourceClassificationAdapter()._fetch_live_taxonomy_payload()
    assert payload["code"] == 0
    assert observed == [(False, {})]
