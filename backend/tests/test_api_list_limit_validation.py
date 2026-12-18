"""Real PostgreSQL list count boundaries and compatible public reads."""

import os
import asyncio
from threading import Event, get_ident

import httpx

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.api.ai import router as ai_router
from app.api.skills import router as skills_router
from app.database import Base, get_db
from app.models.current_taxonomy import (
    CurrentTaxonomyAliasRecord,
    CurrentTaxonomyNodeRecord,
)
from tests.db_test_helpers import bootstrap_database
from tests.test_ai_run_item_pagination import seed_history

pytestmark = pytest.mark.integration


MAX_SQL_COUNT = 2**63 - 1


def seed_skills(db):
    def node(code, level, parent=None, **options):
        return CurrentTaxonomyNodeRecord(
            taxonomy="skill",
            code=code,
            level=level,
            parent_code=parent,
            labels={"en": f"Limit {code}", "zh_HK": f"計數 {code}"},
            sort_order=0,
            is_assignable=level == "skill",
            **options,
        )

    db.add(node("category", "category"))
    db.flush()
    db.add(node("technology", "technology", "category"))
    db.flush()
    db.add_all(
        [node(f"skill-{index:02d}", "skill", "technology") for index in range(12)]
    )
    db.add(node("inactive", "skill", "technology", is_active=False))
    db.add(
        CurrentTaxonomyNodeRecord(
            taxonomy="skill",
            code="unassignable",
            level="skill",
            parent_code="technology",
            labels={"en": "Limit unassignable"},
            sort_order=0,
            is_assignable=False,
            is_active=True,
        )
    )
    db.flush()
    db.add_all(
        [
            CurrentTaxonomyAliasRecord(
                taxonomy="skill",
                node_code="skill-00",
                alias=alias,
                normalized_alias=alias.lower(),
            )
            for alias in ["Limit alias one", "Limit alias two", "Python別名"]
        ]
    )
    db.commit()


@pytest.fixture(scope="module")
def database():
    database_url = os.getenv("JOB_INTELLIGENCE_TEST_DATABASE_URL")
    if not database_url:
        pytest.skip("JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured")
    if not (make_url(database_url).database or "").endswith("_test"):
        pytest.fail("List limit validation requires a dedicated *_test database")
    engine = create_engine(database_url)
    bootstrap_database(db_engine=engine)
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    try:
        with factory() as db:
            seed_history(db, size=120)
            seed_skills(db)
        yield factory
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


@pytest.fixture
def client(database):
    app = FastAPI()
    app.include_router(ai_router)
    app.include_router(skills_router, prefix="/api")

    def session():
        with database() as db:
            yield db

    app.dependency_overrides[get_db] = session
    with TestClient(app, raise_server_exceptions=False) as http:
        yield http


@pytest.mark.parametrize("path", ["/api/ai/runs", "/api/skills/search"])
@pytest.mark.parametrize(
    "limit", ["-1", "-500", str(MAX_SQL_COUNT + 1), str(2**80), "bad", "1.5", ""]
)
def test_invalid_limit_is_query_error_before_sql_and_next_read_recovers(
    client, database, path, limit
):
    engine = database.kw["bind"]
    statements = []

    def sql(_connection, _cursor, statement, *_args):
        statements.append(statement)

    event.listen(engine, "before_cursor_execute", sql)
    params = {"q": "Limit"} if path == "/api/skills/search" else {}
    try:
        response = client.get(path, params={**params, "limit": limit})
    finally:
        event.remove(engine, "before_cursor_execute", sql)
    print(
        {
            "path": path,
            "limit": limit,
            "status": response.status_code,
            "sql_count": len(statements),
        }
    )
    assert response.status_code == 422
    assert statements == []
    assert response.json()["detail"][0]["loc"] == ["query", "limit"]
    assert client.get(path, params={**params, "limit": 1}).status_code == 200


@pytest.mark.parametrize("limit", [0, 1, 2, 20, MAX_SQL_COUNT])
@pytest.mark.parametrize("compact", [False, True])
def test_valid_history_counts_are_exact_stable_prefixes(client, limit, compact):
    params = {"include_job_ids": not compact}
    all_runs = client.get("/api/ai/runs", params=params).json()["runs"]
    response = client.get("/api/ai/runs", params={**params, "limit": limit})
    assert response.status_code == 200
    assert response.json() == {"runs": all_runs[:limit]}
    assert len(all_runs) == 2
    assert all(("job_ids" not in run) == compact for run in all_runs)
    assert client.get("/api/ai/runs?source_type=no-source&limit=1").json() == {
        "runs": []
    }


@pytest.mark.parametrize("limit", [0, 1, 2, 10, MAX_SQL_COUNT])
def test_valid_skill_counts_preserve_governed_search_order_and_defaults(client, limit):
    expected = [
        {
            "id": f"skill-{index:02d}",
            "name": f"Limit skill-{index:02d}",
            "category": "Limit category",
        }
        for index in range(12)
    ]
    response = client.get("/api/skills/search", params={"q": "Limit", "limit": limit})
    assert response.status_code == 200
    assert response.json() == {"skills": expected[:limit]}
    assert client.get("/api/skills/search?q=Limit").json() == {"skills": expected[:10]}
    assert client.get("/api/skills/search?q=Python別名&limit=10").json() == {
        "skills": expected[:1]
    }
    assert client.get("/api/skills/search?q=absent&limit=1").json() == {"skills": []}


def test_monitor_valid_counts_stay_ignored_but_invalid_count_is_query_error(client):
    monitor = client.get("/api/ai/runs?monitor=true").json()
    assert len(monitor["runs"]) == 2
    assert all("job_ids" not in run for run in monitor["runs"])
    for limit in [0, 1, MAX_SQL_COUNT]:
        assert (
            client.get("/api/ai/runs", params={"monitor": True, "limit": limit}).json()
            == monitor
        )
    assert client.get("/api/ai/runs?monitor=true&limit=-1").status_code == 422


def test_count_errors_and_successes_do_not_mutate_persisted_state(client, database):
    from tests.e2e.job_detail_evidence_smoke_api import evidence_snapshot

    extra = (
        "company_enrichment_runs",
        "company_enrichment_run_items",
        "app_runtime_settings",
        "current_taxonomy_nodes",
        "current_taxonomy_aliases",
    )
    with database() as db:
        before = evidence_snapshot(db, extra)
    assert len(before) == 21
    for path in [
        "/api/ai/runs?limit=-1",
        "/api/skills/search?q=Limit&limit=-1",
        "/api/ai/runs?limit=0",
        "/api/skills/search?q=Limit&limit=0",
        "/api/ai/runs?limit=20&include_job_ids=false",
        "/api/skills/search?q=Limit&limit=10",
    ]:
        assert client.get(path).status_code in [200, 422]
    with database() as db:
        assert evidence_snapshot(db, extra) == before


def test_governed_skill_search_is_readable_on_postgresql(database):
    from app.repositories.skill_repository import SkillRepository

    statements = []
    engine = database.kw["bind"]

    def sql(_connection, _cursor, statement, *_args):
        statements.append(statement)

    event.listen(engine, "before_cursor_execute", sql)
    try:
        with database() as db:
            rows = SkillRepository().search_skills(db, "Limit", limit=10)
            assert [row.id for row in rows] == [
                f"skill-{index:02d}" for index in range(10)
            ]
    finally:
        event.remove(engine, "before_cursor_execute", sql)
    assert len(statements) == 2
    assert "EXISTS" in statements[0]
    assert "DISTINCT" not in statements[0]
    with database() as db:
        rows = SkillRepository().get_skills_by_category(db, "Limit category")
        assert [row.id for row in rows] == [f"skill-{index:02d}" for index in range(12)]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "path", ["/api/skills/search?q=Limit", "/api/skills/categories"]
)
async def test_real_skill_sql_does_not_block_unrelated_health(client, database, path):
    from tests.e2e.job_detail_evidence_smoke_api import evidence_snapshot

    extra = (
        "company_enrichment_runs",
        "company_enrichment_run_items",
        "app_runtime_settings",
        "current_taxonomy_nodes",
        "current_taxonomy_aliases",
    )
    with database() as db:
        before = evidence_snapshot(db, extra)
    engine = database.kw["bind"]
    started, release, expired = Event(), Event(), Event()
    loop_thread = get_ident()
    sql_threads = []

    def hold_sql(_connection, _cursor, statement, *_args):
        if "FROM current_taxonomy_nodes" in statement:
            sql_threads.append(get_ident())
            if len(sql_threads) == 1:
                started.set()
                if not release.wait(timeout=5.0):
                    expired.set()

    @client.app.get("/test/skill-read-health")
    async def health():
        return {"status": "healthy"}

    event.listen(engine, "before_cursor_execute", hold_sql)
    try:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=client.app), base_url="http://test"
        ) as http:
            read = asyncio.create_task(http.get(path))
            try:
                assert await asyncio.to_thread(started.wait, 5.0)
                probe = await http.get("/test/skill-read-health")
                assert probe.status_code == 200
                assert probe.json() == {"status": "healthy"}
                print(
                    {
                        "path": path,
                        "health_before_read_settled": not read.done(),
                        "sql_on_event_loop": any(
                            thread == loop_thread for thread in sql_threads
                        ),
                        "hold_expired_before_probe": expired.is_set(),
                    }
                )
                assert not expired.is_set(), (
                    "Skill SQL blocked health until the controlled hold expired"
                )
                assert not read.done(), "Real Skill SQL blocked an unrelated request"
                assert all(thread != loop_thread for thread in sql_threads)
            finally:
                release.set()
                response = await read
            assert response.status_code == 200
            expected = (
                {"categories": ["Limit category"]}
                if path.endswith("/categories")
                else {
                    "skills": [
                        {
                            "id": f"skill-{index:02d}",
                            "name": f"Limit skill-{index:02d}",
                            "category": "Limit category",
                        }
                        for index in range(10)
                    ]
                }
            )
            assert response.json() == expected
    finally:
        event.remove(engine, "before_cursor_execute", hold_sql)
    assert len(sql_threads) == (1 if path.endswith("/categories") else 2)
    assert all(thread != loop_thread for thread in sql_threads)
    with database() as db:
        assert evidence_snapshot(db, extra) == before
