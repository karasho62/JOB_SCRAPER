from __future__ import annotations

from types import SimpleNamespace
from typing import Any, Iterator, cast
from uuid import UUID, uuid4

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient
from pydantic import ValidationError
from sqlalchemy import create_engine, event
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import StaticPool

from app.api import jobs as jobs_api
from app.api.jobs_routes import manual as manual_routes
from app.database import Base, get_db
from app.models import Company, Job
from app.models.manual_job import ManualJobEvidence, ManualJobMutationReceipt
from app.models.source_job_attributes import EmploymentType
from app.schemas.job import ManualJobCreateSchema, NewCompanyChoiceSchema
from app.services.manual_job_intake import (
    ManualJobDuplicateCandidatesError,
    ManualJobIdempotencyConflictError,
    ManualJobIntake,
    ManualJobIntakeError,
    ManualJobMutationResult,
    ManualJobNotEditableError,
    ManualJobNotFoundError,
    ManualJobRegistryError,
)


def _make_sqlite_factory() -> tuple[Any, sessionmaker[Session]]:
    engine = create_engine(
        "sqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )

    @event.listens_for(engine, "connect")
    def _enable_fk(dbapi_connection: Any, _record: Any) -> None:
        cursor = dbapi_connection.cursor()
        cursor.execute("PRAGMA foreign_keys=ON")
        cursor.close()

    Base.metadata.create_all(
        engine,
        tables=[
            table
            for table in Base.metadata.sorted_tables
            if not table.name.startswith("governance_")
        ],
    )
    return engine, sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


def _seed_company(
    db: Session,
    *,
    name: str = "Acme Cloud Ltd",
    location: str | None = None,
    is_deleted: bool = False,
) -> Company:
    token = str(uuid4())
    company = Company(
        company_id=f"manual:{token}",
        source_site="manual",
        source_company_id=token,
        name=name,
        location=location,
        is_deleted=is_deleted,
    )
    db.add(company)
    db.flush()
    return company


def _seed_employment_types(db: Session) -> None:
    db.add_all(
        [
            EmploymentType(code="full_time", label="Full-time", sort_order=1),
            EmploymentType(code="contract", label="Contract", sort_order=2),
        ]
    )
    db.flush()


def _command(company_id: Any, **overrides: Any) -> ManualJobCreateSchema:
    payload: dict[str, Any] = {
        "company": {"mode": "existing", "company_id": company_id},
        "title": "Senior Platform Engineer",
        "description": "Build resilient distributed systems",
        "salary_min": 50000,
        "salary_max": 70000,
        "salary_currency": "HKD",
        "salary_period": "monthly",
        "location": "Hong Kong",
        "employment_type_codes": ["full_time"],
    }
    payload.update(overrides)
    return ManualJobCreateSchema.model_validate(payload)


def test_manual_job_schema_url_salary_experience_and_country_validation() -> None:
    # Website URL normalization and unsafe scheme rejection.
    normalized_co = NewCompanyChoiceSchema.model_validate(
        {"mode": "new", "name": "  Nova AI  ", "website": "nova.hk/careers"}
    )
    assert normalized_co.name == "Nova AI"
    assert normalized_co.website is not None and normalized_co.website.startswith("https://nova.hk")

    for bad_url in ("ftp://files.example.com", "file:///etc/passwd", "https://", "http://:8080"):
        with pytest.raises(ValidationError):
            NewCompanyChoiceSchema.model_validate(
                {"mode": "new", "name": "Nova AI", "website": bad_url}
            )

    with pytest.raises(ValidationError, match="name must not be blank"):
        NewCompanyChoiceSchema.model_validate({"mode": "new", "name": "   "})

    # Range inversions, unsupported currency/country, negative bounds, extra fields, blank title.
    co_id = uuid4()
    invalid_cases: list[dict[str, Any]] = [
        {"title": "   "},
        {"salary_min": 80000, "salary_max": 50000},
        {"experience_min_years": 6, "experience_max_years": 2},
        {"salary_min": -1},
        {"experience_min_years": -1},
        {"salary_currency": "ZZZ"},
        {"salary_currency": 123},
        {"country_code": "HKG"},
        {"country_code": "1A"},
        {"duplicate_confirmation": "not-sha256"},
        {"unexpected_extra_field": True},
    ]
    for patch in invalid_cases:
        with pytest.raises(ValidationError):
            _command(co_id, **patch)

    # Normalizes currency/country casing and deduplicates employment_type_codes in order.
    valid = _command(
        co_id,
        salary_currency=" sgd ",
        country_code=" sg ",
        employment_type_codes=["contract", "full_time", "contract"],
    )
    assert valid.salary_currency == "SGD"
    assert valid.country_code == "SG"
    assert valid.employment_type_codes == ["contract", "full_time"]


def test_manual_job_intake_idempotency_country_salary_and_update_edges() -> None:
    engine, factory = _make_sqlite_factory()
    try:
        with factory() as db:
            _seed_employment_types(db)
            co_hk = _seed_company(db, name="Harbour Tech", location="Central, Hong Kong")
            co_sg = _seed_company(db, name="Lion Systems", location="One-North, Singapore")
            co_deleted = _seed_company(db, name="Retired Corp", is_deleted=True)
            db.commit()

            intake = ManualJobIntake(db)

            # _normalize_idempotency_key rejects blank and >255 char keys.
            with pytest.raises(ManualJobIntakeError, match="between 1 and 255"):
                intake._normalize_idempotency_key("   ")
            with pytest.raises(ManualJobIntakeError, match="between 1 and 255"):
                intake._normalize_idempotency_key("k" * 256)

            # _resolve_country_code precedence: explicit > job SG loc > SGD currency > company SG loc > HK.
            assert intake._resolve_country_code(_command(co_sg.id, country_code="us"), co_sg) == "US"
            assert (
                intake._resolve_country_code(
                    _command(co_hk.id, country_code=None, location="Marina Bay, Singapore"),
                    co_hk,
                )
                == "SG"
            )
            assert (
                intake._resolve_country_code(
                    _command(
                        co_hk.id,
                        country_code=None,
                        location="Remote",
                        salary_currency="SGD",
                        salary_min=8000,
                        salary_max=10000,
                    ),
                    co_hk,
                )
                == "SG"
            )
            assert (
                intake._resolve_country_code(
                    _command(co_sg.id, country_code=None, location=None),
                    co_sg,
                )
                == "SG"
            )
            assert (
                intake._resolve_country_code(
                    _command(co_hk.id, country_code=None, location=None, salary_min=None, salary_max=None),
                    co_hk,
                )
                == "HK"
            )

            # _resolve_salary_projection sets stored_currency=None when bounds absent.
            currency_none, _ = intake._resolve_salary_projection(
                _command(co_hk.id, salary_min=None, salary_max=None, salary_period="annual"),
                country_code="HK",
            )
            assert currency_none is None

            # Missing/soft-deleted company and missing employment type codes fail explicitly.
            with pytest.raises(ManualJobIntakeError, match="Company was not found"):
                intake.create(_command(co_deleted.id), idempotency_key="bad-co")
            with pytest.raises(ManualJobRegistryError, match="registry is incomplete") as reg_exc:
                intake.create(
                    _command(co_hk.id, employment_type_codes=["full_time", "part_time"]),
                    idempotency_key="bad-emp",
                )
            assert reg_exc.value.status_code == 409
            assert reg_exc.value.detail["missing_codes"] == ["part_time"]

            # Create job + whitespace-trimmed idempotency replay.
            cmd_create = _command(co_hk.id)
            created = intake.create(cmd_create, idempotency_key="  create-key-1  ")
            db.commit()
            assert created.replayed is False

            replayed = intake.create(cmd_create, idempotency_key="create-key-1")
            assert replayed.replayed is True
            assert replayed.job.id == created.job.id

            # Updating self with same title does NOT trigger duplicate self-conflict,
            # and recreates missing ManualJobEvidence cleanly.
            db.query(ManualJobEvidence).filter(ManualJobEvidence.job_id == created.job.id).delete()
            db.commit()
            updated = intake.update(
                created.job.id,
                _command(co_hk.id, salary_min=55000, salary_max=75000),
                idempotency_key="update-key-1",
            )
            db.commit()
            assert updated.job.salary_min == 55000
            assert (
                db.query(ManualJobEvidence).filter(ManualJobEvidence.job_id == created.job.id).count()
                == 1
            )

            # Reusing create-key-1 on update (different command_kind) conflicts.
            with pytest.raises(ManualJobIdempotencyConflictError):
                intake.update(created.job.id, cmd_create, idempotency_key="create-key-1")

            # Creating a second job with same title+location requires bound duplicate_confirmation.
            cmd_dup = _command(co_hk.id, salary_min=60000, salary_max=80000)
            with pytest.raises(ManualJobDuplicateCandidatesError) as dup_exc:
                intake.create(cmd_dup, idempotency_key="dup-key-1")
            token = dup_exc.value.detail["confirmation"]
            confirmed_dup = intake.create(
                _command(co_hk.id, salary_min=60000, salary_max=80000, duplicate_confirmation=token),
                idempotency_key="dup-key-1",
            )
            db.commit()
            assert confirmed_dup.job.id != created.job.id

            # Missing or soft-deleted job raises 404 on update; scraped source raises 409.
            with pytest.raises(ManualJobNotFoundError):
                intake.update(uuid4(), cmd_create, idempotency_key="missing-job-1")

            scraped_job = Job(
                job_id="jobsdb:999",
                source_site="jobsdb",
                source_job_id="999",
                company_id=co_hk.id,
                title="Scraped Role",
            )
            db.add(scraped_job)
            db.commit()
            with pytest.raises(ManualJobNotEditableError):
                intake.update(scraped_job.id, cmd_create, idempotency_key="scraped-edit-1")

            # Receipt pointing to deleted/missing Job raises ManualJobIntakeError.
            orphan_receipt = ManualJobMutationReceipt(
                idempotency_key="orphan-receipt-key",
                command_hash=intake._command_hash(cmd_create, command_kind="create"),
                command_kind="create",
                job_id=cast(Any, uuid4()),
                company_id=co_hk.id,
            )

            class _OrphanQuery:
                def __init__(self, model: Any) -> None:
                    self._model = model

                def filter(self, *_a: Any) -> _OrphanQuery:
                    return self

                def first(self) -> Any:
                    if self._model is ManualJobMutationReceipt:
                        return orphan_receipt
                    return None

            orphan_intake = ManualJobIntake(
                cast(Any, SimpleNamespace(query=lambda model: _OrphanQuery(model)))
            )
            with pytest.raises(ManualJobIntakeError, match="no longer available"):
                orphan_intake.create(cmd_create, idempotency_key="orphan-receipt-key")
    finally:
        engine.dispose()


def test_manual_route_http_contracts_integrity_replay_and_error_isolation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()
    app.include_router(manual_routes.router, prefix="/api/jobs")

    class _FakeDb:
        def __init__(self) -> None:
            self.commits = 0
            self.rollbacks = 0

        def commit(self) -> None:
            self.commits += 1

        def rollback(self) -> None:
            self.rollbacks += 1

    fake_db = _FakeDb()

    def _override_db() -> Iterator[Any]:
        yield fake_db

    app.dependency_overrides[get_db] = _override_db
    client = TestClient(app)

    # Retired POST /api/jobs always returns 410 COLLECTED_JOB_CREATE_RETIRED.
    retired = client.post(
        "/api/jobs",
        json={
            "job_id": "jobsdb:1",
            "company_id": str(uuid4()),
            "title": "Engineer",
        },
    )
    assert retired.status_code == 410
    assert retired.json()["detail"]["code"] == "COLLECTED_JOB_CREATE_RETIRED"

    # Missing, empty, and >255 char Idempotency-Key rejected with 422 before service runs.
    co_id = str(uuid4())
    body = {"company": {"mode": "existing", "company_id": co_id}, "title": "Platform Engineer"}
    assert client.post("/api/jobs/manual", json=body).status_code == 422
    assert client.post("/api/jobs/manual", json=body, headers={"Idempotency-Key": ""}).status_code == 422
    assert (
        client.post("/api/jobs/manual", json=body, headers={"Idempotency-Key": "k" * 256}).status_code
        == 422
    )

    # _execute_manual_job_mutation unit checks for IntegrityError replay race & 500s.
    cmd = _command(co_id)
    job_uuid = uuid4()

    class _RaceService:
        def __init__(
            self,
            _db: Any,
            *,
            replay_result: Any = None,
            replay_exc: Exception | None = None,
            created_id: Any = job_uuid,
        ) -> None:
            self._replay_result = replay_result
            self._replay_exc = replay_exc
            self._created_id = created_id

        def create(self, *_a: Any, **_kw: Any) -> ManualJobMutationResult:
            return ManualJobMutationResult(
                job=cast(Any, SimpleNamespace(id=self._created_id)),
                company=cast(Any, SimpleNamespace(id=UUID(co_id))),
            )

        def replay(self, *_a: Any, **_kw: Any) -> Any:
            if self._replay_exc is not None:
                raise self._replay_exc
            return self._replay_result

    # Case 1: IntegrityError recovered cleanly via service.replay(...).
    race_db = _FakeDb()
    replayed_obj = ManualJobMutationResult(
        job=cast(Any, SimpleNamespace(id=job_uuid)),
        company=cast(Any, SimpleNamespace(id=UUID(co_id))),
        replayed=True,
    )
    monkeypatch.setattr(
        race_db,
        "commit",
        lambda: (_ for _ in ()).throw(IntegrityError("INSERT", {}, Exception("dup key"))),
    )
    monkeypatch.setattr(
        jobs_api,
        "ManualJobIntake",
        lambda db_arg: _RaceService(db_arg, replay_result=replayed_obj),
    )
    monkeypatch.setattr(manual_routes, "sync_job_id_best_effort", lambda *_a, **_kw: None)
    sentinel_detail = SimpleNamespace(id=job_uuid)
    monkeypatch.setattr(
        jobs_api,
        "compose_current_job_detail",
        lambda _db_arg, _job: sentinel_detail,
        raising=False,
    )
    # Force legacy query path in _execute_manual_job_mutation (lines 141-146) via custom query.
    monkeypatch.setattr(
        race_db,
        "query",
        lambda _m: SimpleNamespace(
            filter=lambda *_a: SimpleNamespace(first=lambda: SimpleNamespace(id=job_uuid))
        ),
        raising=False,
    )
    res = manual_routes._execute_manual_job_mutation(
        cast(Any, race_db),
        cmd,
        idempotency_key="race-key-1",
        command_kind="create",
    )
    assert res is sentinel_detail
    assert race_db.rollbacks == 1

    # Case 2: IntegrityError where replay returns None -> 409 manual_job_write_conflict.
    monkeypatch.setattr(
        jobs_api,
        "ManualJobIntake",
        lambda db_arg: _RaceService(db_arg, replay_result=None),
    )
    with pytest.raises(HTTPException) as conflict_exc:
        manual_routes._execute_manual_job_mutation(
            cast(Any, race_db),
            cmd,
            idempotency_key="race-key-2",
            command_kind="create",
        )
    assert conflict_exc.value.status_code == 409
    assert cast(dict[str, Any], conflict_exc.value.detail)["code"] == "manual_job_write_conflict"

    # Case 3: IntegrityError where replay raises ManualJobIdempotencyConflictError -> 409.
    monkeypatch.setattr(
        jobs_api,
        "ManualJobIntake",
        lambda db_arg: _RaceService(
            db_arg,
            replay_exc=ManualJobIdempotencyConflictError("key used for different payload"),
        ),
    )
    with pytest.raises(HTTPException) as idem_exc:
        manual_routes._execute_manual_job_mutation(
            cast(Any, race_db),
            cmd,
            idempotency_key="race-key-3",
            command_kind="create",
        )
    assert idem_exc.value.status_code == 409
    assert cast(dict[str, Any], idem_exc.value.detail)["code"] == "idempotency_key_conflict"

    # Case 4: Missing saved_id triggers 500 without crashing on unhandled AttributeError.
    no_id_db = _FakeDb()
    monkeypatch.setattr(
        jobs_api,
        "ManualJobIntake",
        lambda db_arg: _RaceService(db_arg, created_id=None),
    )
    with pytest.raises(HTTPException) as no_id_exc:
        manual_routes._execute_manual_job_mutation(
            cast(Any, no_id_db),
            cmd,
            idempotency_key="no-id-key",
            command_kind="create",
        )
    assert no_id_exc.value.status_code == 500
