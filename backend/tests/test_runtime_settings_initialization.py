"""Real first-use singleton races preserve the caller's outer transaction."""
from concurrent.futures import ThreadPoolExecutor
import os
from threading import Barrier, get_ident
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event, inspect
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import sessionmaker

from app.database import Base
from app.models import Company
from app.models.app_runtime_settings import AppRuntimeSettings
from app.services.ai_runtime_settings_service import AIRuntimeSettingsService
from tests.db_test_helpers import bootstrap_database

pytestmark = pytest.mark.integration


@pytest.fixture()
def database():
    database_url = os.getenv('JOB_INTELLIGENCE_TEST_DATABASE_URL')
    if not database_url:
        pytest.skip('JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured')
    if not (make_url(database_url).database or '').endswith('_test'):
        pytest.fail('Settings initialization requires a dedicated *_test database')
    engine = create_engine(database_url)
    assert not inspect(engine).get_table_names(), 'Requires an empty owned schema'
    bootstrap_database(db_engine=engine)
    try:
        yield engine, sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


@pytest.mark.parametrize('loser_rollback', [False, True])
def test_concurrent_first_reads_accept_winner_without_settling_outer_work(database, loser_rollback):
    engine, factory = database
    barrier = Barrier(2)
    observed = set()
    prefix = uuid4().hex

    def synchronize_missing_read(_conn, _cursor, statement, _parameters, _context, _many):
        thread = get_ident()
        if statement.startswith('SELECT ') and 'FROM app_runtime_settings' in statement and thread not in observed:
            observed.add(thread)
            # Both actual SELECT snapshots miss id1 before either INSERT.
            barrier.wait(timeout=10)

    event.listen(engine, 'after_cursor_execute', synchronize_missing_read)

    def first_use(number):
        with factory() as db:
            company = Company(company_id=f'{prefix}-{number}', source_site='manual',
                              source_company_id=f'{prefix}-{number}', name=f'Caller {number}')
            db.add(company)
            db.flush()
            row = AIRuntimeSettingsService(db).get_or_create()
            created = row.llm_provider is None
            if created:
                row.llm_provider = 'mock'
                row.gemini_model = f'winner-{number}'
            winner = row.gemini_model
            company.name = f'Caller settled {number}'
            db.flush()
            if loser_rollback and not created:
                db.rollback()
            else:
                db.commit()
            return {'created': created, 'winner': winner, 'number': number}

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(first_use, [1, 2]))
    finally:
        event.remove(engine, 'after_cursor_execute', synchronize_missing_read)
    assert len(observed) == 2
    assert sum(item['created'] for item in results) == 1
    assert len({item['winner'] for item in results}) == 1
    with factory() as db:
        assert db.query(AppRuntimeSettings).count() == 1
        saved = db.get(AppRuntimeSettings, 1)
        assert saved.llm_provider == 'mock' and saved.gemini_model == results[0]['winner']
        expected = {f"Caller settled {item['number']}" for item in results
                    if item['created'] or not loser_rollback}
        assert {row.name for row in db.query(Company).all()} == expected


def test_initialization_does_not_commit_outer_transaction(database):
    _engine, factory = database
    with factory() as db:
        row = AIRuntimeSettingsService(db).get_or_create()
        assert row.id == 1
        db.rollback()
    with factory() as db:
        assert db.query(AppRuntimeSettings).count() == 0


def test_missing_winner_propagates_insert_error_but_keeps_outer_work(database):
    engine, factory = database

    def reject_insert(_conn, _cursor, statement, parameters, _context, _many):
        if statement.startswith('INSERT INTO app_runtime_settings'):
            # Actual PostgreSQL NOT NULL failure, not a mocked IntegrityError.
            parameters['updated_at'] = None

    event.listen(engine, 'before_cursor_execute', reject_insert)
    try:
        with factory() as db:
            identity = uuid4().hex
            db.add(Company(company_id=identity, source_site='manual', name='Keep outer work'))
            with pytest.raises(IntegrityError) as error:
                AIRuntimeSettingsService(db).get_or_create()
            assert error.value.orig.pgcode == '23502'
            assert db.query(AppRuntimeSettings).count() == 0
            db.commit()
    finally:
        event.remove(engine, 'before_cursor_execute', reject_insert)
    with factory() as db:
        assert db.query(Company).one().name == 'Keep outer work'


def test_pending_outer_flush_failure_is_not_an_initialization_race(database):
    _engine, factory = database
    with factory() as db:
        identity = uuid4().hex
        db.add(Company(company_id=identity, source_site='manual', name='Existing caller fact'))
        db.commit()
        db.add(Company(company_id=identity, source_site='manual', name='Invalid pending caller fact'))
        with pytest.raises(IntegrityError) as error:
            AIRuntimeSettingsService(db).get_or_create()
        assert error.value.orig.pgcode == '23505'
        assert not db.is_active
        db.rollback()
    with factory() as db:
        assert db.query(AppRuntimeSettings).count() == 0
        assert db.query(Company).one().name == 'Existing caller fact'
