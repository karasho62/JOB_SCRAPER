"""Fresh Manual authoring reads the registry independently of retained Job facets."""
import os
from uuid import uuid4

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest
from sqlalchemy import create_engine, inspect
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app.api.jobs import router
from app.database import Base, get_db
from app.job_intelligence.source_attributes import EMPLOYMENT_TYPE_SEEDS
from app.models import Company, Job
from app.models.source_job_attributes import JobEmploymentType
from tests.db_test_helpers import bootstrap_database

pytestmark = pytest.mark.integration


@pytest.fixture()
def catalog():
    database_url = os.getenv('JOB_INTELLIGENCE_TEST_DATABASE_URL')
    if not database_url:
        pytest.skip('JOB_INTELLIGENCE_TEST_DATABASE_URL is not configured')
    if not (make_url(database_url).database or '').endswith('_test'):
        pytest.fail('Manual catalog requires a dedicated *_test database')
    engine = create_engine(database_url)
    assert not inspect(engine).get_table_names(), 'Requires an empty owned schema'
    bootstrap_database(db_engine=engine)
    factory = sessionmaker(bind=engine)
    app = FastAPI()
    app.include_router(router, prefix='/api')

    def session():
        with factory() as db:
            yield db

    app.dependency_overrides[get_db] = session
    try:
        with TestClient(app) as client:
            yield factory, client
    finally:
        Base.metadata.drop_all(engine)
        engine.dispose()


@pytest.mark.parametrize('retained', [False, True])
def test_authoring_catalog_keeps_unassigned_codes_without_changing_browse_metadata(catalog, retained):
    factory, client = catalog
    if retained:
        with factory() as db:
            identity = uuid4().hex
            company = Company(company_id=identity, source_site='manual', name='Catalog Company')
            db.add(company)
            db.flush()
            job = Job(job_id=identity, source_site='manual', source_job_id=identity,
                      company_id=company.id, title='Catalog Job')
            db.add(job)
            db.flush()
            db.add(JobEmploymentType(job_id=job.id, employment_type_code='full_time',
                                     evidence_label_ids=[], provenance={}))
            db.commit()
    url = '/api/jobs/filters?include_source_classifications=false'
    normal = client.get(url)
    authoring = client.get(url + '&include_all_employment_types=true')
    assert normal.status_code == authoring.status_code == 200
    assert authoring.json()['employment_types'] == [
        {'code': code, 'label': label, 'order': order}
        for code, label, order in EMPLOYMENT_TYPE_SEEDS
    ]
    assert [row['code'] for row in normal.json()['employment_types']] == (['full_time'] if retained else [])
    assert authoring.json()['source_classifications'] == []
    assert authoring.json()['locations'] == normal.json()['locations']
