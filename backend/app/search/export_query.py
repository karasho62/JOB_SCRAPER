from sqlalchemy.orm import joinedload, undefer

from app.database import runtime_table_names
from app.models import CanonicalEmployer, Company, Job


def prepare_csv_export_query(query):
    """Load source identity and canonical descriptions with the export rows."""
    options = [undefer(Job.source_site), undefer(Job.source_job_id)]
    if CanonicalEmployer.__tablename__ in runtime_table_names(query.session):
        options.append(
            joinedload(Company.canonical_employer).load_only(CanonicalEmployer.ai_description)
        )
    return query.options(*options)
