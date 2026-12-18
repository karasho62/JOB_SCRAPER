"""Add persisted source_enrichment_input_hash and AI queue partial indexes (#357/#39)."""

from __future__ import annotations

from alembic import context, op
import sqlalchemy as sa

revision = "0016_ai_pending_perf_indexes"
down_revision = "0015_listing_page_progress"
branch_labels = None
depends_on = None

_JOBS_TABLE = "jobs"
_ATTR_TABLE = "job_source_attribute_projections"
_RUN_ITEMS_TABLE = "enrichment_run_items"
_HASH_COLUMN = "source_enrichment_input_hash"

_IX_JOBS_AI_ENRICHED = "ix_jobs_ai_enriched_at_active"
_IX_RUN_ITEMS_ACTIVE = "ix_enrichment_run_items_active_job"
_IX_RUN_ITEMS_FAILED = "ix_enrichment_run_items_failed_job"
_IX_RUN_ITEMS_LATEST = "ix_enrichment_run_items_job_latest"

_FN_COMPUTE = "compute_job_source_enrichment_input_hash"
_FN_JOB_TRIGGER = "sync_job_enrichment_input_hash_from_job"
_FN_ATTR_TRIGGER = "sync_job_enrichment_input_hash_from_attr"
_TRG_JOB = "trg_jobs_sync_enrichment_input_hash"
_TRG_ATTR = "trg_job_source_attr_sync_enrichment_input_hash"


def _is_postgresql() -> bool:
    return context.is_offline_mode() or op.get_bind().dialect.name == "postgresql"


def _table_exists(table_name: str) -> bool:
    return context.is_offline_mode() or sa.inspect(op.get_bind()).has_table(table_name)


def _column_exists(table_name: str, column_name: str) -> bool:
    if context.is_offline_mode():
        return False
    inspector = sa.inspect(op.get_bind())
    if not inspector.has_table(table_name):
        return False
    return column_name in {col["name"] for col in inspector.get_columns(table_name)}


def upgrade() -> None:
    is_pg = _is_postgresql()

    if _table_exists(_JOBS_TABLE):
        if is_pg:
            op.execute(
                f"ALTER TABLE {_JOBS_TABLE} ADD COLUMN IF NOT EXISTS {_HASH_COLUMN} VARCHAR(64)"
            )
            op.execute(
                f"CREATE INDEX IF NOT EXISTS {_IX_JOBS_AI_ENRICHED} "
                f"ON {_JOBS_TABLE} (ai_enriched_at) WHERE is_deleted IS FALSE"
            )
        else:
            if not _column_exists(_JOBS_TABLE, _HASH_COLUMN):
                op.add_column(
                    _JOBS_TABLE,
                    sa.Column(_HASH_COLUMN, sa.String(length=64), nullable=True),
                )
            op.create_index(
                _IX_JOBS_AI_ENRICHED,
                _JOBS_TABLE,
                ["ai_enriched_at"],
                if_not_exists=True,
            )

    if _table_exists(_RUN_ITEMS_TABLE):
        if is_pg:
            op.execute(
                f"CREATE INDEX IF NOT EXISTS {_IX_RUN_ITEMS_ACTIVE} "
                f"ON {_RUN_ITEMS_TABLE} (job_id, run_id) "
                "WHERE status IN ('pending', 'running')"
            )
            op.execute(
                f"CREATE INDEX IF NOT EXISTS {_IX_RUN_ITEMS_FAILED} "
                f"ON {_RUN_ITEMS_TABLE} (job_id) WHERE status = 'failed'"
            )
            op.execute(
                f"CREATE INDEX IF NOT EXISTS {_IX_RUN_ITEMS_LATEST} "
                f"ON {_RUN_ITEMS_TABLE} (job_id, created_at DESC, id DESC)"
            )
        else:
            op.create_index(
                _IX_RUN_ITEMS_ACTIVE,
                _RUN_ITEMS_TABLE,
                ["job_id", "run_id"],
                if_not_exists=True,
            )
            op.create_index(
                _IX_RUN_ITEMS_FAILED,
                _RUN_ITEMS_TABLE,
                ["job_id"],
                if_not_exists=True,
            )
            op.create_index(
                _IX_RUN_ITEMS_LATEST,
                _RUN_ITEMS_TABLE,
                ["job_id", "created_at", "id"],
                if_not_exists=True,
            )

    if is_pg and _table_exists(_JOBS_TABLE) and _table_exists(_ATTR_TABLE):
        # Match source_enrichment_input_fingerprint_expression() byte-for-byte so
        # _pending_evidence_predicate avoids TOAST sha256 scans on unchanged jobs.
        op.execute(
            f"""
            CREATE OR REPLACE FUNCTION {_FN_COMPUTE}(
                p_source_site TEXT,
                p_source_job_id TEXT,
                p_title TEXT,
                p_description TEXT,
                p_source_classification_name TEXT,
                p_source_subclassification_name TEXT,
                p_evidence_hash TEXT
            ) RETURNS TEXT
            LANGUAGE SQL
            IMMUTABLE
            AS $$
                SELECT encode(
                    sha256(
                        convert_to(
                            '{{"contract":"source-job-enrichment-input-v1"'
                            || ',"description":'
                            || coalesce(to_json(coalesce(p_description, '')::text)::text, 'null')
                            || ',"source_attribute_evidence_hash":'
                            || coalesce(to_json(p_evidence_hash::text)::text, 'null')
                            || ',"source_classification_name":'
                            || coalesce(to_json(coalesce(p_source_classification_name, '')::text)::text, 'null')
                            || ',"source_job_id":'
                            || coalesce(to_json(p_source_job_id::text)::text, 'null')
                            || ',"source_site":'
                            || coalesce(to_json(lower(btrim(coalesce(p_source_site, '')))::text)::text, 'null')
                            || ',"source_subclassification_name":'
                            || coalesce(to_json(coalesce(p_source_subclassification_name, '')::text)::text, 'null')
                            || ',"title":'
                            || coalesce(to_json(p_title::text)::text, 'null')
                            || '}}',
                            'UTF8'
                        )
                    ),
                    'hex'
                );
            $$;
            """
        )
        op.execute(
            f"""
            CREATE OR REPLACE FUNCTION {_FN_JOB_TRIGGER}()
            RETURNS TRIGGER
            LANGUAGE plpgsql
            AS $$
            DECLARE
                attr_hash TEXT;
            BEGIN
                IF lower(btrim(coalesce(NEW.source_site, ''))) IN ('manual', 'social_post') THEN
                    NEW.{_HASH_COLUMN} := NULL;
                    RETURN NEW;
                END IF;

                SELECT p.evidence_hash
                INTO attr_hash
                FROM {_ATTR_TABLE} AS p
                WHERE p.job_id = NEW.id;

                IF attr_hash IS NULL THEN
                    NEW.{_HASH_COLUMN} := NULL;
                ELSE
                    NEW.{_HASH_COLUMN} := {_FN_COMPUTE}(
                        NEW.source_site,
                        NEW.source_job_id,
                        NEW.title,
                        NEW.description,
                        NEW.source_classification_name,
                        NEW.source_subclassification_name,
                        attr_hash
                    );
                END IF;
                RETURN NEW;
            END;
            $$;
            """
        )
        op.execute(
            f"""
            CREATE OR REPLACE FUNCTION {_FN_ATTR_TRIGGER}()
            RETURNS TRIGGER
            LANGUAGE plpgsql
            AS $$
            BEGIN
                IF TG_OP = 'DELETE' THEN
                    UPDATE {_JOBS_TABLE}
                    SET {_HASH_COLUMN} = NULL
                    WHERE id = OLD.job_id
                      AND {_HASH_COLUMN} IS NOT NULL;
                    RETURN OLD;
                END IF;

                UPDATE {_JOBS_TABLE} AS j
                SET {_HASH_COLUMN} = CASE
                    WHEN lower(btrim(coalesce(j.source_site, ''))) IN ('manual', 'social_post') THEN NULL
                    ELSE {_FN_COMPUTE}(
                        j.source_site,
                        j.source_job_id,
                        j.title,
                        j.description,
                        j.source_classification_name,
                        j.source_subclassification_name,
                        NEW.evidence_hash
                    )
                END
                WHERE j.id = NEW.job_id;
                RETURN NEW;
            END;
            $$;
            """
        )
        op.execute(f"DROP TRIGGER IF EXISTS {_TRG_JOB} ON {_JOBS_TABLE}")
        op.execute(
            f"""
            CREATE TRIGGER {_TRG_JOB}
            BEFORE INSERT OR UPDATE OF
                source_site,
                source_job_id,
                title,
                description,
                source_classification_name,
                source_subclassification_name
            ON {_JOBS_TABLE}
            FOR EACH ROW
            EXECUTE FUNCTION {_FN_JOB_TRIGGER}();
            """
        )
        op.execute(f"DROP TRIGGER IF EXISTS {_TRG_ATTR} ON {_ATTR_TABLE}")
        op.execute(
            f"""
            CREATE TRIGGER {_TRG_ATTR}
            AFTER INSERT OR UPDATE OF evidence_hash OR DELETE
            ON {_ATTR_TABLE}
            FOR EACH ROW
            EXECUTE FUNCTION {_FN_ATTR_TRIGGER}();
            """
        )
        op.execute(
            f"""
            UPDATE {_JOBS_TABLE} AS j
            SET {_HASH_COLUMN} = {_FN_COMPUTE}(
                j.source_site,
                j.source_job_id,
                j.title,
                j.description,
                j.source_classification_name,
                j.source_subclassification_name,
                p.evidence_hash
            )
            FROM {_ATTR_TABLE} AS p
            WHERE p.job_id = j.id
              AND lower(btrim(coalesce(j.source_site, ''))) NOT IN ('manual', 'social_post')
              AND j.{_HASH_COLUMN} IS DISTINCT FROM {_FN_COMPUTE}(
                j.source_site,
                j.source_job_id,
                j.title,
                j.description,
                j.source_classification_name,
                j.source_subclassification_name,
                p.evidence_hash
            );
            """
        )


def downgrade() -> None:
    is_pg = _is_postgresql()

    if is_pg:
        if _table_exists(_ATTR_TABLE):
            op.execute(f"DROP TRIGGER IF EXISTS {_TRG_ATTR} ON {_ATTR_TABLE}")
        if _table_exists(_JOBS_TABLE):
            op.execute(f"DROP TRIGGER IF EXISTS {_TRG_JOB} ON {_JOBS_TABLE}")
        op.execute(f"DROP FUNCTION IF EXISTS {_FN_ATTR_TRIGGER}()")
        op.execute(f"DROP FUNCTION IF EXISTS {_FN_JOB_TRIGGER}()")
        op.execute(
            f"DROP FUNCTION IF EXISTS {_FN_COMPUTE}(TEXT, TEXT, TEXT, TEXT, TEXT, TEXT, TEXT)"
        )
        op.execute(f"DROP INDEX IF EXISTS {_IX_RUN_ITEMS_LATEST}")
        op.execute(f"DROP INDEX IF EXISTS {_IX_RUN_ITEMS_FAILED}")
        op.execute(f"DROP INDEX IF EXISTS {_IX_RUN_ITEMS_ACTIVE}")
        op.execute(f"DROP INDEX IF EXISTS {_IX_JOBS_AI_ENRICHED}")
        if _table_exists(_JOBS_TABLE):
            op.execute(f"ALTER TABLE {_JOBS_TABLE} DROP COLUMN IF EXISTS {_HASH_COLUMN}")
        return

    if _table_exists(_RUN_ITEMS_TABLE):
        op.drop_index(_IX_RUN_ITEMS_LATEST, table_name=_RUN_ITEMS_TABLE, if_exists=True)
        op.drop_index(_IX_RUN_ITEMS_FAILED, table_name=_RUN_ITEMS_TABLE, if_exists=True)
        op.drop_index(_IX_RUN_ITEMS_ACTIVE, table_name=_RUN_ITEMS_TABLE, if_exists=True)
    if _table_exists(_JOBS_TABLE):
        op.drop_index(_IX_JOBS_AI_ENRICHED, table_name=_JOBS_TABLE, if_exists=True)
        if _column_exists(_JOBS_TABLE, _HASH_COLUMN):
            op.drop_column(_JOBS_TABLE, _HASH_COLUMN)
