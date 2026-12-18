"""Canonical Employer grouping, agency detection, operator classification & duplicate folding.

Implements ADR-0008 and ADR-0012:
- Groups immutable Source-scoped ``Company`` rows across Sources and HK/SG onto one global
  ``CanonicalEmployer`` without merging raw source company identities.
- Detects known HK/SG recruitment agencies (``employer_kind = 'agency'``) so agency staffing
  classifications never propagate onto client vacancies.
- Applies operator industry and ``employer_kind`` overrides immediately with zero blocking
  review queue and triggers best-effort Meilisearch resync for all linked source companies.
- Folds suspected cross-source duplicate job postings non-destructively behind a primary card.
"""

from __future__ import annotations

import logging
import math
import re
import unicodedata
from collections.abc import Mapping, Sequence
from datetime import date, datetime
from difflib import SequenceMatcher
from typing import Any, Literal, cast
from uuid import UUID, uuid4

from sqlalchemy import case
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.orm import Session

from app.database import runtime_table_names
from app.data.company_industries import (
    RECRUITMENT_STAFFING_L1_CODE,
    get_industry_seed,
    is_valid_industry_code,
    reconcile_company_industry_taxonomy,
)
from app.models.canonical_employer import CanonicalEmployer, CompanyIndustry
from app.models.company import Company
from app.utils.company_descriptions import (
    company_description_present_clause,
    has_company_description,
)
from app.utils.job_urls import build_job_url
from app.utils.time import utc_now

logger = logging.getLogger(__name__)

_UNSET = object()

EmployerKind = Literal["direct", "agency"]

_TRADEMARK_CHARS_RE = re.compile(r"[®™©]")
_INVISIBLE_UNICODE_RE = re.compile(r"[\u200b-\u200d\ufeff\u00ad]")
_PAREN_QUALIFIERS_RE = re.compile(
    r"\(\s*(?:"
    r"hong\s*kong|hk|h\.k\.|singapore|sg|s\.g\.|"
    r"hong\s*kong\s*(?:&|and)\s*singapore|hk\s*(?:&|and)\s*sg|"
    r"pte\.?|ltd\.?|limited|inc\.?|corp\.?|"
    r"香港|新加坡"
    r")\s*\)",
    re.IGNORECASE,
)
_CJK_SUFFIX_RE = re.compile(
    r"(?:股份有限公司|有限公司|責任公司|香港|新加坡)\s*$"
)
_NON_WORD_RE = re.compile(r"[^\w\u4e00-\u9fff]+", re.UNICODE)
_WHITESPACE_RE = re.compile(r"\s+")

_TRAILING_LEGAL_SUFFIXES: tuple[str, ...] = (
    "private limited",
    "company limited",
    "pte ltd",
    "co ltd",
    "sdn bhd",
    "limited",
    "ltd",
    "incorporated",
    "inc",
    "corporation",
    "corp",
    "llc",
    "llp",
    "plc",
    "gmbh",
    "s a",
    "b v",
    "n v",
    "pte",
)

_TRAILING_REGION_SUFFIXES: tuple[str, ...] = (
    "hong kong",
    "singapore",
    "h k",
    "s g",
    "hk",
    "sg",
)

_KNOWN_AGENCY_PATTERNS: tuple[re.Pattern[str], ...] = tuple(
    re.compile(rf"(?<!\w){re.escape(brand)}(?!\w)", re.IGNORECASE)
    for brand in (
        "robert half",
        "michael page",
        "page personnel",
        "pagegroup",
        "page group",
        "hays",
        "randstad",
        "adecco",
        "kelly services",
        "kellyservices",
        "persolkelly",
        "persol",
        "manpower",
        "manpowergroup",
        "korn ferry",
        "egon zehnder",
        "spencer stuart",
        "russell reynolds",
        "heidrick & struggles",
        "heidrick and struggles",
        "robert walters",
        "walters people",
        "ambition",
        "spring professional",
        "recruit express",
        "recruitfirst",
        "recruit first",
        "searchasia",
        "search asia",
        "jac recruitment",
        "morgan mckinley",
        "morgan philips",
        "morgan philips executive search",
        "hudson",
        "boyden",
        "eames consulting",
        "phaidon international",
        "selby jennings",
        "teksystems",
        "allegis",
        "kforce",
        "charterhouse",
        "connectedgroup",
        "connected group",
        "links international",
        "bo le associates",
        "peoplesearch",
        "people search",
        "good job creations",
        "gmp recruitment",
        "trust recruit",
        "scientec",
        "cornerstone global partners",
        "elliott scott",
        "taylor root",
        "frazer jones",
        "brewer morris",
        "pure search",
        "hydrogen group",
        "nicoll curtin",
        "aston carter",
        "aerotek",
        "akkodis",
        "lee hecht harrison",
        "reeracoen",
        "achieve group",
    )
)

_AGENCY_NAME_KEYWORD_RE = re.compile(
    r"(?:"
    r"\brecruitment\b|\brecruiting\b|\brecruiter(?:s)?\b|\bstaffing\b|"
    r"\bexecutive\s+search\b|\bheadhunt(?:ing|er|ers)?\b|"
    r"\btalent\s+acquisition\s+agency\b|\btalent\s+search\b|"
    r"\bmanpower\s+services\b|\bpersonnel\s+(?:consultancy|agency)\b|"
    r"\bemployment\s+agency\b|\bplacement\s+agency\b|"
    r"\bsearch\s*(?:&|and)\s*selection\b|"
    r"人力資源顧問|獵頭|招聘顧問|職業介紹所|人事顧問"
    r")",
    re.IGNORECASE,
)

_AGENCY_INDUSTRY_HINT_RE = re.compile(
    r"(?:"
    r"\brecruitment\b|\brecruiting\b|\bstaffing\b|\bexecutive\s+search\b|"
    r"\bemployment\s+agency\b|\bheadhunt(?:ing)?\b|"
    r"人力資源顧問|招聘顧問|職業介紹所"
    r")",
    re.IGNORECASE,
)

_SOURCE_INDUSTRY_HINT_RULES: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"\bfintech\b|金融科技", re.IGNORECASE), "fintech_financial_services"),
    (re.compile(r"\binsurance\b|保險", re.IGNORECASE), "fintech_insurance"),
    (re.compile(r"\binvestment\s+bank|投資銀行", re.IGNORECASE), "banking_investment_ib"),
    (re.compile(r"\basset\s+management|\bwealth\s+management|資產管理", re.IGNORECASE), "banking_asset_management"),
    (re.compile(r"\bbank(?:ing)?\b|銀行", re.IGNORECASE), "banking_retail_commercial"),
    (re.compile(r"\bfinancial\s+services\b|金融服務", re.IGNORECASE), "fintech_financial_services"),
    (re.compile(r"\bcyber\s*security\b|\binformation\s+security\b|網絡安全|資訊保安", re.IGNORECASE), "tech_cybersecurity"),
    (re.compile(r"\bartificial\s+intelligence\b|\bmachine\s+learning\b|人工智能", re.IGNORECASE), "ai_generative_ml"),
    (re.compile(r"\bcloud\b|\bdata\s+cent(?:re|er)\b|雲端", re.IGNORECASE), "ai_cloud_infrastructure"),
    (re.compile(r"\bdeveloper\s+tools?\b|\bdevtools\b|\bsdk\b|\bapi\s+platform\b|開發者工具", re.IGNORECASE), "tech_developer_tools"),
    (re.compile(r"\bconsumer\s+internet\b|\bsocial\s+(?:media|network|platform)\b|\bmobile\s+app(?:lication)?s?\b|\bonline\s+platform\b|互聯網平台", re.IGNORECASE), "tech_consumer_internet"),
    (re.compile(r"\bsaas\b|\benterprise\s+software\b|\bsoftware\s+development\b|\bsoftware\b|\berp\b|\bcrm\b|軟件", re.IGNORECASE), "tech_enterprise_saas"),
    (re.compile(r"\bit\s+services?\b|\bsystem\s+integration\b|\bit\s+consulting\b|\bmanaged\s+(?:it\s+)?services?\b|\binformation\s+technology\b|\bit\b|資訊科技", re.IGNORECASE), "tech_it_services"),
    (re.compile(r"\be-?commerce\b|電子商貿|電商", re.IGNORECASE), "ecom_marketplaces"),
    (re.compile(r"\bretail\b|\bluxury\b|零售", re.IGNORECASE), "ecom_omnichannel_retail"),
    (re.compile(r"\bfmcg\b|\bconsumer\s+goods\b|快速消費品", re.IGNORECASE), "ecom_fmcg_consumer"),
    (re.compile(r"\btelecom(?:munication)?s?\b|電訊", re.IGNORECASE), "telecommunications"),
    (re.compile(r"\baccount(?:ing|ancy)\b|\baudit\b|會計|審計", re.IGNORECASE), "prof_accounting_audit"),
    (re.compile(r"\blegal\b|\blaw\s+firm\b|法律|律師", re.IGNORECASE), "prof_legal_compliance"),
    (re.compile(r"\bconsult(?:ing|ancy)\b|顧問", re.IGNORECASE), "consulting_professional_services"),
    (re.compile(r"\bpharma|\bbiotech|製藥|生物科技", re.IGNORECASE), "health_pharma_biotech"),
    (re.compile(r"\bhealthcare\b|\bmedical\b|\bhospital\b|醫療", re.IGNORECASE), "healthcare_biotech"),
    (re.compile(r"\bproperty\b|\breal\s+estate\b|地產|物業", re.IGNORECASE), "property_real_estate"),
    (re.compile(r"\bconstruction\b|\bengineering\b|建築|工程", re.IGNORECASE), "prop_construction_infra"),
    (re.compile(r"\blogistics\b|\bsupply\s+chain\b|\bfreight\b|\bshipping\b|物流|航運", re.IGNORECASE), "logistics_supply_chain"),
    (re.compile(r"\bsemiconductor\b|半導體", re.IGNORECASE), "mfg_semiconductors"),
    (re.compile(r"\bmanufactur(?:ing|er)\b|\belectronics\b|製造", re.IGNORECASE), "manufacturing_hardware"),
    (re.compile(r"\bgaming\b|\bvideo\s+game|遊戲", re.IGNORECASE), "media_gaming_esports"),
    (re.compile(r"\bmedia\b|\bentertainment\b|\badvertising\b|媒體|娛樂", re.IGNORECASE), "media_gaming_entertainment"),
    (re.compile(r"\bhospitality\b|\bhotel\b|\btravel\b|\btourism\b|\bfood\s*(?:&|and)\s*beverage\b|酒店|餐飲|旅遊", re.IGNORECASE), "hospitality_travel"),
    (re.compile(r"\beducation\b|\buniversity\b|\bschool\b|\bedtech\b|教育", re.IGNORECASE), "education_edtech"),
    (re.compile(r"\benergy\b|\butilit(?:y|ies)\b|\brenewable\b|能源|電力", re.IGNORECASE), "energy_sustainability"),
    (re.compile(r"\bgovernment\b|\bpublic\s+sector\b|\bngo\b|\bnon-?profit\b|\bcharity\b|政府|非牟利", re.IGNORECASE), "public_sector_ngo"),
)

_TITLE_NOISE_RE = re.compile(
    r"[\(\[\【]\s*(?:urgent|immediate|immediately\s+available|hk|sg|hong\s*kong|singapore|m/f|f/m|hybrid|remote|5\s*days?)\s*[\)\]\】]",
    re.IGNORECASE,
)
_TITLE_NON_WORD_RE = re.compile(r"[^\w+#.\u4e00-\u9fff]+", re.UNICODE)
_SENIOR_LEVEL_TOKENS = frozenset(
    {"senior", "sr", "lead", "principal", "staff", "head", "director", "vp", "chief", "manager"}
)
_JUNIOR_LEVEL_TOKENS = frozenset(
    {"junior", "jr", "intern", "internship", "graduate", "trainee", "entry"}
)
_SENIORITY_TIER_MAP: dict[str, str] = {
    "intern": "intern",
    "internship": "intern",
    "graduate": "entry",
    "trainee": "entry",
    "entry": "entry",
    "junior": "junior",
    "jr": "junior",
    "associate": "associate",
    "mid": "mid",
    "intermediate": "mid",
    "senior": "senior",
    "sr": "senior",
    "staff": "staff",
    "lead": "lead",
    "principal": "principal",
    "head": "head",
    "manager": "manager",
    "director": "director",
    "vp": "vp",
    "chief": "chief",
}
_LEVEL_TOKEN_MAP: dict[str, str] = {
    "i": "1",
    "ii": "2",
    "iii": "3",
    "iv": "4",
    "v": "5",
    "1": "1",
    "2": "2",
    "3": "3",
    "4": "4",
    "5": "5",
}


def _normalize_unicode_text(value: Any) -> str:
    if value is None or isinstance(value, bool):
        return ""
    normalized = unicodedata.normalize("NFKC", str(value))
    return _INVISIBLE_UNICODE_RE.sub("", normalized).strip()


def normalize_employer_name(name: str | None) -> str:
    """Normalize an employer display name into a stable brand-grouping key.

    Strips legal suffixes (``Ltd``, ``Limited``, ``Pte Ltd``, ``Inc``, ``Corp``,
    ``有限公司``) and HK/SG regional qualifiers so HK and SG entities of the same
    multinational share one global ``CanonicalEmployer``.
    """
    if name is None or isinstance(name, bool):
        return ""
    # Strip trademark symbols before NFKC normalization so "™" (U+2122) is
    # removed rather than folded into the literal word "tm".
    text = _normalize_unicode_text(_TRADEMARK_CHARS_RE.sub(" ", str(name)))
    if not text:
        return ""

    text = _PAREN_QUALIFIERS_RE.sub(" ", text)
    text = text.replace("&", " and ")

    # Iteratively strip trailing CJK legal/regional suffixes while keeping a non-empty base.
    while True:
        stripped = _CJK_SUFFIX_RE.sub("", text).strip()
        if stripped and stripped != text:
            text = stripped
        else:
            break

    text = _NON_WORD_RE.sub(" ", text.lower())
    text = _WHITESPACE_RE.sub(" ", text).strip()
    if not text:
        return ""

    # Iteratively peel trailing legal and HK/SG regional tokens without emptying the key.
    suffixes = _TRAILING_LEGAL_SUFFIXES + _TRAILING_REGION_SUFFIXES
    changed = True
    while changed:
        changed = False
        for suffix in suffixes:
            token = f" {suffix}"
            if text.endswith(token):
                candidate = text[: -len(token)].strip()
                if candidate:
                    text = candidate
                    changed = True
                    break

    return text


def detect_agency_kind(
    name: str | None,
    industry_hint: str | None = None,
) -> EmployerKind:
    """Classify an employer as ``agency`` or ``direct`` from known HK/SG agency patterns."""
    raw_name = _normalize_unicode_text(name)
    if raw_name:
        if _AGENCY_NAME_KEYWORD_RE.search(raw_name):
            return "agency"
        for pattern in _KNOWN_AGENCY_PATTERNS:
            if pattern.search(raw_name):
                return "agency"

    raw_hint = _normalize_unicode_text(industry_hint)
    if raw_hint and _AGENCY_INDUSTRY_HINT_RE.search(raw_hint):
        return "agency"

    return "direct"


def map_source_industry_label_to_code(
    industry_hint: str | None,
    *,
    employer_kind: EmployerKind = "direct",
) -> str | None:
    """Best-effort map a raw Source Industry Label into the 2-level taxonomy."""
    if employer_kind == "agency":
        return RECRUITMENT_STAFFING_L1_CODE

    raw_hint = _normalize_unicode_text(industry_hint)
    if not raw_hint:
        return None
    if is_valid_industry_code(raw_hint):
        return raw_hint
    for pattern, code in _SOURCE_INDUSTRY_HINT_RULES:
        if pattern.search(raw_hint):
            return code
    return None


def effective_job_industry_code(
    canonical_employer: CanonicalEmployer | None,
) -> str | None:
    """Return the Company Industry code allowed to project onto client vacancies (ADR-0012).

    Recruitment agencies NEVER propagate their staffing-sector classification onto client jobs.
    """
    if canonical_employer is None:
        return None
    if canonical_employer.employer_kind == "agency":
        return None
    return canonical_employer.primary_industry_code


def _table_exists(db: Session, table_name: str) -> bool:
    return table_name in runtime_table_names(db)


def _resolve_seeded_industry_code(db: Session, code: str | None) -> str | None:
    if not code or not is_valid_industry_code(code):
        return None
    if not _table_exists(db, CompanyIndustry.__tablename__):
        return None
    existing = db.get(CompanyIndustry, code)
    if existing is not None:
        return code
    return None


def _backfill_employer_from_company(
    employer: CanonicalEmployer,
    company: Company,
    *,
    detected_kind: EmployerKind,
    mapped_industry: str | None,
) -> bool:
    """Fill missing non-overridden employer facts from a linked Source company."""
    changed = False
    has_valid_company_desc = has_company_description(company.ai_description)
    if not has_company_description(employer.ai_description) and has_valid_company_desc:
        employer.ai_description = company.ai_description
        employer.ai_description_updated_at = company.ai_description_updated_at
        changed = True
    if (
        not employer.employer_kind_override_by_operator
        and employer.employer_kind != "agency"
        and detected_kind == "agency"
    ):
        employer.employer_kind = "agency"
        changed = True
        if (
            not employer.industry_override_by_operator
            and employer.primary_industry_code is None
            and mapped_industry is not None
        ):
            employer.primary_industry_code = mapped_industry
    elif (
        not employer.industry_override_by_operator
        and employer.primary_industry_code is None
        and mapped_industry is not None
    ):
        employer.primary_industry_code = mapped_industry
        changed = True
    return changed


def resolve_or_create_canonical_employer(
    db: Session,
    company: Company,
    *,
    auto_commit: bool = False,
) -> CanonicalEmployer | None:
    """Link a Source-scoped ``Company`` row to its global ``CanonicalEmployer`` non-destructively."""
    if not _table_exists(db, CanonicalEmployer.__tablename__):
        return None

    detected_kind = detect_agency_kind(company.name, company.industry)
    mapped_industry = _resolve_seeded_industry_code(
        db,
        map_source_industry_label_to_code(
            company.industry,
            employer_kind=detected_kind,
        ),
    )

    if company.canonical_employer_id is not None:
        existing = db.get(CanonicalEmployer, company.canonical_employer_id)
        if existing is not None:
            if _backfill_employer_from_company(
                existing,
                company,
                detected_kind=detected_kind,
                mapped_industry=mapped_industry,
            ):
                if auto_commit:
                    db.commit()
                    db.refresh(existing)
                else:
                    db.flush()
            return existing

    # Linking a new source company may also contribute a description or
    # classification. Flush first so an empty-key fallback uses the assigned PK.
    db.flush()
    normalized_key = normalize_employer_name(company.name)
    if not normalized_key:
        normalized_key = f"company:{company.id or company.company_id or uuid4()}"

    def lock_matching_employer():
        return (
            db.query(CanonicalEmployer)
            .filter(CanonicalEmployer.normalized_key == normalized_key)
            .populate_existing()
            .with_for_update(key_share=True)
            .one_or_none()
        )

    has_valid_desc = has_company_description(company.ai_description)
    facts: dict[str, Any] = dict(
        canonical_name=str(company.name or "").strip() or normalized_key,
        normalized_key=normalized_key,
        employer_kind=detected_kind,
        primary_industry_code=mapped_industry,
        industry_override_by_operator=False,
        employer_kind_override_by_operator=False,
        ai_description=company.ai_description if has_valid_desc else None,
        ai_description_updated_at=(
            company.ai_description_updated_at if has_valid_desc else None
        ),
    )
    if db.get_bind().dialect.name == "postgresql":
        # A first sighting needs one round trip. A competing source can only win
        # on the normalized key. Leave all of its operator choices untouched and
        # reload under the lock before applying any missing evidence below.
        employer = db.scalar(
            pg_insert(CanonicalEmployer)
            .values(**facts)
            .on_conflict_do_nothing(index_elements=[CanonicalEmployer.normalized_key])
            .returning(CanonicalEmployer)
        )
        created = employer is not None
        if employer is None:
            employer = lock_matching_employer()
            if employer is None:
                raise RuntimeError("Canonical Employer disappeared during linking")
    else:
        employer = lock_matching_employer()
        created = False
        if employer is None:
            candidate = CanonicalEmployer(**facts)
            try:
                with db.begin_nested():
                    db.add(candidate)
                    db.flush()
                employer = candidate
                created = True
            except IntegrityError:
                employer = lock_matching_employer()
                if employer is None:
                    raise
    if not created:
        _backfill_employer_from_company(
            employer,
            company,
            detected_kind=detected_kind,
            mapped_industry=mapped_industry,
        )

    company.canonical_employer = cast(Any, employer)
    if auto_commit:
        db.commit()
        db.refresh(employer)
    else:
        db.flush()
    return employer


def _sync_canonical_employer_jobs_best_effort(
    db: Session,
    canonical_employer_id: UUID,
) -> None:
    from app.search.meilisearch_service import sync_company_jobs_best_effort

    # Called immediately after the operator's commit. Release each page before
    # embeddings and Meilisearch, even for a heavily linked employer.
    cursor = None
    while True:
        try:
            with db.begin():
                query = db.query(Company.id).filter(
                    Company.canonical_employer_id == canonical_employer_id,
                    Company.is_deleted.is_(False),
                )
                if cursor is not None:
                    query = query.filter(Company.id > cursor)
                linked_ids = [row.id for row in query.order_by(Company.id).limit(500)]
        except SQLAlchemyError as exc:
            # This read runs after commit. Its transaction has rolled back, and
            # an index failure cannot revert the operator's classification.
            logger.warning(
                "Cannot enumerate companies for search sync employer=%s error_type=%s",
                canonical_employer_id, type(exc).__name__,
            )
            return
        for linked_company_id in linked_ids:
            try:
                sync_company_jobs_best_effort(db, linked_company_id)
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "Meilisearch resync failed for company %s error_type=%s",
                    linked_company_id, type(exc).__name__,
                )
        if len(linked_ids) < 500:
            return
        cursor = linked_ids[-1]


def update_employer_classification(
    db: Session,
    *,
    company_id_or_canonical_id: UUID,
    primary_industry_code: Any = _UNSET,
    employer_kind: Any = _UNSET,
    operator_override: bool = True,
    trigger_search_sync: bool = True,
    auto_commit: bool = True,
) -> tuple[CanonicalEmployer, Company | None]:
    """Update ``employer_kind`` and/or ``primary_industry_code`` immediately (no review queue)."""
    db.flush()
    company = (
        db.query(Company)
        .filter(Company.id == company_id_or_canonical_id, Company.is_deleted.is_(False))
        .populate_existing()
        .with_for_update(key_share=True)
        .one_or_none()
    )
    if company is not None and company.canonical_employer_id is None:
        employer = resolve_or_create_canonical_employer(db, company, auto_commit=False)
    else:
        employer_id = company.canonical_employer_id if company is not None else company_id_or_canonical_id
        employer = db.get(
            CanonicalEmployer, employer_id, populate_existing=True, with_for_update={"key_share": True},
        )
    if employer is None:
        raise LookupError("Company or CanonicalEmployer not found")
    if company is None:
        missing_expr = case(
            (company_description_present_clause(Company.ai_description), 0),
            else_=1,
        )
        company = (
            db.query(Company)
            .filter(Company.canonical_employer_id == employer.id, Company.is_deleted.is_(False))
            .order_by(missing_expr.asc(), Company.created_at.desc(), Company.id.desc())
            .first()
        )

    if not operator_override:
        # Detection may have started before an operator edit or AI enrichment.
        # An explicitly cleared industry remains protected just like a selected code.
        if employer.employer_kind_override_by_operator:
            employer_kind = _UNSET
        if employer.industry_override_by_operator or employer.primary_industry_code is not None:
            primary_industry_code = _UNSET

    if employer_kind is not _UNSET:
        if not isinstance(employer_kind, str):
            raise ValueError("employer_kind must be 'direct' or 'agency'")
        normalized_kind = employer_kind.strip().lower()
        if normalized_kind not in {"direct", "agency"}:
            raise ValueError("employer_kind must be 'direct' or 'agency'")
        employer.employer_kind = normalized_kind
        if operator_override:
            employer.employer_kind_override_by_operator = True

    if primary_industry_code is not _UNSET:
        if primary_industry_code is None:
            employer.primary_industry_code = None
        elif not isinstance(primary_industry_code, str):
            raise ValueError("primary_industry_code must be a string or null")
        elif primary_industry_code.strip() == "":
            employer.primary_industry_code = None
        else:
            normalized_code = primary_industry_code.strip()
            db_industry = (
                db.get(CompanyIndustry, normalized_code)
                if _table_exists(db, CompanyIndustry.__tablename__)
                else None
            )
            if db_industry is None:
                if is_valid_industry_code(normalized_code):
                    if _table_exists(db, CompanyIndustry.__tablename__):
                        reconcile_company_industry_taxonomy(db)
                        db.flush()
                else:
                    raise ValueError(
                        f"Unknown company industry code: {normalized_code}"
                    )
            employer.primary_industry_code = normalized_code
        if operator_override:
            employer.industry_override_by_operator = True

    if employer_kind is not _UNSET or primary_industry_code is not _UNSET:
        employer.updated_at = utc_now()
    if auto_commit:
        canonical_id = employer.id
        db.commit()
        if trigger_search_sync:
            assert isinstance(canonical_id, UUID)
            _sync_canonical_employer_jobs_best_effort(db, canonical_id)
        db.refresh(employer)
        if company is not None:
            db.refresh(company)
    else:
        db.flush()

    return employer, company


def _extract_attr(item: Any, key: str, default: Any = None) -> Any:
    if isinstance(item, Mapping):
        return item.get(key, default)
    return getattr(item, key, default)


def _normalize_job_title(title: str | None) -> str:
    text = _normalize_unicode_text(title)
    if not text:
        return ""
    text = _TITLE_NOISE_RE.sub(" ", text)
    # Retain technical symbols ('+', '#', '.') so C++ never collapses into C#
    # and Node.js / .NET remain distinct.
    text = _TITLE_NON_WORD_RE.sub(" ", text.lower())
    tokens = [tok.rstrip(".") for tok in text.split() if tok.rstrip(".")]
    return " ".join(tokens)


_DISJOINT_DISCIPLINE_TOKENS = frozenset(
    {
        "frontend",
        "backend",
        "fullstack",
        "ios",
        "android",
        "mobile",
        "devops",
        "sre",
        "qa",
        "sdet",
        "security",
        "data",
        "ml",
        "ai",
    }
)


def _titles_are_suspected_duplicates(
    left_norm: str,
    right_norm: str,
    *,
    threshold: float,
) -> tuple[bool, float]:
    if not left_norm or not right_norm:
        return False, 0.0
    if left_norm == right_norm:
        return True, 1.0

    left_tokens = set(left_norm.split())
    right_tokens = set(right_norm.split())
    if (
        (left_tokens & _SENIOR_LEVEL_TOKENS and right_tokens & _JUNIOR_LEVEL_TOKENS)
        or (right_tokens & _SENIOR_LEVEL_TOKENS and left_tokens & _JUNIOR_LEVEL_TOKENS)
    ):
        return False, 0.0

    left_disciplines = left_tokens & _DISJOINT_DISCIPLINE_TOKENS
    right_disciplines = right_tokens & _DISJOINT_DISCIPLINE_TOKENS
    if left_disciplines != right_disciplines:
        return False, 0.0

    # Guard mismatched symbol-bearing technical tokens (e.g. C++ vs C#, F# vs C#).
    left_symbol_tokens = {tok for tok in left_tokens if "+" in tok or "#" in tok}
    right_symbol_tokens = {tok for tok in right_tokens if "+" in tok or "#" in tok}
    if left_symbol_tokens != right_symbol_tokens:
        return False, 0.0
    left_dot_tokens = {tok for tok in left_tokens if "." in tok}
    right_dot_tokens = {tok for tok in right_tokens if "." in tok}
    if left_dot_tokens and right_dot_tokens and left_dot_tokens != right_dot_tokens:
        return False, 0.0

    # Guard mismatched seniority/tier tokens (e.g. Senior/Staff/Lead/Principal vs unmarked)
    # and Roman/numeric level markers (I/II/III/1/2/3).
    left_tiers = {
        _SENIORITY_TIER_MAP[tok] for tok in left_tokens if tok in _SENIORITY_TIER_MAP
    }
    right_tiers = {
        _SENIORITY_TIER_MAP[tok] for tok in right_tokens if tok in _SENIORITY_TIER_MAP
    }
    if left_tiers != right_tiers:
        return False, 0.0

    left_levels = {
        _LEVEL_TOKEN_MAP[tok] for tok in left_tokens if tok in _LEVEL_TOKEN_MAP
    }
    right_levels = {
        _LEVEL_TOKEN_MAP[tok] for tok in right_tokens if tok in _LEVEL_TOKEN_MAP
    }
    if left_levels != right_levels:
        return False, 0.0

    ratio = SequenceMatcher(None, left_norm, right_norm).ratio()
    union = left_tokens | right_tokens
    jaccard = len(left_tokens & right_tokens) / len(union) if union else 0.0
    similarity = max(ratio, jaccard)
    return similarity >= threshold, round(similarity, 4)


def _extract_employer_bucket(item: Any) -> str | None:
    canonical_id = _extract_attr(item, "canonical_employer_id")
    company_obj = _extract_attr(item, "company")
    if canonical_id is None and company_obj is not None:
        canonical_id = _extract_attr(company_obj, "canonical_employer_id")
    if canonical_id is not None and not isinstance(canonical_id, bool):
        normalized_ce_id = str(canonical_id).strip().lower()
        if normalized_ce_id:
            try:
                normalized_ce_id = str(UUID(normalized_ce_id))
            except ValueError:
                pass
            return f"ce:{normalized_ce_id}"

    company_name = (
        _extract_attr(item, "canonical_employer_name")
        or _extract_attr(item, "company_name")
        or (_extract_attr(company_obj, "name") if company_obj is not None else None)
    )
    normalized_company = normalize_employer_name(company_name)
    if normalized_company:
        return f"name:{normalized_company}"
    return None


def _format_optional_posted_date(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    cleaned = str(value).strip()
    return cleaned or None


def _normalized_source_site(item: Any) -> str:
    raw = _extract_attr(item, "source_site")
    if raw is None or isinstance(raw, bool):
        return "jobsdb"
    return str(raw).strip().lower() or "jobsdb"


def _normalized_country_code(item: Any) -> str:
    raw = _extract_attr(item, "country_code")
    if raw is None or isinstance(raw, bool):
        return "HK"
    return str(raw).strip().upper() or "HK"


def _normalized_original_job_url(
    item: Any,
    *,
    source_site: str,
    job_id: Any,
) -> str | None:
    raw_url = _extract_attr(item, "original_job_url")
    cleaned = raw_url.strip() if isinstance(raw_url, str) else ""
    return cleaned or build_job_url(source_site, job_id)


def _build_alternate_source_entry(item: Any, *, similarity: float) -> dict[str, Any]:
    raw_id = _extract_attr(item, "id")
    source_site = _normalized_source_site(item)
    job_id = _extract_attr(item, "job_id")
    original_job_url = _normalized_original_job_url(
        item, source_site=source_site, job_id=job_id
    )
    posted_date = _format_optional_posted_date(_extract_attr(item, "posted_date"))
    return {
        "id": str(raw_id) if raw_id is not None else None,
        "job_id": job_id,
        "source_site": source_site,
        "title": _extract_attr(item, "title"),
        "country_code": _normalized_country_code(item),
        "original_job_url": original_job_url,
        "posted_date": posted_date,
        "similarity": similarity,
    }


def _serialize_folded_primary(
    item: Any,
    *,
    alternate_sources: list[dict[str, Any]],
) -> dict[str, Any]:
    if isinstance(item, Mapping):
        payload = dict(item)
        payload["alternate_sources"] = list(alternate_sources)
        payload["suspected_duplicates"] = list(alternate_sources)
        return payload

    raw_id = _extract_attr(item, "id")
    company_obj = _extract_attr(item, "company")
    canonical_id = _extract_attr(item, "canonical_employer_id")
    if canonical_id is None and company_obj is not None:
        canonical_id = _extract_attr(company_obj, "canonical_employer_id")
    source_site = _normalized_source_site(item)
    job_id = _extract_attr(item, "job_id")
    return {
        "job": item,
        "id": str(raw_id) if raw_id is not None else None,
        "job_id": job_id,
        "source_site": source_site,
        "title": _extract_attr(item, "title"),
        "country_code": _normalized_country_code(item),
        "company_name": (
            _extract_attr(item, "company_name")
            or (_extract_attr(company_obj, "name") if company_obj is not None else None)
        ),
        "canonical_employer_id": str(canonical_id) if canonical_id is not None else None,
        "original_job_url": _normalized_original_job_url(
            item, source_site=source_site, job_id=job_id
        ),
        "posted_date": _format_optional_posted_date(_extract_attr(item, "posted_date")),
        "alternate_sources": list(alternate_sources),
        "suspected_duplicates": list(alternate_sources),
    }


def fold_suspected_cross_source_duplicates(
    jobs: Sequence[Any],
    *,
    title_similarity_threshold: float = 0.84,
) -> list[dict[str, Any]]:
    """Non-destructively fold suspected cross-source duplicate jobs behind one primary item.

    A job is folded behind an earlier primary job only when ALL of the following hold:
    - Same ``canonical_employer_id`` (or same normalized company name when unlinked)
    - Same ``country_code`` (HK and SG postings are never folded together)
    - Different ``source_site`` (cross-source duplicate association)
    - Normalized title similarity >= ``title_similarity_threshold``
    """
    if (
        isinstance(title_similarity_threshold, bool)
        or not math.isfinite(title_similarity_threshold)
        or title_similarity_threshold <= 0.0
        or title_similarity_threshold > 1.0
    ):
        raise ValueError("title_similarity_threshold must be a finite float in (0, 1]")

    clusters: list[dict[str, Any]] = []

    for job in jobs:
        source_site = _normalized_source_site(job)
        country_code = _normalized_country_code(job)
        employer_bucket = _extract_employer_bucket(job)
        normalized_title = _normalize_job_title(_extract_attr(job, "title"))

        matched_cluster: dict[str, Any] | None = None
        matched_similarity = 0.0

        if employer_bucket and normalized_title:
            for cluster in clusters:
                if (
                    cluster["employer_bucket"] != employer_bucket
                    or cluster["country_code"] != country_code
                    or source_site in cluster["source_sites"]
                ):
                    continue
                is_dup, similarity = _titles_are_suspected_duplicates(
                    cluster["normalized_title"],
                    normalized_title,
                    threshold=title_similarity_threshold,
                )
                if is_dup and similarity > matched_similarity:
                    matched_cluster = cluster
                    matched_similarity = similarity

        if matched_cluster is not None:
            matched_cluster["source_sites"].add(source_site)
            matched_cluster["alternates"].append(
                _build_alternate_source_entry(job, similarity=matched_similarity)
            )
        else:
            clusters.append(
                {
                    "primary": job,
                    "employer_bucket": employer_bucket,
                    "country_code": country_code,
                    "normalized_title": normalized_title,
                    "source_sites": {source_site},
                    "alternates": [],
                }
            )

    return [
        _serialize_folded_primary(
            cluster["primary"],
            alternate_sources=cluster["alternates"],
        )
        for cluster in clusters
    ]


class CanonicalEmployerService:
    """Service facade for Canonical Employer resolution, overrides, and duplicate folding."""

    def __init__(self, db: Session):
        self.db = db

    def resolve_or_create(
        self,
        company: Company,
        *,
        auto_commit: bool = False,
    ) -> CanonicalEmployer | None:
        return resolve_or_create_canonical_employer(
            self.db,
            company,
            auto_commit=auto_commit,
        )

    def update_classification(
        self,
        *,
        company_id_or_canonical_id: UUID,
        primary_industry_code: Any = _UNSET,
        employer_kind: Any = _UNSET,
        operator_override: bool = True,
        trigger_search_sync: bool = True,
        auto_commit: bool = True,
    ) -> tuple[CanonicalEmployer, Company | None]:
        return update_employer_classification(
            self.db,
            company_id_or_canonical_id=company_id_or_canonical_id,
            primary_industry_code=primary_industry_code,
            employer_kind=employer_kind,
            operator_override=operator_override,
            trigger_search_sync=trigger_search_sync,
            auto_commit=auto_commit,
        )

    @staticmethod
    def normalize_name(name: str | None) -> str:
        return normalize_employer_name(name)

    @staticmethod
    def detect_kind(
        name: str | None,
        industry_hint: str | None = None,
    ) -> EmployerKind:
        return detect_agency_kind(name, industry_hint=industry_hint)

    @staticmethod
    def fold_duplicates(
        jobs: Sequence[Any],
        *,
        title_similarity_threshold: float = 0.84,
    ) -> list[dict[str, Any]]:
        return fold_suspected_cross_source_duplicates(
            jobs,
            title_similarity_threshold=title_similarity_threshold,
        )

    @staticmethod
    def get_industry_labels(code: str | None) -> tuple[str | None, str | None]:
        seed = get_industry_seed(code)
        if seed is None:
            return None, None
        return seed.name_en, seed.name_zh_hk


__all__ = [
    "CanonicalEmployerService",
    "EmployerKind",
    "detect_agency_kind",
    "effective_job_industry_code",
    "fold_suspected_cross_source_duplicates",
    "map_source_industry_label_to_code",
    "normalize_employer_name",
    "resolve_or_create_canonical_employer",
    "update_employer_classification",
]
