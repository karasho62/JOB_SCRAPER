"""HKSAR Civil Service Bureau (CSB) Government Job Vacancies OpenData connector."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date
import math
import re
from typing import Any

import httpx

from app.sources.connectors.ecosystems.feed import PublicFeedConnector
from app.scraper.isolated_worker_pool import run_worker_io
from app.sources.connectors.base import (
    ConnectorCategory,
    ListingCard,
    ListingPageResult,
    clean_text,
    html_to_text,
    stable_slug_id,
)
from app.sources.connectors.boards._evidence_helpers import (
    extract_raw_employment_tokens,
    merge_classification_paths,
)

CSB_FEED_EN_URL = (
    "https://www.csb.gov.hk/datagovhk/gov-vacancies/gov-job-vacancies-en.json"
)
CSB_FEED_TC_URL = (
    "https://www.csb.gov.hk/datagovhk/gov-vacancies/gov-job-vacancies-tc.json"
)
CSB_DETAIL_URL_TEMPLATE = (
    "https://csboa2.csb.gov.hk/csboa/jve/JVE_003.action?jobid={job_id}"
)

CSB_CATEGORIES: tuple[tuple[str, str], ...] = (
    ("all", "All Government Vacancies"),
    ("civil_service", "Civil Service Vacancies"),
    ("non_civil_service", "Non-Civil Service Vacancies"),
)

_CATEGORY_LABEL_BY_ID: dict[str, str] = dict(CSB_CATEGORIES)


def _normalize_multiline(value: Any) -> str | None:
    if value is None:
        return None
    raw = str(value).strip()
    if not raw:
        return None
    if "<" in raw and ">" in raw:
        return html_to_text(raw)
    lines = [" ".join(line.split()) for line in raw.replace("\r\n", "\n").splitlines()]
    # Collapse consecutive blank lines while preserving paragraph separation.
    out: list[str] = []
    prev_blank = False
    for line in lines:
        if not line:
            if not prev_blank and out:
                out.append("")
            prev_blank = True
        else:
            out.append(line)
            prev_blank = False
    while out and not out[-1]:
        out.pop()
    return "\n".join(out) or None


def _is_civil_service(vacancy: Mapping[str, Any]) -> bool:
    raw = str(vacancy.get("iscs") or "").strip().upper()
    return raw in {"Y", "YES", "TRUE", "1"}


def _format_currency_prefix(raw_ccy: Any) -> str:
    cleaned = clean_text(raw_ccy)
    if not cleaned:
        # Preserve missing currency metadata as bare "$" per CONTEXT.md.
        return "$"
    upper = cleaned.upper()
    if upper in {"HKD$", "HKD", "HK$"}:
        return "HK$"
    return cleaned


def _format_number(value: Any) -> str | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return clean_text(value)
    if not math.isfinite(num) or num <= 0:
        return None
    if num.is_integer():
        return f"{int(num):,}"
    return f"{num:,.2f}".rstrip("0").rstrip(".")


def format_csb_salary(vacancy: Mapping[str, Any]) -> str | None:
    """Format compact salary range text from CSB entrypay or structured minpay fields."""
    entry_pay = _normalize_multiline(vacancy.get("entrypay"))
    if entry_pay:
        compact = "; ".join(
            line.strip() for line in entry_pay.splitlines() if line.strip()
        )
        return compact[:240] if len(compact) > 240 else compact

    for amount_key, ccy_key, unit in (
        ("minpaym", "ccym", "per month"),
        ("minpayh", "ccyh", "per hour"),
        ("minpayd", "ccyd", "per day"),
    ):
        formatted_amt = _format_number(vacancy.get(amount_key))
        if formatted_amt:
            prefix = _format_currency_prefix(vacancy.get(ccy_key))
            return f"{prefix}{formatted_amt} {unit}"
    return None


def _infer_csb_employment_type(vacancy: Mapping[str, Any]) -> str:
    if _is_civil_service(vacancy):
        return "Full-time, Civil Service"
    combined = " ".join(
        str(vacancy.get(k) or "") for k in ("appterm", "entrypay", "jobname")
    ).lower()
    has_ft = "full-time" in combined or "full time" in combined
    has_pt = "part-time" in combined or "part time" in combined
    if has_ft and has_pt:
        return "Full-time / Part-time, Contract"
    if has_pt:
        return "Part-time, Contract"
    return "Contract (Non-Civil Service)"


def _format_closing_date(raw_enddate: Any) -> str | None:
    cleaned = clean_text(raw_enddate)
    if not cleaned:
        return None
    if cleaned.startswith("2099-"):
        return "Open until filled (no fixed closing date)"
    return cleaned


def build_csb_description(vacancy: Mapping[str, Any]) -> str:
    """Construct full structured job description from CSB vacancy JSON fields."""
    sections: list[str] = []

    dept = clean_text(vacancy.get("deptnamejve"))
    division = clean_text(vacancy.get("division"))
    post_kind = "Civil Service" if _is_civil_service(vacancy) else "Non-Civil Service Contract"
    header_lines: list[str] = [f"Appointment Type: {post_kind}"]
    if dept:
        header_lines.append(f"Department: {dept}")
    if division:
        header_lines.append(f"Division: {division}")

    academic = vacancy.get("academic")
    if isinstance(academic, list):
        acad_items = [text for x in academic if (text := clean_text(x))]
        if acad_items:
            header_lines.append(f"Academic Level: {', '.join(acad_items)}")
    elif clean_text(academic):
        header_lines.append(f"Academic Level: {clean_text(academic)}")

    exp_from = vacancy.get("expfrom")
    exp_to = vacancy.get("expto")
    if exp_from is not None and str(exp_from).strip() not in {"", "0"}:
        if exp_to is not None and str(exp_to).strip():
            header_lines.append(f"Experience Required: {exp_from} - {exp_to} year(s)")
        else:
            header_lines.append(f"Experience Required: {exp_from}+ year(s)")

    closing = _format_closing_date(vacancy.get("enddate"))
    if closing:
        header_lines.append(f"Closing Date: {closing}")

    sections.append("\n".join(header_lines))

    entry_pay = _normalize_multiline(vacancy.get("entrypay"))
    if entry_pay:
        sections.append(f"Salary / Entry Pay:\n{entry_pay}")

    duties = _normalize_multiline(vacancy.get("duties"))
    if duties:
        sections.append(f"Duties:\n{duties}")

    entreq = _normalize_multiline(vacancy.get("entreq"))
    ernotes = _normalize_multiline(vacancy.get("ernotes"))
    if entreq and ernotes:
        sections.append(f"Entry Requirements:\n{entreq}\n\nNotes:\n{ernotes}")
    elif entreq:
        sections.append(f"Entry Requirements:\n{entreq}")
    elif ernotes:
        sections.append(f"Entry Requirement Notes:\n{ernotes}")

    appterm = _normalize_multiline(vacancy.get("appterm"))
    if appterm:
        sections.append(f"Terms of Appointment:\n{appterm}")

    benefit = _normalize_multiline(vacancy.get("benefit"))
    if benefit:
        sections.append(f"Fringe Benefits:\n{benefit}")

    appmethod = _normalize_multiline(vacancy.get("appmethod"))
    if appmethod:
        sections.append(f"How to Apply:\n{appmethod}")

    enq_parts: list[str] = []
    enq_addr = clean_text(vacancy.get("enqaddr"))
    enq_tel = clean_text(vacancy.get("enqtel"))
    if enq_addr:
        enq_parts.append(f"Address: {enq_addr}")
    if enq_tel:
        enq_parts.append(f"Telephone: {enq_tel}")
    if enq_parts:
        sections.append("Enquiries:\n" + "\n".join(enq_parts))

    appnotes = _normalize_multiline(vacancy.get("appnotes"))
    if appnotes:
        sections.append(f"General Notes:\n{appnotes}")

    return "\n\n".join(section for section in sections if section).strip()


def extract_csb_vacancies(
    raw_payload: Any,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Extract vacancy dicts and feed metadata from CSB gov-job-vacancies JSON."""
    meta: dict[str, Any] = {}
    vacancies: list[dict[str, Any]] = []

    if isinstance(raw_payload, Mapping):
        common = raw_payload.get("common")
        if isinstance(common, list):
            found_vacancies_list = False
            for entry in common:
                if not isinstance(entry, Mapping):
                    continue
                if isinstance(entry.get("vacancies"), list):
                    found_vacancies_list = True
                    vacancies.extend(
                        dict(v) for v in entry["vacancies"] if isinstance(v, Mapping)
                    )
                else:
                    for key, val in entry.items():
                        if key != "vacancies":
                            meta[str(key)] = val
            if not found_vacancies_list:
                raise ValueError("gov_csb returned a feed without a vacancies array")
        elif isinstance(common, Mapping):
            if not isinstance(common.get("vacancies"), list):
                raise ValueError("gov_csb returned a feed without a vacancies array")
            vacancies.extend(
                dict(v) for v in common["vacancies"] if isinstance(v, Mapping)
            )
        elif isinstance(raw_payload.get("vacancies"), list):
            vacancies.extend(
                dict(v) for v in raw_payload["vacancies"] if isinstance(v, Mapping)
            )
        else:
            raise ValueError("gov_csb returned an invalid vacancy feed")
    elif isinstance(raw_payload, list):
        vacancies.extend(dict(v) for v in raw_payload if isinstance(v, Mapping))
    else:
        raise ValueError("gov_csb returned an invalid vacancy feed")

    # Some versions attach metadata to the same object as the vacancies.
    if isinstance(raw_payload, Mapping):
        common = raw_payload.get("common", raw_payload)
        entries = common if isinstance(common, list) else [common]
        for entry in (e for e in entries if isinstance(e, Mapping)):
            for key in ("language", "timestamp", "total", "totalCount"):
                if key in entry:
                    meta[key] = entry[key]
        for key in ("total", "totalCount"):
            if key in raw_payload:
                meta[key] = raw_payload[key]
            value = str(meta.get(key, "")).strip().replace(",", "")
            if value.isdecimal() and int(value) != len(vacancies):
                raise ValueError("gov_csb feed total disagrees with the vacancy array")
    return vacancies, meta


@dataclass(frozen=True)
class _CivilServiceFeed:
    vacancies: list[dict[str, Any]]
    metadata: dict[str, Any]


def _decode_feed(payload: Any) -> _CivilServiceFeed:
    return _CivilServiceFeed(*extract_csb_vacancies(payload))


def _iso_day(raw: Any) -> date | None:
    try:
        return date.fromisoformat(str(raw or "").strip()[:10])
    except ValueError:
        return None


def parse_csb_feed(
    raw_payload: Any,
    *,
    category_native_id: str = "all",
    classification_id: str | None = None,
    classification_name: str | None = None,
) -> ListingPageResult:
    """Parse CSB OpenData JSON feed into feed-complete ListingCard items."""
    feed = raw_payload if isinstance(raw_payload, _CivilServiceFeed) else _decode_feed(raw_payload)
    vacancies, feed_meta = feed.vacancies, feed.metadata
    if not vacancies:
        return ListingPageResult(cards=[], has_more=False, next_page=None, total_count=0)

    normalized_cat = str(category_native_id or "all").strip().lower() or "all"
    resolved_cls_id = (
        str(classification_id).strip()
        if classification_id
        else f"gov_csb:{normalized_cat}"
    )
    if not resolved_cls_id.startswith("gov_csb:"):
        resolved_cls_id = f"gov_csb:{resolved_cls_id}"
    resolved_cls_name = (
        clean_text(classification_name)
        or _CATEGORY_LABEL_BY_ID.get(normalized_cat)
        or normalized_cat
    )

    cards: list[ListingCard] = []
    seen_ids: set[str] = set()

    for vac in vacancies:
        if not isinstance(vac, Mapping):
            continue
        is_cs = _is_civil_service(vac)
        if normalized_cat == "civil_service" and not is_cs:
            continue
        if normalized_cat == "non_civil_service" and is_cs:
            continue

        title = clean_text(vac.get("jobname"))
        if not title:
            continue

        raw_job_id = vac.get("jobid")
        if raw_job_id is not None and str(raw_job_id).strip():
            source_job_id = re.sub(r"\s+", "", str(raw_job_id).strip())
        else:
            source_job_id = stable_slug_id(
                "gov_csb",
                vac.get("deptnamejve"),
                title,
                vac.get("pubdate"),
            )

        if source_job_id in seen_ids:
            continue
        seen_ids.add(source_job_id)

        source_url = CSB_DETAIL_URL_TEMPLATE.format(job_id=source_job_id)
        company_name = clean_text(vac.get("deptnamejve")) or "HKSAR Government"
        salary_range = format_csb_salary(vac)
        employment_type = _infer_csb_employment_type(vac)
        posted_date = clean_text(vac.get("pubdate"))
        start = _iso_day(posted_date)
        end = _iso_day(vac.get("enddate"))
        if start and end and end < start:
            raise ValueError("gov_csb vacancy closes before its publication date")
        description = build_csb_description(vac)

        item_cls_id = (
            f"gov_csb:{'civil_service' if is_cs else 'non_civil_service'}"
            if normalized_cat == "all"
            else resolved_cls_id
        )
        item_cls_name = (
            _CATEGORY_LABEL_BY_ID["civil_service" if is_cs else "non_civil_service"]
            if normalized_cat == "all"
            else resolved_cls_name
        )

        emp_labels = extract_raw_employment_tokens(
            employment_type,
            vac.get("appterm"),
        )
        cls_paths = merge_classification_paths(
            "gov_csb",
            base_id=resolved_cls_id,
            base_name=resolved_cls_name,
            extra=[(item_cls_id, item_cls_name)],
        )
        raw_card_data: dict[str, Any] = {
            "jobid": raw_job_id,
            "iscs": vac.get("iscs"),
            "division": clean_text(vac.get("division")),
            "depturl": clean_text(vac.get("depturl")),
            "onlineformurl": clean_text(vac.get("onlineformurl")),
            "enddate": clean_text(vac.get("enddate")),
            "valid_through": end.isoformat() if end and end.year != 2099 else None,
            "enqtel": clean_text(vac.get("enqtel")),
            "enqaddr": clean_text(vac.get("enqaddr")),
            "academic": vac.get("academic"),
            "expfrom": vac.get("expfrom"),
            "expto": vac.get("expto"),
            "minpaym": vac.get("minpaym"),
            "minpayh": vac.get("minpayh"),
            "minpayd": vac.get("minpayd"),
            "feed_timestamp": feed_meta.get("timestamp"),
            "feed_language": feed_meta.get("language"),
        }
        if emp_labels:
            raw_card_data["employment_types"] = emp_labels
        if cls_paths:
            raw_card_data["source_classifications"] = cls_paths

        cards.append(
            ListingCard(
                source_job_id=source_job_id,
                source_url=source_url,
                title=title,
                company_name=company_name,
                location="Hong Kong",
                salary_range=salary_range,
                employment_type=employment_type,
                posted_date=posted_date,
                description=description,
                source_classification_id=item_cls_id,
                source_classification_name=item_cls_name,
                source_industry_label="Government / Public Sector",
                raw_data=raw_card_data,
                has_full_detail=True,
            )
        )

    return ListingPageResult(
        cards=cards,
        has_more=False,
        next_page=None,
        total_count=len(cards),
    )


class GovCSBConnector(PublicFeedConnector[_CivilServiceFeed]):
    """HTTP-only feed-complete connector for HKSAR Civil Service Bureau OpenData JSON."""

    source_site = "gov_csb"
    payload_hydrates_detail = True
    allowed_hosts = ("csb.gov.hk",)

    def categories(self) -> tuple[ConnectorCategory, ...]:
        return tuple(
            ConnectorCategory(
                native_id=native_id,
                label=label,
                query_kind="all" if native_id == "all" else "category",
                country_code="HK",
            )
            for native_id, label in CSB_CATEGORIES
        )

    async def fetch_listing_page(
        self,
        client: httpx.AsyncClient,
        target: Mapping[str, Any],
        page: int,
        *,
        browser_runner: Any = None,
    ) -> ListingPageResult:
        del browser_runner
        if page > 1:
            return ListingPageResult(cards=[], has_more=False, next_page=None)

        native_id = str(target.get("native_id") or "all").strip() or "all"
        classification_id = str(
            target.get("classification_id") or f"{self.source_site}:{native_id}"
        )
        classification_name = clean_text(target.get("classification_name"))

        return await run_worker_io(
            parse_csb_feed,
            await self.load_feed(client),
            category_native_id=native_id,
            classification_id=classification_id,
            classification_name=classification_name,
        )

    async def _download(self, client: httpx.AsyncClient) -> _CivilServiceFeed:
        payload = await self.get_json(client, CSB_FEED_EN_URL)
        return await run_worker_io(_decode_feed, payload)
