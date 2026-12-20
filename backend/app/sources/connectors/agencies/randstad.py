"""Randstad Hong Kong recruitment agency connector (ADR-0012 + ADR-0017)."""

from __future__ import annotations

from collections.abc import Mapping
import re
from typing import Any, TYPE_CHECKING

from bs4 import BeautifulSoup
import httpx

from app.sources.connectors.agency_base import RecruitmentAgencyConnector
from app.scraper.isolated_worker_pool import run_worker_io
from app.sources.connectors.base import (
    ConnectorCategory,
    JobDetailData,
    ListingCard,
    ListingPageResult,
    SourceBlockedError,
    clean_text,
    extract_active_pagination_page,
    extract_main_description,
    normalize_url,
    parse_json_ld_to_detail,
    stable_slug_id,
)
from app.sources.connectors.agencies._detail_guards import (
    extract_raw_employment_tokens,
    merge_classification_paths,
    validate_detail_html_and_description,
)
from app.sources.connectors.detail_identity import select_detail_posting

if TYPE_CHECKING:
    from app.sources.connectors.browser_runner import GenericBrowserSourceRunner

BASE_URL = "https://www.randstad.com.hk"
DEFAULT_LISTING_PATH = "/jobs/"
PAGE_SIZE_HINT = 30

_JOB_ID_FROM_URL_RE = re.compile(r"_(\d{5,})/?(?:[?#].*)?$")
_FAV_ID_RE = re.compile(r"fav-(\d+)")
_COUNT_RE = re.compile(r"([\d,]+)\s+jobs?", re.IGNORECASE)
_PAGE_NUM_RE = re.compile(r"/page-(\d+)/?")
_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@randstad[A-Za-z0-9.-]*", re.IGNORECASE)

RANDSTAD_CATEGORIES: tuple[tuple[str, str, str], ...] = (
    ("accounting_finance", "Accounting & Finance", "/jobs/s-accounting-finance/"),
    (
        "administration_business_support",
        "Administration & Business Support",
        "/jobs/s-administration-business-support/",
    ),
    (
        "banking_financial_services",
        "Banking & Financial Services",
        "/jobs/s-banking-financial-services/",
    ),
    ("human_resources", "Human Resources", "/jobs/s-human-resources/"),
    (
        "information_technology",
        "Information Technology",
        "/jobs/s-information-technology/",
    ),
    ("insurance", "Insurance", "/jobs/s-insurance/"),
    ("legal", "Legal", "/jobs/s-legal/"),
    ("life_sciences", "Life Sciences", "/jobs/s-life-sciences/"),
    (
        "marketing_digital_pr",
        "Marketing, Digital & PR",
        "/jobs/s-marketing-digital-pr/",
    ),
    ("retail", "Retail & Customer Service", "/jobs/s-retail/"),
    ("sales", "Sales", "/jobs/s-sales/"),
    (
        "construction_property",
        "Construction & Property",
        "/jobs/s-construction-property/",
    ),
    ("engineering", "Engineering", "/jobs/s-engineering/"),
    (
        "sourcing_procurement",
        "Sourcing & Procurement",
        "/jobs/s-sourcing-procurement/",
    ),
    ("supply_chain", "Supply Chain", "/jobs/s-supply-chain/"),
    ("education_ngo", "Education & NGO", "/jobs/s-education-ngo/"),
)


def _extract_randstad_job_id(url: str, card_node: Any = None) -> str | None:
    match = _JOB_ID_FROM_URL_RE.search(url or "")
    if match:
        return match.group(1)
    if card_node is not None:
        fav_btn = card_node.select_one('button[id^="fav-"]')
        if fav_btn is not None:
            fav_match = _FAV_ID_RE.search(str(fav_btn.get("id") or ""))
            if fav_match:
                return fav_match.group(1)
    return None


def _clean_posted_date(raw: str | None) -> str | None:
    text = clean_text(raw)
    if not text:
        return None
    return re.sub(r"^posted\s+", "", text, flags=re.IGNORECASE).strip() or text


def _extract_total_count(soup: BeautifulSoup) -> int | None:
    header = soup.select_one("h1.sortbar__count, .sortbar__count")
    if header is None:
        return None
    match = _COUNT_RE.search(header.get_text(" ", strip=True))
    if not match:
        return None
    digits = match.group(1).replace(",", "")
    return int(digits) if digits.isdigit() else None


def _has_next_page(soup: BeautifulSoup, *, page: int, total_count: int | None, card_count: int) -> bool:
    return _has_next_control(
        soup, page=page, total_count=total_count, card_count=card_count,
        active_page=extract_active_pagination_page(soup),
    )


def _has_next_control(
    soup: BeautifulSoup, *, page: int, total_count: int | None,
    card_count: int, active_page: int | None,
) -> bool:
    if not card_count or (active_page is not None and active_page != page):
        return False
    for anchor in soup.select('a[href*="/page-"], a[rel="next"]'):
        if (anchor.has_attr("disabled") or anchor.get("aria-disabled") == "true"
                or "disabled" in (anchor.get("class") or [])
                or (anchor.parent and "disabled" in (anchor.parent.get("class") or []))):
            continue
        href = str(anchor.get("href") or "")
        match = _PAGE_NUM_RE.search(href)
        if match:
            if int(match.group(1)) > page:
                return True
            continue
        rel = anchor.get("rel")
        has_next_rel = (isinstance(rel, list) and "next" in rel) or (
            isinstance(rel, str) and "next" in rel.split()
        )
        if has_next_rel and href and not href.startswith("#"):
            return True
    if total_count is not None and card_count > 0:
        return (page * PAGE_SIZE_HINT) < total_count
    return False


def _infer_work_arrangement(*values: str | None) -> str | None:
    combined = " ".join(v for v in values if v).lower()
    if not combined:
        return None
    if "hybrid" in combined:
        return "Hybrid"
    if any(token in combined for token in ("work from home", "wfh", "remote")):
        return "Remote"
    return None


class RandstadHKConnector(RecruitmentAgencyConnector):
    """HTTP connector for Randstad Hong Kong (SSR HTML + Schema.org JobPosting detail)."""

    source_site = "randstad"
    canonical_agency_name = "Randstad"

    def categories(self) -> tuple[ConnectorCategory, ...]:
        return tuple(
            ConnectorCategory(
                native_id=native_id,
                label=label,
                query_kind="specialism",
                url_path=url_path,
                country_code="HK",
            )
            for native_id, label, url_path in RANDSTAD_CATEGORIES
        )

    def _resolve_target(self, target: Mapping[str, Any]) -> tuple[str, str, str]:
        raw_native = str(target.get("native_id") or "").strip()
        if raw_native.startswith(f"{self.source_site}:"):
            raw_native = raw_native.split(":", 1)[1]
        cat_by_id = {cat.native_id: cat for cat in self.categories()}
        matched = cat_by_id.get(raw_native)

        native_id = raw_native or "all"
        url_path = str(target.get("url_path") or "").strip()
        if not url_path:
            url_path = matched.url_path if matched and matched.url_path else DEFAULT_LISTING_PATH

        raw_label = clean_text(target.get("classification_name"))
        if raw_label and raw_label != raw_native:
            label = raw_label
        elif matched is not None:
            label = matched.label
        else:
            label = raw_label or "All Specialisms"
        return native_id, label, url_path

    def build_listing_url(self, url_path: str, page: int) -> str:
        clean_path = "/" + url_path.strip("/") + "/"
        if page > 1:
            clean_path = f"{clean_path}page-{page}/"
        return normalize_url(clean_path, BASE_URL)

    def parse_listing_html(
        self,
        raw_html: str,
        *,
        classification_native_id: str,
        classification_label: str,
        page: int,
    ) -> ListingPageResult:
        soup = BeautifulSoup(raw_html, "html.parser")
        items = soup.select('li.cards__item, li[data-rs-card="true"]')

        cards: list[ListingCard] = []
        seen_ids: set[str] = set()

        for item in items:
            link = item.select_one("a.cards__link[href]") or item.select_one('h3 a[href*="/jobs/"]')
            if link is None:
                continue

            title = clean_text(link.get_text(" ", strip=True))
            href = str(link.get("href") or "").strip()
            if not title or not href:
                continue

            source_url = normalize_url(href, BASE_URL)
            source_job_id = _extract_randstad_job_id(source_url, item) or stable_slug_id(
                self.source_site, source_url, title
            )
            if source_job_id in seen_ids:
                continue
            seen_ids.add(source_job_id)

            employment_type: str | None = None
            salary_range: str | None = None
            location: str | None = None

            for meta_li in item.select("ul.cards__meta li.cards__meta-item"):
                meta_text = clean_text(meta_li.get_text(" ", strip=True))
                if not meta_text:
                    continue
                # SVG paths can dominate card size. Read the small icon
                # attributes and labels without serializing each subtree.
                icon_html = " ".join([
                    meta_text.lower(), str(meta_li.attrs).lower(),
                    *(str(t.attrs).lower() for t in meta_li.find_all(
                        ["svg", "use", "img", "span", "i", "div"]
                    )),
                ])
                if (
                    "salary" in icon_html
                    or "renumeration" in icon_html
                    or "hk$" in meta_text.lower()
                    or "$" in meta_text
                ):
                    salary_range = meta_text
                elif "briefcase" in icon_html or "job type" in icon_html:
                    employment_type = meta_text
                elif "marker" in icon_html or "location" in icon_html:
                    location = meta_text

            date_node = item.select_one(".cards__date")
            posted_date = _clean_posted_date(date_node.get_text(" ", strip=True) if date_node else None)
            desc_node = item.select_one(".cards__description")
            snippet = clean_text(desc_node.get_text(" ", strip=True)) if desc_node else None

            cards.append(
                self.build_agency_card(
                    source_job_id=source_job_id,
                    source_url=source_url,
                    title=title,
                    location=location or "Hong Kong",
                    salary_range=salary_range,
                    employment_type=employment_type,
                    posted_date=posted_date,
                    description=snippet,
                    classification_native_id=classification_native_id,
                    classification_label=classification_label,
                    work_arrangement=_infer_work_arrangement(title, snippet),
                    has_full_detail=False,
                )
            )

        total_count = _extract_total_count(soup)
        active_page = extract_active_pagination_page(soup)
        has_more = _has_next_control(
            soup, page=page, total_count=total_count,
            card_count=len(cards), active_page=active_page,
        )
        return ListingPageResult(
            cards=cards,
            has_more=has_more,
            next_page=(page + 1) if has_more else None,
            total_count=total_count,
            observed_page=active_page,
        )

    def parse_detail_html(
        self,
        raw_html: str,
        *,
        card: Mapping[str, Any],
        source_url: str,
    ) -> JobDetailData:
        soup = BeautifulSoup(raw_html, "html.parser")
        fallback_id = str(card.get("source_job_id") or "").strip()
        fallback_title = clean_text(card.get("title")) or ""

        jld_raw: dict[str, Any] = {}
        jld_detail: JobDetailData | None = None
        posting = select_detail_posting(
            soup, card=card, source_url=source_url,
            url_pattern=_JOB_ID_FROM_URL_RE,
        )
        if posting:
            jld_raw = dict(posting)
            jld_detail = parse_json_ld_to_detail(
                jld_raw,
                fallback_id=fallback_id or stable_slug_id(self.source_site, source_url),
                fallback_url=source_url,
                fallback_title=fallback_title,
            )

        h1 = soup.select_one("h1")
        h1_title = clean_text(h1.get_text(" ", strip=True).rstrip(".")) if h1 else None
        title = (
            (jld_detail.title if jld_detail and jld_detail.title else None)
            or h1_title
            or fallback_title
        )

        dom_description = (
            (jld_detail.description if jld_detail else None)
            or extract_main_description(
                soup,
                selectors=(".job-detail__description", ".content-block__body", ".job-description"),
            )
        )
        description = dom_description or clean_text(card.get("description"))
        validate_detail_html_and_description(
            source_site=self.source_site,
            soup=soup,
            has_structured_detail=bool(dom_description),
            description=description,
        )

        loc_node = soup.select_one("li.behat-location")
        sal_node = soup.select_one("li.behat-salary")
        job_type_node = soup.select_one("li.behat-jobType")
        hours_node = soup.select_one("li.behat-hours")
        spec_node = soup.select_one("li.behat-specialism a")
        sub_spec_node = soup.select_one("li.behat-subSpecialism a")
        ref_node = soup.select_one("li.behat-referenceNumber")

        location = (
            (clean_text(loc_node.get_text(" ", strip=True)) if loc_node else None)
            or (jld_detail.location if jld_detail else None)
            or clean_text(card.get("location"))
            or "Hong Kong"
        )
        salary_range = (
            (clean_text(sal_node.get_text(" ", strip=True)) if sal_node else None)
            or (jld_detail.salary_range if jld_detail else None)
            or clean_text(card.get("salary_range"))
        )
        employment_type = (
            (clean_text(job_type_node.get_text(" ", strip=True)) if job_type_node else None)
            or (jld_detail.employment_type if jld_detail else None)
            or clean_text(card.get("employment_type"))
        )
        posted_date = (
            (jld_detail.posted_date if jld_detail else None)
            or clean_text(card.get("posted_date"))
        )

        # Reference number: strip "reference number" label div if present.
        job_ref: str | None = None
        if ref_node is not None:
            ref_text = clean_text(ref_node.get_text(" ", strip=True)) or ""
            job_ref = clean_text(re.sub(r"^reference\s+number\s*", "", ref_text, flags=re.IGNORECASE))
        if not job_ref:
            ident = jld_raw.get("identifier")
            if isinstance(ident, Mapping):
                job_ref = clean_text(ident.get("value"))
            elif ident is not None:
                job_ref = clean_text(ident)
        if not job_ref:
            job_ref = clean_text(card.get("job_ref"))

        # Consultant details from `.person__info` block.
        consultant_name_node = soup.select_one(".person__info .person__name, .person__name")
        consultant_name = (
            clean_text(consultant_name_node.get_text(" ", strip=True))
            if consultant_name_node
            else clean_text(card.get("consultant_name"))
        )
        consultant_email: str | None = None
        mailto = soup.select_one('.person__info a[href^="mailto:"], ul.contact-details a[href^="mailto:"]')
        if mailto is not None:
            raw_mail = str(mailto.get("href") or "")
            consultant_email = clean_text(raw_mail.split(":", 1)[-1].split("?", 1)[0])
        if not consultant_email:
            email_match = _EMAIL_RE.search(raw_html)
            if email_match:
                consultant_email = email_match.group(0).rstrip(".")
        if not consultant_email:
            consultant_email = clean_text(card.get("consultant_email"))

        # ADR-0012: Specialism / JSON-LD industry maps to Source Classification, NEVER source_industry_label.
        specialism_label = (
            clean_text(spec_node.get_text(" ", strip=True))
            if spec_node
            else clean_text(jld_raw.get("industry"))
        )
        classification_id = clean_text(card.get("source_classification_id"))
        classification_label = (
            clean_text(card.get("source_classification_name"))
            or specialism_label
        )
        if not classification_id and specialism_label:
            classification_id = re.sub(r"[^a-z0-9]+", "_", specialism_label.lower()).strip("_")

        url_id = _extract_randstad_job_id(source_url)
        source_job_id = fallback_id or url_id or job_ref or stable_slug_id(
            self.source_site, source_url, title
        )

        extra_raw: dict[str, Any] = {}
        sub_spec = clean_text(sub_spec_node.get_text(" ", strip=True)) if sub_spec_node is not None else None
        if sub_spec:
            extra_raw["sub_specialism"] = sub_spec
        cls_paths = merge_classification_paths(
            self.source_site,
            (classification_id, None, classification_label),
            (None, None, specialism_label),
            (None, None, sub_spec),
        )
        if cls_paths:
            extra_raw["source_classifications"] = cls_paths
        emp_tokens = extract_raw_employment_tokens(
            clean_text(job_type_node.get_text(" ", strip=True)) if job_type_node else None,
            jld_raw.get("employmentType") if jld_raw else None,
            card.get("employment_type"),
        )
        if emp_tokens:
            extra_raw["employment_types"] = emp_tokens
        if hours_node is not None:
            hours = clean_text(hours_node.get_text(" ", strip=True))
            if hours:
                extra_raw["work_hours"] = hours
        if jld_raw.get("validThrough"):
            extra_raw["valid_through"] = clean_text(jld_raw.get("validThrough"))

        return self.build_agency_detail(
            source_job_id=source_job_id,
            source_url=source_url,
            title=title,
            description=description,
            location=location,
            salary_range=salary_range,
            employment_type=employment_type,
            posted_date=posted_date,
            classification_id=classification_id,
            classification_label=classification_label,
            work_arrangement=(
                (jld_detail.work_arrangement if jld_detail else None)
                or _infer_work_arrangement(title, description)
                or clean_text(card.get("work_arrangement"))
            ),
            job_ref=job_ref,
            consultant_name=consultant_name,
            consultant_email=consultant_email,
            extra_raw=extra_raw,
        )

    async def fetch_listing_page(
        self,
        client: httpx.AsyncClient,
        target: Mapping[str, Any],
        page: int,
        *,
        browser_runner: GenericBrowserSourceRunner | None = None,
    ) -> ListingPageResult:
        native_id, label, url_path = self._resolve_target(target)
        url = self.build_listing_url(url_path, page)
        try:
            html, _final_url = await self.get_html(
                client,
                url,
                browser_runner=browser_runner,
            )
        except TypeError as exc:
            if "classify_public_access_evidence" in str(exc):
                raise SourceBlockedError(
                    f"{self.source_site} blocked listing request at {url}",
                    source_site=self.source_site,
                    classification="waf_challenge",
                    blocked_url=url,
                    http_status=403,
                ) from exc
            raise
        return await run_worker_io(
            self.parse_listing_html,
            html,
            classification_native_id=native_id,
            classification_label=label,
            page=page,
        )

    async def fetch_job_detail(
        self,
        client: httpx.AsyncClient,
        card: Mapping[str, Any],
        *,
        browser_runner: GenericBrowserSourceRunner | None = None,
    ) -> JobDetailData:
        source_url = normalize_url(
            str(card.get("source_url") or card.get("canonical_job_url") or ""),
            BASE_URL,
        )
        try:
            html, final_url = await self.get_html(
                client,
                source_url,
                browser_runner=browser_runner,
            )
        except TypeError as exc:
            if "classify_public_access_evidence" in str(exc):
                raise SourceBlockedError(
                    f"{self.source_site} blocked detail request at {source_url}",
                    source_site=self.source_site,
                    classification="waf_challenge",
                    blocked_url=source_url,
                    http_status=403,
                ) from exc
            raise
        return await run_worker_io(
            self.parse_detail_html, html, card=card, source_url=final_url or source_url,
        )
