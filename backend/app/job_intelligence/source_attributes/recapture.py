"""Identify a repeated Labour Department order without changing its captured link."""

from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Any


_JOB_CARD = re.compile(
    r"https://www1\.jobs\.gov\.hk/0/en/jobseeker/jobCard/"
    r"\?order=[A-Za-z0-9_+/=-]{59}%3[Dd]&from=joblist&page=([1-9][0-9]{0,4})"
)
_ORDER_NO = re.compile(r"[0-9]{2}-[0-9]{2}-[0-9]{7}")


@dataclass(frozen=True)
class ConfirmedOrder:
    number: str
    url: str
    page: str

    @classmethod
    def compare(cls, previous: Any, current: Any) -> ConfirmedOrder | None:
        """Require the order printed on both details, independent of the listing fallback."""
        if not isinstance(previous, dict) or not isinstance(current, dict):
            return None
        number = current.get("source_job_id")
        url = current.get("source_url")
        if not isinstance(number, str) or not _ORDER_NO.fullmatch(number) or not isinstance(url, str):
            return None
        link = _JOB_CARD.fullmatch(url)
        if not link:
            return None
        for raw in (previous, current):
            printed = raw.get("order_no_raw")
            if (
                raw.get("source_site") != "jobs_gov_hk"
                or raw.get("source_job_id") != number or raw.get("order_no") != number
                or not isinstance(printed, str) or not (printed == number or printed.startswith(number + " "))
                or len(_ORDER_NO.findall(printed)) != 1
                or raw.get("canonical_job_url") != raw.get("source_url")
                or not isinstance(raw.get("source_url"), str) or not _JOB_CARD.fullmatch(raw["source_url"])
            ):
                return None
        for key in ("order_no_raw", "title", "description", "source_company_id", "company_name"):
            value = current.get(key)
            if not isinstance(value, str) or not value.strip() or value != previous.get(key):
                return None
        if any(current.get(k) != previous.get(k) for k in (
            "posted_date", "location", "salary_range", "industry", "work_arrangement",
        )):
            return None
        return cls(number, url, link[1])

    def match_reference(self, current: dict[str, Any], previous: dict[str, Any]) -> bool:
        """Permit just the rotating order parameter in one matching parser reference."""
        expected = [{
            "kind": "jobs_gov_hk_job_posting", "source_job_id": self.number, "source_url": self.url,
        }]
        if (
            current.get("method") != "source_parser" or current.get("source_site") != "jobs_gov_hk"
            or current.get("mapping_id") != "jobs_gov_hk-generic-v1"
            or current.get("evidence_refs") != expected
        ):
            return False
        refs = previous.get("evidence_refs")
        if not isinstance(refs, list) or len(refs) != 1 or not isinstance(refs[0], dict):
            return False
        address = refs[0].get("source_url")
        link = _JOB_CARD.fullmatch(address) if isinstance(address, str) else None
        return bool(
            link and link[1] == self.page
            and [{**refs[0], "source_url": self.url}] == expected
        )
