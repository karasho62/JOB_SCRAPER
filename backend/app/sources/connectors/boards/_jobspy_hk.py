"""Shared HK JobSpy connector hardening (blocked-row & empty-description guards)."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import replace
from typing import Any

from app.sources.connectors.base import (
    JobDetailData,
    ListingCard,
    SourceBlockedError,
    clean_text,
)
from app.sources.connectors.boards._detail_guards import contains_block_challenge_markers
from app.sources.connectors.jobspy_base import JobSpySourceConnector
from app.sources.jobspy import jobspy_text


class HKJobSpyConnector(JobSpySourceConnector):
    """Hardened HK JobSpy connector enforcing non-empty detail hydration and block checks."""

    default_job_url_prefix: str = ""

    def parse_jobspy_rows(
        self,
        rows: list[Mapping[str, Any]],
        *,
        classification_id: str | None = None,
        classification_name: str | None = None,
    ) -> list[ListingCard]:
        # Check before filtering and deduplication. A challenge can arrive
        # without an identity or inside a duplicate row.
        for row in rows:
            marker = contains_block_challenge_markers(jobspy_text(row.get("description"))) or (
                contains_block_challenge_markers(jobspy_text(row.get("title")))
            )
            if marker is not None:
                raise SourceBlockedError(
                    f"{self.source_site} JobSpy row contained a challenge page ({marker})",
                    source_site=self.source_site,
                    classification="access_denied" if "denied" in marker else "waf_challenge",
                    evidence={"marker": marker},
                )
        raw_cards = super().parse_jobspy_rows(
            rows,
            classification_id=classification_id,
            classification_name=classification_name,
        )
        hardened: list[ListingCard] = []
        for card in raw_cards:
            resolved_url = card.source_url
            if not resolved_url and self.default_job_url_prefix and card.source_job_id:
                resolved_url = f"{self.default_job_url_prefix}{card.source_job_id}"
            hardened.append(card if resolved_url == card.source_url else replace(card, source_url=resolved_url))
        return hardened

    def hydrate_detail_from_listing(
        self,
        card: Mapping[str, Any],
    ) -> JobDetailData | None:
        description = clean_text(card.get("description"))
        title = clean_text(card.get("title"))
        marker = contains_block_challenge_markers(description) or contains_block_challenge_markers(
            title
        )
        if marker is not None:
            raise SourceBlockedError(
                f"{self.source_site} listing payload contained a challenge page ({marker})",
                source_site=self.source_site,
                classification="access_denied" if "denied" in marker else "waf_challenge",
                blocked_url=str(card.get("source_url") or card.get("canonical_job_url") or "") or None,
                evidence={"marker": marker},
            )
        if not description:
            return None
        return super().hydrate_detail_from_listing(card)
