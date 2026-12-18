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
        raw_cards = super().parse_jobspy_rows(
            rows,
            classification_id=classification_id,
            classification_name=classification_name,
        )
        hardened: list[ListingCard] = []
        for card in raw_cards:
            marker = contains_block_challenge_markers(card.description) or contains_block_challenge_markers(
                card.title
            )
            if marker is not None:
                raise SourceBlockedError(
                    f"{self.source_site} JobSpy row contained a challenge page ({marker})",
                    source_site=self.source_site,
                    classification="waf_challenge",
                    blocked_url=card.source_url or None,
                    evidence={"marker": marker},
                )
            resolved_url = card.source_url
            if not resolved_url and self.default_job_url_prefix and card.source_job_id:
                resolved_url = f"{self.default_job_url_prefix}{card.source_job_id}"
            has_desc = bool(clean_text(card.description))
            hardened.append(
                replace(
                    card,
                    source_url=resolved_url,
                    has_full_detail=has_desc,
                )
            )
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
                classification="waf_challenge",
                blocked_url=str(card.get("source_url") or card.get("canonical_job_url") or "") or None,
                evidence={"marker": marker},
            )
        if not description:
            return None
        return super().hydrate_detail_from_listing(card)
