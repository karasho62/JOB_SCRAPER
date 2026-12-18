from __future__ import annotations

from collections.abc import Callable, Sequence
from typing import Any

import httpx

from app.source_classifications.domain import (
    CatalogNodeSnapshot,
    CatalogScopeCapabilities,
    CatalogValidationError,
    DiscoveredCatalog,
    SourceQueryTarget,
)
from app.sources.linkedin.access import classify_linkedin_guest_response
from app.sources.linkedin.constants import (
    DEFAULT_LINKEDIN_HEADERS,
    GUEST_SEARCH_URL,
    LINKEDIN_JOB_FUNCTION_BY_CODE,
    LINKEDIN_JOB_FUNCTIONS,
    LinkedInJobFunction,
    resolve_linkedin_job_function,
)
from app.sources.linkedin.request import (
    build_linkedin_search_params,
    resolve_linkedin_geo_id,
    resolve_linkedin_time_range,
)

LINKEDIN_JOB_FUNCTION_ADAPTER = "linkedin.job_function"


class LinkedInSourceClassificationAdapter:
    """Source classification discovery/compilation/smoke adapter for LinkedIn's 35 f_F codes."""

    source_site = "linkedin"
    adapter = LINKEDIN_JOB_FUNCTION_ADAPTER

    def __init__(
        self,
        *,
        country_code: str = "HK",
        geo_id: str | None = None,
        time_range: str | None = None,
        client_factory: Callable[[], httpx.AsyncClient] | None = None,
    ) -> None:
        resolved_country, resolved_geo = resolve_linkedin_geo_id(
            country_code=country_code,
            geo_id=geo_id,
        )
        self._country_code = resolved_country
        self._geo_id = resolved_geo
        self._time_range = resolve_linkedin_time_range(time_range)
        self._client_factory = client_factory or (
            lambda: httpx.AsyncClient(
                timeout=30.0, follow_redirects=True, trust_env=False
            )
        )

    def _build_target_payload(
        self,
        *,
        function_code: str,
        country_code: str | None = None,
        geo_id: str | None = None,
        time_range: str | None = None,
        keyword: str = "",
        normalized_keyword: str | None = None,
        keyword_catalog_fingerprint: str | None = None,
    ) -> dict[str, Any]:
        resolved_country, resolved_geo = resolve_linkedin_geo_id(
            country_code=country_code or self._country_code,
            geo_id=geo_id or (self._geo_id if country_code is None else None),
        )
        resolved_time_range = (
            resolve_linkedin_time_range(time_range)
            if time_range is not None
            else self._time_range
        )
        cleaned_keyword = str(keyword or "").strip()
        resolved_normalized_keyword = (
            str(normalized_keyword).strip().lower()
            if normalized_keyword is not None and str(normalized_keyword).strip()
            else (" ".join(cleaned_keyword.lower().split()) if cleaned_keyword else None)
        )
        return {
            "function_code": function_code,
            "geo_id": resolved_geo,
            "country_code": resolved_country,
            "time_range": resolved_time_range,
            "keyword": cleaned_keyword,
            "normalized_keyword": resolved_normalized_keyword,
            "keyword_catalog_fingerprint": keyword_catalog_fingerprint,
        }

    def discover(self) -> DiscoveredCatalog:
        nodes: list[CatalogNodeSnapshot] = []
        for fn in LINKEDIN_JOB_FUNCTIONS:
            classification_id = fn.classification_id
            target = SourceQueryTarget(
                adapter=self.adapter,
                classification_id=classification_id,
                payload=self._build_target_payload(function_code=fn.code),
            )
            nodes.append(
                CatalogNodeSnapshot(
                    node_key=classification_id,
                    source_site=self.source_site,
                    classification_id=classification_id,
                    native_id=fn.code,
                    native_label=fn.label,
                    parent_node_key=None,
                    native_path=(fn.label,),
                    depth=0,
                    selectable=True,
                    supports_exact=True,
                    supports_subtree=False,
                    queryable=True,
                    alias_of_node_key=None,
                    query_semantics_hash=target.fingerprint,
                    source_metadata={
                        "function_code": fn.code,
                        "geo_id": self._geo_id,
                        "country_code": self._country_code,
                    },
                )
            )
        return DiscoveredCatalog(
            source_site=self.source_site,
            nodes=tuple(nodes),
            capabilities=CatalogScopeCapabilities(
                supports_all_scope=True,
                all_scope_root_node_keys=tuple(node.node_key for node in nodes),
                recommended_scope={"mode": "all"},
            ),
            source_payload={
                "job_functions": [
                    {
                        "code": fn.code,
                        "classification_id": fn.classification_id,
                        "label": fn.label,
                    }
                    for fn in LINKEDIN_JOB_FUNCTIONS
                ]
            },
            provenance={
                "adapter": self.adapter,
                "discovery": "bundled_registry",
                "function_count": len(nodes),
            },
        )

    def compile(self, node: CatalogNodeSnapshot) -> tuple[SourceQueryTarget, ...]:
        if (
            node.source_site != self.source_site
            or not node.queryable
            or not node.supports_exact
            or node.classification_id is None
        ):
            raise CatalogValidationError(
                "SOURCE_CLASSIFICATION_NOT_EXECUTABLE",
                "LinkedIn node is not an executable Source Classification",
                node_key=node.node_key,
            )
        function_code = str(node.native_id or "").strip().lower()
        if function_code not in LINKEDIN_JOB_FUNCTION_BY_CODE:
            raise CatalogValidationError(
                "SOURCE_CLASSIFICATION_NOT_EXECUTABLE",
                f"Unknown LinkedIn f_F job function code {node.native_id!r}",
                node_key=node.node_key,
                field="native_id",
                value=str(node.native_id or ""),
            )
        metadata = dict(node.source_metadata or {})
        payload = self._build_target_payload(
            function_code=function_code,
            country_code=metadata.get("country_code") or self._country_code,
            geo_id=metadata.get("geo_id") or self._geo_id,
            time_range=self._time_range,
        )
        return (
            SourceQueryTarget(
                adapter=self.adapter,
                classification_id=node.classification_id,
                payload=payload,
            ),
        )

    def compile_keyword_sweep(
        self,
        node: CatalogNodeSnapshot,
        *,
        keywords: Sequence[str] = (),
        country_code: str | None = None,
        time_range: str | None = None,
        keyword_catalog_fingerprint: str | None = None,
    ) -> tuple[SourceQueryTarget, ...]:
        """Compile ADR-0011 classification keyword sweep targets keeping f_F pinned."""

        base_targets = self.compile(node)
        base_payload = base_targets[0].payload
        function_code = str(base_payload["function_code"])
        classification_id = base_targets[0].classification_id

        cleaned_keywords = list(
            dict.fromkeys(
                " ".join(str(term).split())
                for term in keywords
                if str(term or "").strip()
            )
        )
        if not cleaned_keywords:
            return (
                SourceQueryTarget(
                    adapter=self.adapter,
                    classification_id=classification_id,
                    payload=self._build_target_payload(
                        function_code=function_code,
                        country_code=country_code or str(base_payload["country_code"]),
                        time_range=time_range,
                        keyword="",
                        normalized_keyword=None,
                        keyword_catalog_fingerprint=keyword_catalog_fingerprint,
                    ),
                ),
            )

        return tuple(
            SourceQueryTarget(
                adapter=self.adapter,
                classification_id=classification_id,
                payload=self._build_target_payload(
                    function_code=function_code,
                    country_code=country_code or str(base_payload["country_code"]),
                    time_range=time_range,
                    keyword=keyword,
                    normalized_keyword=keyword.lower(),
                    keyword_catalog_fingerprint=keyword_catalog_fingerprint,
                ),
            )
            for keyword in cleaned_keywords
        )

    async def smoke(self, target: SourceQueryTarget) -> dict[str, Any]:
        params = build_linkedin_search_params(
            function_code=str(target.payload["function_code"]),
            country_code=str(target.payload.get("country_code") or self._country_code),
            geo_id=str(target.payload.get("geo_id") or "") or None,
            time_range=target.payload.get("time_range"),
            keyword=str(target.payload.get("keyword") or "") or None,
            start=0,
        )
        async with self._client_factory() as client:
            response = await client.get(
                GUEST_SEARCH_URL,
                params=params,
                headers=DEFAULT_LINKEDIN_HEADERS,
            )
        evidence = classify_linkedin_guest_response(
            response.status_code,
            str(response.url),
            response.text,
            kind="search",
        )
        passed = evidence is None and 200 <= response.status_code < 300
        return {
            "status": "passed" if passed else "blocked",
            "http_status": response.status_code,
            "constraint": "f_F",
            "function_code": params.get("f_F"),
            "geo_id": params.get("geoId"),
            "block_reason": evidence.reason if evidence is not None else None,
            "target_hash_prefix": target.fingerprint[:12],
        }


__all__ = [
    "LINKEDIN_JOB_FUNCTIONS",
    "LINKEDIN_JOB_FUNCTION_ADAPTER",
    "LINKEDIN_JOB_FUNCTION_BY_CODE",
    "LinkedInJobFunction",
    "LinkedInSourceClassificationAdapter",
    "resolve_linkedin_job_function",
]
