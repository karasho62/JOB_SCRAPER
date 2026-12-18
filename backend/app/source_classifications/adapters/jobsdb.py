from __future__ import annotations

from collections.abc import Callable
from typing import Any

import httpx

from app.scraper.categories import get_all_categories
from app.source_classifications.domain import (
    CatalogNodeSnapshot,
    CatalogScopeCapabilities,
    CatalogValidationError,
    DiscoveredCatalog,
    SourceQueryTarget,
)
from app.sources.seek.config import (
    JOBSDB_HK_CONFIG,
    JOBSTREET_SG_CONFIG,
    SeekSiteConfig,
    get_seek_site_config,
)
from app.sources.seek.request import (
    build_seek_request_headers,
    build_seek_search_params,
    raise_if_seek_access_blocked,
)


class SeekSourceClassificationAdapter:
    """Shared SEEK APAC classification discovery/compilation/smoke adapter."""

    source_site: str = "jobsdb"

    def __init__(
        self,
        site_config: SeekSiteConfig | str | None = None,
        *,
        client_factory: Callable[[], httpx.AsyncClient] | None = None,
    ) -> None:
        resolved = get_seek_site_config(
            site_config if site_config is not None else self.source_site
        )
        self.site_config = resolved
        self.source_site = resolved.source_site
        self._client_factory = client_factory or (
            lambda: httpx.AsyncClient(timeout=30.0, trust_env=False)
        )

    def discover(self) -> DiscoveredCatalog:
        categories = tuple(get_all_categories())
        nodes: list[CatalogNodeSnapshot] = []
        for category in categories:
            classification_id = f"{self.source_site}:{category.id}"
            target = SourceQueryTarget(
                adapter=self.site_config.adapter_key,
                classification_id=classification_id,
                payload={"native_id": category.id},
            )
            nodes.append(
                CatalogNodeSnapshot(
                    node_key=classification_id,
                    source_site=self.source_site,
                    classification_id=classification_id,
                    native_id=category.id,
                    native_label=category.name,
                    parent_node_key=None,
                    native_path=(category.name,),
                    depth=0,
                    selectable=True,
                    supports_exact=True,
                    supports_subtree=False,
                    queryable=True,
                    alias_of_node_key=None,
                    query_semantics_hash=target.fingerprint,
                    source_metadata={
                        "slug": category.slug,
                        "site_key": self.site_config.site_key,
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
                "site_key": self.site_config.site_key,
                "categories": [
                    {"id": item.id, "name": item.name, "slug": item.slug}
                    for item in categories
                ],
            },
            provenance={
                "adapter": self.source_site,
                "discovery": "bundled_registry",
                "site_key": self.site_config.site_key,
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
                f"{self.source_site} node is not an executable Source Classification",
                node_key=node.node_key,
            )
        try:
            native_id = int(node.native_id)
        except (TypeError, ValueError) as exc:
            raise CatalogValidationError(
                "SOURCE_CLASSIFICATION_NOT_EXECUTABLE",
                f"{self.source_site} native classification must be an integer",
                node_key=node.node_key,
            ) from exc
        return (
            SourceQueryTarget(
                adapter=self.site_config.adapter_key,
                classification_id=node.classification_id,
                payload={"native_id": native_id},
            ),
        )

    async def smoke(self, target: SourceQueryTarget) -> dict[str, Any]:
        native_id = int(target.payload["native_id"])
        params = build_seek_search_params(
            native_id,
            site_config=self.site_config,
            page=1,
        )
        headers = build_seek_request_headers(self.site_config)
        async with self._client_factory() as client:
            response = await client.get(
                self.site_config.listing_api_url,
                params=params,
                headers=headers,
            )
        raise_if_seek_access_blocked(
            response,
            site_config=self.site_config,
            stage="classification_smoke",
        )
        content_type = str(response.headers.get("content-type") or "").lower()
        passed = (
            200 <= response.status_code < 300
            and "application/json" in content_type
            and str(response.request.url.params.get("classification")) == str(native_id)
            and str(response.request.url.params.get("siteKey"))
            == self.site_config.site_key
        )
        return {
            "status": "passed" if passed else "failed",
            "http_status": response.status_code,
            "content_type": content_type[:128],
            "constraint": "classification",
            "site_key": self.site_config.site_key,
            "target_hash_prefix": target.fingerprint[:12],
        }


class JobsDBSourceClassificationAdapter(SeekSourceClassificationAdapter):
    source_site = JOBSDB_HK_CONFIG.source_site


class JobStreetSGSourceClassificationAdapter(SeekSourceClassificationAdapter):
    source_site = JOBSTREET_SG_CONFIG.source_site


__all__ = [
    "JobStreetSGSourceClassificationAdapter",
    "JobsDBSourceClassificationAdapter",
    "SeekSourceClassificationAdapter",
]
