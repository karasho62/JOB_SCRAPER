"""Generic SourceClassificationAdapter driven by BaseSourceConnector.categories() (ADR-0017)."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import httpx

from app.source_classifications.domain import (
    CatalogNodeSnapshot,
    CatalogScopeCapabilities,
    CatalogValidationError,
    DiscoveredCatalog,
    SourceQueryTarget,
)
from app.sources.connectors import get_connector
from app.sources.connectors.base import BaseSourceConnector, ConnectorCategory
from app.sources.registry import get_source_spec


class GenericSourceClassificationAdapter:
    """Discovery, query compilation, and smoke adapter for any declarative generic Source."""

    def __init__(
        self,
        source_site: str,
        *,
        connector_factory: Callable[[], BaseSourceConnector] | None = None,
        client_factory: Callable[[], httpx.AsyncClient] | None = None,
    ) -> None:
        self.source_site = str(source_site).strip().lower()
        spec = get_source_spec(self.source_site)
        self.adapter = (
            spec.resolved_adapter_key
            if spec is not None
            else f"{self.source_site}.catalog"
        )
        self._country_code = spec.country_code if spec is not None else "HK"
        self._connector_factory = connector_factory or (
            lambda: get_connector(self.source_site)
        )
        self._client_factory = client_factory or (
            lambda: httpx.AsyncClient(
                timeout=30.0, follow_redirects=True, trust_env=False
            )
        )

    def _get_categories(self) -> tuple[ConnectorCategory, ...]:
        connector = self._connector_factory()
        cats = connector.categories()
        if not cats:
            return (
                ConnectorCategory(
                    native_id="all",
                    label="All Jobs",
                    query_kind="all",
                    country_code=self._country_code,
                ),
            )
        return tuple(cats)

    def _build_target_payload(self, cat: ConnectorCategory) -> dict[str, Any]:
        return {
            "native_id": cat.native_id,
            "query_kind": cat.query_kind,
            "url_path": cat.url_path,
            "search_term": cat.search_term,
            "country_code": cat.country_code or self._country_code,
        }

    def discover(self) -> DiscoveredCatalog:
        categories = self._get_categories()
        nodes: list[CatalogNodeSnapshot] = []
        for cat in categories:
            classification_id = f"{self.source_site}:{cat.native_id}"
            payload = self._build_target_payload(cat)
            target = SourceQueryTarget(
                adapter=self.adapter,
                classification_id=classification_id,
                payload=payload,
            )
            nodes.append(
                CatalogNodeSnapshot(
                    node_key=classification_id,
                    source_site=self.source_site,
                    classification_id=classification_id,
                    native_id=cat.native_id,
                    native_label=cat.label,
                    parent_node_key=None,
                    native_path=(cat.label,),
                    depth=0,
                    selectable=True,
                    supports_exact=True,
                    supports_subtree=False,
                    queryable=True,
                    alias_of_node_key=None,
                    query_semantics_hash=target.fingerprint,
                    source_metadata={
                        "query_kind": cat.query_kind,
                        "url_path": cat.url_path,
                        "search_term": cat.search_term,
                        "country_code": cat.country_code or self._country_code,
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
                "categories": [
                    {
                        "native_id": cat.native_id,
                        "label": cat.label,
                        "query_kind": cat.query_kind,
                        "url_path": cat.url_path,
                        "search_term": cat.search_term,
                    }
                    for cat in categories
                ]
            },
            provenance={
                "adapter": self.adapter,
                "discovery": "connector_registry",
                "category_count": len(nodes),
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
        native_id = str(node.native_id or "").strip()
        if not native_id:
            raise CatalogValidationError(
                "SOURCE_CLASSIFICATION_NOT_EXECUTABLE",
                f"Missing native_id for {self.source_site} classification",
                node_key=node.node_key,
            )
        metadata = dict(node.source_metadata or {})
        cat = ConnectorCategory(
            native_id=native_id,
            label=node.native_label,
            query_kind=str(metadata.get("query_kind") or "category"),
            url_path=(
                str(metadata["url_path"]) if metadata.get("url_path") is not None else None
            ),
            search_term=(
                str(metadata["search_term"])
                if metadata.get("search_term") is not None
                else None
            ),
            country_code=str(metadata.get("country_code") or self._country_code),
        )
        return (
            SourceQueryTarget(
                adapter=self.adapter,
                classification_id=node.classification_id,
                payload=self._build_target_payload(cat),
            ),
        )

    async def smoke(self, target: SourceQueryTarget) -> dict[str, Any]:
        connector = self._connector_factory()
        spec = get_source_spec(self.source_site)
        payload = {
            **dict(target.payload),
            "classification_id": target.classification_id,
        }
        async with self._client_factory() as client:
            if spec is not None and spec.is_browser_backed:
                from app.sources.connectors.browser_runner import (
                    GenericBrowserSourceRunner,
                )

                async with GenericBrowserSourceRunner(
                    source_site=self.source_site,
                    crawl_mode="headless",
                    lightweight_page_mode=True,
                ) as browser_runner:
                    result = await connector.smoke_target(
                        client,
                        payload,
                        browser_runner=browser_runner,
                    )
            else:
                result = await connector.smoke_target(client, payload)
        return {
            **result,
            "target_hash_prefix": target.fingerprint[:12],
        }
