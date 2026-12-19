from __future__ import annotations

import ast
import inspect
import os
from pathlib import Path
import sys
import textwrap
from typing import Any
import urllib.request

import pytest


BACKEND_ROOT = Path(__file__).resolve().parents[1]
TESTS_ROOT = Path(__file__).resolve().parent
if str(BACKEND_ROOT) not in sys.path:
    sys.path.insert(0, str(BACKEND_ROOT))

# Prevent unit tests from reading a developer's local repo_root/.env via app.config.Settings().
os.environ.setdefault("JOB_SCRAPER_ENV_FILE", "")
os.environ.pop("SEARXNG_BASE_URL", None)

PROXY_ENV_VARS = (
    "ALL_PROXY",
    "all_proxy",
    "HTTP_PROXY",
    "http_proxy",
    "HTTPS_PROXY",
    "https_proxy",
    "NO_PROXY",
    "no_proxy",
)

_HOST_PROXY_ENV: dict[str, str] = {}
_HAS_CAPTURED_HOST_PROXY_ENV = False

_EXTERNAL_SERVICE_MARKERS = (
    "JOB_INTELLIGENCE_TEST_DATABASE_URL",
    "SCHEMA_BOOTSTRAP_POSTGRES_TEST_URL",
    "CRAWL_CONTROL_POSTGRES_TEST_URL",
    "SANDBOX_CUTOVER_TEST_DATABASE_URL",
    "Requires PostgreSQL",
    "Requires a dedicated PostgreSQL database",
    "No disposable *_test PostgreSQL URL is configured",
    "PostgreSQL index test requires a disposable database",
    "Live Meilisearch is not reachable",
    "Docker Compose CLI is unavailable",
)


def _capture_and_scrub_host_proxy_env() -> None:
    global _HAS_CAPTURED_HOST_PROXY_ENV
    if not _HAS_CAPTURED_HOST_PROXY_ENV:
        for key in PROXY_ENV_VARS:
            value = os.environ.get(key)
            if value is not None:
                _HOST_PROXY_ENV[key] = value
        _HAS_CAPTURED_HOST_PROXY_ENV = True
    for key in PROXY_ENV_VARS:
        os.environ.pop(key, None)


def pytest_configure(config: pytest.Config) -> None:
    os.environ.setdefault("JOB_SCRAPER_ENV_FILE", "")
    os.environ.pop("SEARXNG_BASE_URL", None)
    _capture_and_scrub_host_proxy_env()


def pytest_unconfigure(config: pytest.Config) -> None:
    for key, value in _HOST_PROXY_ENV.items():
        os.environ[key] = value


@pytest.fixture(autouse=True)
def _isolate_proxy_env(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> None:
    """Isolate tests from host shell and OS proxy settings unless opted in."""
    has_marker = request.node.get_closest_marker("allow_proxy_env") is not None
    if has_marker or "host_proxy_env" in request.fixturenames:
        if has_marker and "host_proxy_env" not in request.fixturenames:
            for key, value in _HOST_PROXY_ENV.items():
                monkeypatch.setenv(key, value)
        return

    for key in PROXY_ENV_VARS:
        monkeypatch.delenv(key, raising=False)
    if hasattr(urllib.request, "getproxies_macosx_sysconf"):
        monkeypatch.setattr(urllib.request, "getproxies_macosx_sysconf", lambda: {})
    if hasattr(urllib.request, "getproxies_registry"):
        monkeypatch.setattr(urllib.request, "getproxies_registry", lambda: {})


@pytest.fixture(autouse=True)
def _isolate_searxng_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """Prevent host SEARXNG_BASE_URL from leaking into unit tests."""
    monkeypatch.delenv("SEARXNG_BASE_URL", raising=False)
    from app.config import settings as app_settings

    monkeypatch.setattr(app_settings, "searxng_base_url", None)


@pytest.fixture
def host_proxy_env(monkeypatch: pytest.MonkeyPatch) -> dict[str, str]:
    """Opt-in fixture restoring host shell proxy env vars for tests of proxy reading."""
    for key, value in _HOST_PROXY_ENV.items():
        monkeypatch.setenv(key, value)
    return dict(_HOST_PROXY_ENV)


def _iter_owned_ast_nodes(root: ast.AST) -> list[ast.AST]:
    """Yield AST nodes in root's own body without descending into nested defs/classes."""
    nodes: list[ast.AST] = []
    stack: list[ast.AST] = [root]
    while stack:
        current = stack.pop()
        nodes.append(current)
        for child in ast.iter_child_nodes(current):
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                continue
            stack.append(child)
    return nodes


def _source_requires_external_service(func: Any, cache: dict[Any, bool]) -> bool:
    if func is None:
        return False
    try:
        cached = cache.get(func)
    except TypeError:
        cached = None
    if cached is not None:
        return cached

    try:
        source = textwrap.dedent(inspect.getsource(func))
        module = ast.parse(source)
    except (OSError, TypeError, SyntaxError):
        result = False
    else:
        root = module.body[0] if module.body else module
        owned_nodes = _iter_owned_ast_nodes(root)
        has_pytest_skip = any(
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and node.func.attr == "skip"
            and isinstance(node.func.value, ast.Name)
            and node.func.value.id == "pytest"
            for node in owned_nodes
        )
        has_external_marker = any(
            isinstance(node, ast.Constant)
            and isinstance(node.value, str)
            and any(marker in node.value for marker in _EXTERNAL_SERVICE_MARKERS)
            for node in owned_nodes
        )
        result = has_pytest_skip and has_external_marker

    try:
        cache[func] = result
    except TypeError:
        pass
    return result


@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    """Classify external-service tests as integration/e2e before -m filtering."""
    source_cache: dict[Any, bool] = {}

    for item in items:
        try:
            rel_parts = Path(item.path).resolve().relative_to(TESTS_ROOT).parts
        except ValueError:
            rel_parts = ()
        if "integration" in rel_parts and item.get_closest_marker("integration") is None:
            item.add_marker(pytest.mark.integration)
        if "e2e" in rel_parts and item.get_closest_marker("e2e") is None:
            item.add_marker(pytest.mark.e2e)

        if (
            item.get_closest_marker("integration") is not None
            or item.get_closest_marker("e2e") is not None
        ):
            continue

        if "index_factory" in getattr(item, "fixturenames", ()):
            callspec = getattr(item, "callspec", None)
            if callspec is not None and callspec.params.get("index_factory") == "postgresql":
                item.add_marker(pytest.mark.integration)
                continue

        obj = getattr(item, "obj", None)
        if _source_requires_external_service(obj, source_cache):
            item.add_marker(pytest.mark.integration)
            continue

        fixtureinfo = getattr(item, "_fixtureinfo", None)
        name2fixturedefs = getattr(fixtureinfo, "name2fixturedefs", None) or {}
        if any(
            _source_requires_external_service(getattr(fixturedef, "func", None), source_cache)
            for fixture_name in getattr(item, "fixturenames", ())
            for fixturedef in name2fixturedefs.get(fixture_name, ())
        ):
            item.add_marker(pytest.mark.integration)
            continue

        # Also inspect dynamic fixtures requested via request.getfixturevalue(<param>).
        callspec = getattr(item, "callspec", None)
        fixturemanager = getattr(getattr(item, "session", None), "_fixturemanager", None)
        if callspec is not None and fixturemanager is not None:
            dynamic_fixturedefs = [
                fixturedef
                for param_value in callspec.params.values()
                if isinstance(param_value, str)
                for fixturedef in (fixturemanager.getfixturedefs(param_value, item) or ())
            ]
            if any(
                _source_requires_external_service(getattr(fixturedef, "func", None), source_cache)
                for fixturedef in dynamic_fixturedefs
            ):
                item.add_marker(pytest.mark.integration)
