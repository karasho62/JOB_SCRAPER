import os
from typing import Any

uvicorn: Any
try:
    import uvicorn as _uvicorn

    uvicorn = _uvicorn
except ModuleNotFoundError:
    class _MissingUvicorn:
        def run(self, *args, **kwargs):
            raise ModuleNotFoundError("uvicorn is required to start API runtimes")

    uvicorn = _MissingUvicorn()


def resolve_reload_enabled(settings_obj) -> bool:
    if settings_obj.uvicorn_reload is not None:
        return bool(settings_obj.uvicorn_reload)
    return bool(settings_obj.debug)


def resolve_uvicorn_workers(*, reload_enabled: bool, settings_obj=None) -> int:
    if reload_enabled:
        return 1
    raw = os.environ.get("UVICORN_WORKERS")
    if raw is None or not str(raw).strip():
        raw = getattr(settings_obj, "uvicorn_workers", None)
    if raw is None or not str(raw).strip():
        return 1
    try:
        parsed = int(str(raw).strip())
    except (TypeError, ValueError):
        return 1
    return max(1, parsed)


def configure_watchfiles_environment(*, reload_enabled: bool, force_polling: bool) -> None:
    if reload_enabled and force_polling:
        os.environ["WATCHFILES_FORCE_POLLING"] = "true"


def run_api_app(
    app_path: str,
    *,
    settings_obj,
    host: str = "0.0.0.0",
    port: int = 8000,
) -> None:
    reload_enabled = resolve_reload_enabled(settings_obj)
    configure_watchfiles_environment(
        reload_enabled=reload_enabled,
        force_polling=settings_obj.uvicorn_reload_force_polling,
    )
    workers = resolve_uvicorn_workers(
        reload_enabled=reload_enabled,
        settings_obj=settings_obj,
    )
    run_kwargs: dict[str, Any] = {
        "host": host,
        "port": port,
        "reload": reload_enabled,
    }
    if workers > 1 and not reload_enabled:
        run_kwargs["workers"] = workers
    uvicorn.run(app_path, **run_kwargs)
