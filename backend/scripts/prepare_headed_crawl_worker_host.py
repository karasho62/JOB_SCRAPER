#!/usr/bin/env python3
from __future__ import annotations

import argparse
import hashlib
import os
import shutil
import subprocess
import sys
import tempfile
import urllib.error
import urllib.request
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit


CommandRunner = Callable[..., None]
PipProbe = Callable[[Path], bool]
GetPipDownloader = Callable[[str], bytes]
GET_PIP_URL = "https://bootstrap.pypa.io/get-pip.py"
_GET_PIP_TIMEOUT_SECONDS = 30.0
_CLEARED_ENV_KEYS = (
    "PIP_NO_INDEX",
    "PIP_FIND_LINKS",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "ALL_PROXY",
    "http_proxy",
    "https_proxy",
    "all_proxy",
    "GIT_HTTP_PROXY",
    "GIT_HTTPS_PROXY",
)
HEADED_HOST_PACKAGES: tuple[str, ...] = (
    "fastapi>=0.115.0",
    "uvicorn[standard]>=0.34.0",
    "sqlalchemy>=2.0.36,<2.1",
    "psycopg2-binary>=2.9.10",
    "pydantic>=2.10.0",
    "pydantic-settings>=2.7.0",
    "python-dotenv>=1.0.1",
    "httpx>=0.28.1",
    "cryptography>=44.0.0",
    "filelock>=3.16.1",
    "meilisearch>=0.34.0",
    "requests>=2.32.3",
    "playwright==1.58.0",
)
MANUAL_ACTION_PROFILE_DIRS: tuple[str, ...] = (
    "jobsdb-browser-profile",
    "jobstreet-sg-browser-profile",
    "ctgoodjobs-browser-profile",
    "offertoday-browser-profile",
    "linkedin-browser-profile",
    "linkedin-social-browser-profile",
)
_DOCKER_DATABASE_HOSTS = frozenset({"postgres-db"})
_HOST_DATABASE_OVERRIDE_ENV = "MANUAL_ACTION_HELPER_DATABASE_URL"


@dataclass(frozen=True)
class HostRuntimePaths:
    repo_root: Path
    backend_dir: Path
    venv_dir: Path
    venv_python: Path
    profile_dir: Path
    requirements_file: Path
    requirements_marker_file: Path


def _default_browser_channel() -> str:
    return "msedge" if os.name == "nt" else "chromium"


def _venv_python_path(venv_dir: Path) -> Path:
    venv_bin_dir = "Scripts" if os.name == "nt" else "bin"
    venv_python_name = "python.exe" if os.name == "nt" else "python"
    return venv_dir / venv_bin_dir / venv_python_name


def resolve_runtime_paths(
    repo_root: str | Path | None = None,
    *,
    browser_channel: str | None = None,
) -> HostRuntimePaths:
    resolved_channel = (
        browser_channel
        or os.environ.get("JOBSDB_HEADED_BROWSER_CHANNEL")
        or _default_browser_channel()
    ).strip() or _default_browser_channel()
    resolved_repo_root = (
        Path(repo_root).resolve()
        if repo_root is not None
        else Path(__file__).resolve().parents[2]
    )
    backend_dir = resolved_repo_root / "backend"
    venv_dir = backend_dir / ".host_worker_venv"
    return HostRuntimePaths(
        repo_root=resolved_repo_root,
        backend_dir=backend_dir,
        venv_dir=venv_dir,
        venv_python=_venv_python_path(venv_dir),
        profile_dir=backend_dir / ".host_browser_profiles" / resolved_channel,
        requirements_file=backend_dir / "requirements-headed-host.txt",
        requirements_marker_file=venv_dir / ".requirements.sha256",
    )


def _run_subprocess(args: list[str], *, cwd: Path) -> None:
    env = dict(os.environ)
    for key in _CLEARED_ENV_KEYS:
        env.pop(key, None)
    subprocess.run(args, cwd=str(cwd), check=True, env=env)


def _requirements_hash(requirements_file: Path) -> str:
    return hashlib.sha256(requirements_file.read_bytes()).hexdigest()


def _packages_hash(packages: Sequence[str]) -> str:
    payload = "\n".join(str(pkg).strip() for pkg in packages if str(pkg).strip())
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _venv_uses_system_site_packages(venv_dir: Path) -> bool:
    config_path = venv_dir / "pyvenv.cfg"
    if not config_path.exists():
        return False
    content = config_path.read_text(encoding="utf-8").lower()
    return "include-system-site-packages = true" in content


def _read_pyvenv_cfg(venv_dir: Path) -> dict[str, str]:
    config_path = venv_dir / "pyvenv.cfg"
    if not config_path.exists():
        return {}

    values: dict[str, str] = {}
    for raw_line in config_path.read_text(encoding="utf-8").splitlines():
        if "=" not in raw_line:
            continue
        key, value = raw_line.split("=", 1)
        values[key.strip().lower()] = value.strip()
    return values


def _venv_base_interpreter_exists(venv_dir: Path) -> bool:
    config = _read_pyvenv_cfg(venv_dir)

    executable = config.get("executable")
    if executable:
        return Path(executable).exists()

    home = config.get("home")
    if not home:
        return False

    home_path = Path(home)
    return any(
        (home_path / candidate).exists()
        for candidate in ("python.exe", "python3", "python")
    )


def _python_has_headed_host_packages(python_executable: Path) -> bool:
    if not python_executable.exists():
        return False
    result = subprocess.run(
        [
            str(python_executable),
            "-c",
            "import fastapi, uvicorn, sqlalchemy, psycopg2, pydantic_settings, filelock, meilisearch, requests, playwright",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        check=False,
    )
    return result.returncode == 0


def _python_has_pip(python_executable: Path) -> bool:
    if not python_executable.exists():
        return False
    result = subprocess.run(
        [str(python_executable), "-m", "pip", "--version"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        check=False,
    )
    return result.returncode == 0


def _download_get_pip(url: str) -> bytes:
    with urllib.request.urlopen(url, timeout=_GET_PIP_TIMEOUT_SECONDS) as response:
        return bytes(response.read())


def _venv_apt_package_name() -> str:
    if sys.version_info.major == 3:
        return f"python3.{sys.version_info.minor}-venv"
    return "python3-venv"


def _pip_bootstrap_error(cause: BaseException | str) -> RuntimeError:
    apt_pkg = _venv_apt_package_name()
    return RuntimeError(
        "Failed to create a pip-enabled host virtual environment "
        f"({cause}). Install venv/ensurepip on Debian/Ubuntu with: "
        f"sudo apt-get update && sudo apt-get install -y {apt_pkg}"
    )


def _bootstrap_pip(
    paths: HostRuntimePaths,
    *,
    command_runner: CommandRunner,
    get_pip_downloader: GetPipDownloader,
    cleanup_venv_on_failure: bool,
) -> None:
    tmp_path: Path | None = None
    try:
        payload = get_pip_downloader(GET_PIP_URL)
        if not payload:
            raise ValueError("downloaded get-pip.py was empty")
        with tempfile.NamedTemporaryFile(
            mode="wb",
            suffix="-get-pip.py",
            delete=False,
        ) as tmp_file:
            tmp_file.write(payload)
            tmp_path = Path(tmp_file.name)
        command_runner(
            [str(paths.venv_python), str(tmp_path), "--disable-pip-version-check"],
            cwd=paths.backend_dir,
        )
    except (OSError, ValueError, urllib.error.URLError, subprocess.CalledProcessError) as exc:
        if cleanup_venv_on_failure and paths.venv_dir.exists():
            shutil.rmtree(paths.venv_dir, ignore_errors=True)
        raise _pip_bootstrap_error(exc) from exc
    finally:
        if tmp_path is not None:
            tmp_path.unlink(missing_ok=True)


def _ensure_venv_and_pip(
    paths: HostRuntimePaths,
    *,
    bootstrap_python: list[str],
    command_runner: CommandRunner,
    pip_probe: PipProbe,
    get_pip_downloader: GetPipDownloader,
    needs_install: bool,
) -> None:
    if paths.venv_dir.exists() and (
        not _venv_uses_system_site_packages(paths.venv_dir)
        or not _venv_base_interpreter_exists(paths.venv_dir)
    ):
        shutil.rmtree(paths.venv_dir)

    created_this_call = False
    created_without_pip = False
    if not paths.venv_python.exists():
        created_this_call = True
        try:
            command_runner(
                [*bootstrap_python, "-m", "venv", "--system-site-packages", str(paths.venv_dir)],
                cwd=paths.repo_root,
            )
        except subprocess.CalledProcessError:
            if paths.venv_dir.exists():
                shutil.rmtree(paths.venv_dir, ignore_errors=True)
            try:
                command_runner(
                    [
                        *bootstrap_python,
                        "-m",
                        "venv",
                        "--without-pip",
                        "--system-site-packages",
                        str(paths.venv_dir),
                    ],
                    cwd=paths.repo_root,
                )
            except subprocess.CalledProcessError as fallback_exc:
                if paths.venv_dir.exists():
                    shutil.rmtree(paths.venv_dir, ignore_errors=True)
                raise _pip_bootstrap_error(fallback_exc) from fallback_exc
            created_without_pip = True

    if created_without_pip or (needs_install and not pip_probe(paths.venv_python)):
        _bootstrap_pip(
            paths,
            command_runner=command_runner,
            get_pip_downloader=get_pip_downloader,
            cleanup_venv_on_failure=created_this_call,
        )


def _ensure_manual_action_profile_dirs(paths: HostRuntimePaths) -> list[Path]:
    created: list[Path] = []
    paths.profile_dir.mkdir(parents=True, exist_ok=True)
    created.append(paths.profile_dir)
    manual_actions_root = paths.backend_dir / "runtime" / "manual_actions"
    for profile_name in MANUAL_ACTION_PROFILE_DIRS:
        profile_path = manual_actions_root / profile_name
        profile_path.mkdir(parents=True, exist_ok=True)
        created.append(profile_path)
    return created


def ensure_headed_host_runtime(
    paths: HostRuntimePaths,
    *,
    bootstrap_python: list[str] | None = None,
    command_runner: Callable[..., None] | None = None,
    project_venv_probe: Callable[[Path], bool] | None = None,
    pip_probe: PipProbe | None = None,
    get_pip_downloader: GetPipDownloader | None = None,
) -> HostRuntimePaths:
    bootstrap_python = list(bootstrap_python or [sys.executable])
    uses_default_runner = command_runner is None
    resolved_runner: CommandRunner = command_runner or _run_subprocess
    venv_probe = project_venv_probe or _python_has_headed_host_packages
    resolved_pip_probe: PipProbe = (
        pip_probe
        if pip_probe is not None
        else (_python_has_pip if uses_default_runner else lambda _py: True)
    )
    resolved_get_pip_downloader: GetPipDownloader = get_pip_downloader or _download_get_pip

    _ensure_manual_action_profile_dirs(paths)

    if paths.requirements_file.exists():
        expected_hash = _requirements_hash(paths.requirements_file)
        current_hash = (
            paths.requirements_marker_file.read_text(encoding="utf-8").strip()
            if paths.requirements_marker_file.exists()
            else ""
        )
        needs_install = current_hash != expected_hash
        _ensure_venv_and_pip(
            paths,
            bootstrap_python=bootstrap_python,
            command_runner=resolved_runner,
            pip_probe=resolved_pip_probe,
            get_pip_downloader=resolved_get_pip_downloader,
            needs_install=needs_install,
        )
        if needs_install:
            resolved_runner(
                [
                    str(paths.venv_python),
                    "-m",
                    "pip",
                    "install",
                    "--disable-pip-version-check",
                    "-r",
                    str(paths.requirements_file),
                ],
                cwd=paths.backend_dir,
            )
            paths.requirements_marker_file.parent.mkdir(parents=True, exist_ok=True)
            paths.requirements_marker_file.write_text(expected_hash, encoding="utf-8")

        return paths

    project_venv_dir = paths.backend_dir / ".venv"
    project_venv_python = _venv_python_path(project_venv_dir)
    if project_venv_python.exists() and venv_probe(project_venv_python):
        return HostRuntimePaths(
            repo_root=paths.repo_root,
            backend_dir=paths.backend_dir,
            venv_dir=project_venv_dir,
            venv_python=project_venv_python,
            profile_dir=paths.profile_dir,
            requirements_file=paths.requirements_file,
            requirements_marker_file=project_venv_dir / ".requirements.sha256",
        )

    expected_hash = _packages_hash(HEADED_HOST_PACKAGES)
    current_hash = (
        paths.requirements_marker_file.read_text(encoding="utf-8").strip()
        if paths.requirements_marker_file.exists()
        else ""
    )
    needs_install = current_hash != expected_hash
    _ensure_venv_and_pip(
        paths,
        bootstrap_python=bootstrap_python,
        command_runner=resolved_runner,
        pip_probe=resolved_pip_probe,
        get_pip_downloader=resolved_get_pip_downloader,
        needs_install=needs_install,
    )
    if needs_install:
        resolved_runner(
            [
                str(paths.venv_python),
                "-m",
                "pip",
                "install",
                "--prefer-binary",
                "--disable-pip-version-check",
                *HEADED_HOST_PACKAGES,
            ],
            cwd=paths.backend_dir,
        )
        paths.requirements_marker_file.parent.mkdir(parents=True, exist_ok=True)
        paths.requirements_marker_file.write_text(expected_hash, encoding="utf-8")

    return paths


def _translate_host_database_url(database_url: str, *, backend_dir: Path) -> str:
    backend_str = str(backend_dir)
    if backend_str not in sys.path:
        sys.path.insert(0, backend_str)
    try:
        from app.workers.run_manual_action_helper import resolve_host_database_url

        return resolve_host_database_url(database_url)
    except Exception:
        override = os.environ.get(_HOST_DATABASE_OVERRIDE_ENV, "").strip()
        if override:
            return override
        parsed = urlsplit(database_url)
        if (parsed.hostname or "").lower() not in _DOCKER_DATABASE_HOSTS:
            return database_url
        user_info, separator, _host = parsed.netloc.rpartition("@")
        prefix = f"{user_info}{separator}" if separator else ""
        return urlunsplit(parsed._replace(netloc=f"{prefix}127.0.0.1:5433"))


def _detect_browser_executable(
    browser_channel: str,
    *,
    backend_dir: Path,
) -> tuple[str, str | None]:
    fallback_order = (
        (browser_channel, "msedge", "chrome", "chromium")
        if os.name == "nt"
        else (browser_channel, "chromium", "chrome", "msedge")
    )
    channels = list(dict.fromkeys(ch.strip().lower() for ch in fallback_order if ch and ch.strip()))

    backend_str = str(backend_dir)
    if backend_str not in sys.path:
        sys.path.insert(0, backend_str)
    try:
        from app.host_manual_action_helper import _resolve_browser_executable

        for channel in channels:
            executable = _resolve_browser_executable(channel)
            if executable:
                return channel, executable
    except Exception:
        windows_candidates = {
            "msedge": (
                r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
                r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
            ),
            "chrome": (
                r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
                r"C:\Program Files\Google\Chrome\Application\chrome.exe",
            ),
            "chromium": (),
        }
        command_names = {
            "msedge": ("msedge", "microsoft-edge"),
            "chrome": ("google-chrome", "google-chrome-stable", "chrome"),
            "chromium": ("chromium", "chromium-browser"),
        }
        for channel in channels:
            if sys.platform.startswith("win"):
                for candidate in windows_candidates.get(channel, ()):
                    if Path(candidate).is_file():
                        return channel, candidate
            for cmd in command_names.get(channel, ()):
                resolved = shutil.which(cmd)
                if resolved:
                    return channel, resolved

    return channels[0] if channels else _default_browser_channel(), None


def _build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Prepare (and optionally serve) the host manual-action browser helper."
    )
    parser.add_argument(
        "--serve",
        action="store_true",
        default=False,
        help="Prepare the runtime, detect browser executable, and run app.workers.run_manual_action_helper.",
    )
    parser.add_argument(
        "--browser-channel",
        type=str,
        default=None,
        help="Optional browser channel override (defaults to msedge on Windows, chromium otherwise).",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_argument_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    requested_channel = (
        args.browser_channel
        or os.environ.get("JOBSDB_HEADED_BROWSER_CHANNEL")
        or _default_browser_channel()
    ).strip() or _default_browser_channel()

    paths = resolve_runtime_paths(browser_channel=requested_channel)
    try:
        runtime_paths = ensure_headed_host_runtime(paths)
    except RuntimeError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    print(f"HOST_VENV={runtime_paths.venv_python}")
    print(f"HOST_PROFILE={runtime_paths.profile_dir}")

    if not args.serve:
        return 0

    detected_channel, browser_executable = _detect_browser_executable(
        requested_channel,
        backend_dir=runtime_paths.backend_dir,
    )
    print(f"HOST_BROWSER_CHANNEL={detected_channel}")
    print(f"HOST_BROWSER_EXECUTABLE={browser_executable or 'not_found'}")

    env = dict(os.environ)
    existing_pythonpath = env.get("PYTHONPATH", "").strip()
    env["PYTHONPATH"] = (
        f"{runtime_paths.backend_dir}{os.pathsep}{existing_pythonpath}"
        if existing_pythonpath
        else str(runtime_paths.backend_dir)
    )
    env["JOBSDB_HEADED_BROWSER_CHANNEL"] = detected_channel
    env.setdefault("OFFERTODAY_HEADED_BROWSER_CHANNEL", detected_channel)
    if browser_executable:
        env.setdefault("JOBSDB_HEADED_BROWSER_EXECUTABLE_PATH", browser_executable)
    if env.get("DATABASE_URL"):
        env["DATABASE_URL"] = _translate_host_database_url(
            env["DATABASE_URL"],
            backend_dir=runtime_paths.backend_dir,
        )

    completed = subprocess.run(
        [str(runtime_paths.venv_python), "-m", "app.workers.run_manual_action_helper"],
        cwd=str(runtime_paths.backend_dir),
        env=env,
        check=False,
    )
    return int(completed.returncode)


if __name__ == "__main__":
    raise SystemExit(main())
