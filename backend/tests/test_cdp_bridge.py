"""Unit and real-socket tests for the Linux scoped loopback CDP TCP bridge."""

from __future__ import annotations

import ipaddress
import socket
import threading
import time
from types import SimpleNamespace

import pytest

from app.manual_actions import cdp_bridge as cdp_bridge_mod
from app.manual_actions.cdp_bridge import (
    DEFAULT_ALLOWED_BRIDGE_CIDRS,
    LoopbackCdpBridgeManager,
    detect_linux_docker_bridge_ipv4,
    is_allowed_cdp_bridge_peer,
    is_rfc1918_bridge_bind_ipv4,
    parse_allowed_bridge_cidrs,
    resolve_cdp_bridge_bind_host,
)


class _EchoServer:
    def __init__(self) -> None:
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind(("127.0.0.1", 0))
        self._sock.listen(16)
        self.port = int(self._sock.getsockname()[1])
        self._stop = threading.Event()
        self._clients: list[socket.socket] = []
        self._lock = threading.Lock()
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def _serve(self) -> None:
        while not self._stop.is_set():
            try:
                self._sock.settimeout(0.1)
                conn, _ = self._sock.accept()
            except TimeoutError:
                continue
            except OSError:
                break
            with self._lock:
                self._clients.append(conn)
            threading.Thread(target=self._echo, args=(conn,), daemon=True).start()

    def _echo(self, conn: socket.socket) -> None:
        try:
            while not self._stop.is_set():
                data = conn.recv(4096)
                if not data:
                    break
                conn.sendall(data)
        except OSError:
            pass
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def close(self) -> None:
        self._stop.set()
        try:
            self._sock.close()
        except OSError:
            pass
        with self._lock:
            clients = list(self._clients)
        for conn in clients:
            try:
                conn.close()
            except OSError:
                pass
        self._thread.join(timeout=2.0)


def _find_free_loopback_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def test_resolve_cdp_bridge_bind_host_platform_and_validation() -> None:
    assert (
        resolve_cdp_bridge_bind_host(
            None,
            platform_name="linux",
            detector=lambda: "172.17.0.1",
        )
        == "172.17.0.1"
    )
    assert (
        resolve_cdp_bridge_bind_host(
            "auto",
            platform_name="linux",
            detector=lambda: "172.17.0.1",
        )
        == "172.17.0.1"
    )
    assert (
        resolve_cdp_bridge_bind_host(
            None,
            platform_name="darwin",
            detector=lambda: "172.17.0.1",
        )
        is None
    )
    assert (
        resolve_cdp_bridge_bind_host(
            "auto",
            platform_name="win32",
            detector=lambda: "172.17.0.1",
        )
        is None
    )
    for disabled in ("off", "NONE", "false", "0"):
        assert (
            resolve_cdp_bridge_bind_host(
                disabled,
                platform_name="linux",
                detector=lambda: "172.17.0.1",
            )
            is None
        )
    for valid_ip in ("10.0.0.1", "172.17.0.1", "192.168.1.50"):
        assert is_rfc1918_bridge_bind_ipv4(valid_ip) is True
        assert resolve_cdp_bridge_bind_host(valid_ip, platform_name="darwin") == valid_ip

    for invalid_ip in (
        "0.0.0.0",
        "::",
        "::1",
        "127.0.0.1",
        "127.0.0.2",
        "169.254.1.1",
        "100.64.0.1",
        "224.0.0.1",
        "8.8.8.8",
        "docker0",
        "172.17.0.0/16",
    ):
        assert is_rfc1918_bridge_bind_ipv4(invalid_ip) is False
        with pytest.raises(ValueError):
            resolve_cdp_bridge_bind_host(invalid_ip, platform_name="linux")

    assert (
        resolve_cdp_bridge_bind_host(
            "auto",
            platform_name="linux",
            detector=lambda: "100.64.0.1",
        )
        is None
    )


def test_detect_linux_docker_bridge_ipv4_portable_non_linux(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(cdp_bridge_mod, "sys", SimpleNamespace(platform="darwin"))
    assert detect_linux_docker_bridge_ipv4("docker0") is None


def test_parse_allowed_bridge_cidrs_and_peer_matching() -> None:
    assert DEFAULT_ALLOWED_BRIDGE_CIDRS == ("172.16.0.0/12",)
    default_cidrs = parse_allowed_bridge_cidrs(None)
    assert default_cidrs == (ipaddress.IPv4Network("172.16.0.0/12"),)

    assert is_allowed_cdp_bridge_peer("172.18.0.5", default_cidrs) is True
    assert is_allowed_cdp_bridge_peer("::ffff:172.18.0.5", default_cidrs) is True
    for blocked in ("192.168.1.10", "10.0.0.5", "100.64.0.1", "8.8.8.8", "127.0.0.1", "::1", "bad"):
        assert is_allowed_cdp_bridge_peer(blocked, default_cidrs) is False

    narrow = parse_allowed_bridge_cidrs("172.18.0.0/16")
    assert is_allowed_cdp_bridge_peer("172.18.0.5", narrow) is True
    assert is_allowed_cdp_bridge_peer("172.17.0.5", narrow) is False

    for bad_cidr in (
        "0.0.0.0/0",
        "8.8.8.0/24",
        "100.64.0.0/10",
        "169.254.0.0/16",
        "127.0.0.0/8",
        "172.0.0.0/8",
        "not-a-cidr",
        ",",
    ):
        with pytest.raises(ValueError):
            parse_allowed_bridge_cidrs(bad_cidr)

    loopback_cidrs = parse_allowed_bridge_cidrs("127.0.0.0/8", allow_loopback=True)
    assert is_allowed_cdp_bridge_peer("127.0.0.1", loopback_cidrs) is True
    assert is_allowed_cdp_bridge_peer("::ffff:127.0.0.1", loopback_cidrs) is True


def test_bridge_manager_disabled_starts_no_threads() -> None:
    before = {t.ident for t in threading.enumerate()}
    manager = LoopbackCdpBridgeManager(bind_host=None)
    assert manager.enabled is False
    manager.start()
    ok, err = manager.ensure_port(47810)
    assert ok is False
    assert err == "cdp_bridge_disabled"
    assert manager.status()["enabled"] is False
    manager.stop()
    after = {t.ident for t in threading.enumerate()}
    assert after == before


def test_bridge_manager_tcp_forwarding_sync_teardown_and_errors() -> None:
    echo = _EchoServer()
    listen_port_1 = _find_free_loopback_port()
    listen_port_2 = _find_free_loopback_port()
    while listen_port_2 == listen_port_1:
        listen_port_2 = _find_free_loopback_port()

    before_threads = {t.ident for t in threading.enumerate()}
    manager = LoopbackCdpBridgeManager(
        bind_host="127.0.0.1",
        allowed_cidrs=parse_allowed_bridge_cidrs("127.0.0.0/8", allow_loopback=True),
        target_host="127.0.0.1",
        target_port_mapper=lambda _port: echo.port,
        allow_loopback_bind=True,
    )
    try:
        manager.start()
        ok, err = manager.ensure_port(listen_port_1)
        assert (ok, err) == (True, None)
        assert manager.is_port_bridged(listen_port_1) is True
        # Idempotent ensure_port.
        assert manager.ensure_port(listen_port_1) == (True, None)

        # Bidirectional echo forwarding.
        with socket.create_connection(("127.0.0.1", listen_port_1), timeout=2.0) as client:
            client.sendall(b"ping-cdp")
            assert client.recv(64) == b"ping-cdp"

        # Active stream teardown on remove_port().
        active_conn = socket.create_connection(("127.0.0.1", listen_port_1), timeout=2.0)
        active_conn.settimeout(2.0)
        active_conn.sendall(b"hello")
        assert active_conn.recv(64) == b"hello"
        manager.remove_port(listen_port_1)
        assert manager.is_port_bridged(listen_port_1) is False
        # Peer should see EOF or reset promptly because bridge aborted both sides.
        try:
            trailing = active_conn.recv(64)
            assert trailing == b""
        except OSError:
            pass
        finally:
            active_conn.close()

        # sync_ports adds listen_port_2 and removes stale ports.
        status = manager.sync_ports([listen_port_2])
        assert status["active_ports"] == [listen_port_2]
        assert status["failed_ports"] == {}

        # EADDRINUSE is recorded cleanly in failed_ports without crashing.
        blocker = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        blocker.bind(("127.0.0.1", 0))
        blocker.listen(1)
        blocked_port = int(blocker.getsockname()[1])
        try:
            ok_blocked, err_blocked = manager.ensure_port(blocked_port)
            assert ok_blocked is False
            assert err_blocked is not None
            assert str(blocked_port) in manager.status()["failed_ports"]
            assert manager.port_error(blocked_port) == err_blocked
        finally:
            blocker.close()

        # Removing port clears failed_ports entry.
        manager.remove_port(blocked_port)
        assert str(blocked_port) not in manager.status()["failed_ports"]

        # Unauthorized peer rejection closes socket immediately.
        unauth_manager = LoopbackCdpBridgeManager(
            bind_host="127.0.0.1",
            allowed_cidrs=parse_allowed_bridge_cidrs("172.18.0.0/16"),
            target_host="127.0.0.1",
            target_port_mapper=lambda _port: echo.port,
            allow_loopback_bind=True,
        )
        unauth_port = _find_free_loopback_port()
        try:
            unauth_manager.start()
            assert unauth_manager.ensure_port(unauth_port) == (True, None)
            with socket.create_connection(("127.0.0.1", unauth_port), timeout=2.0) as bad_client:
                bad_client.settimeout(2.0)
                bad_client.sendall(b"should-drop")
                try:
                    assert bad_client.recv(64) == b""
                except OSError:
                    pass
        finally:
            unauth_manager.stop()
    finally:
        manager.stop()
        manager.stop()  # idempotent
        echo.close()

    # Zero leaked threads after stop().
    deadline = time.monotonic() + 2.0
    while time.monotonic() < deadline:
        after_threads = {t.ident for t in threading.enumerate()}
        if after_threads.issubset(before_threads):
            break
        time.sleep(0.05)
    assert {t.ident for t in threading.enumerate()}.issubset(before_threads)


def test_bridge_manager_ensure_port_after_stop_does_not_restart_thread() -> None:
    before_threads = {t.ident for t in threading.enumerate()}
    port = _find_free_loopback_port()
    manager = LoopbackCdpBridgeManager(
        bind_host="127.0.0.1",
        allowed_cidrs=parse_allowed_bridge_cidrs("127.0.0.0/8", allow_loopback=True),
        allow_loopback_bind=True,
    )
    manager.start()
    manager.stop()

    ok, err = manager.ensure_port(port)
    assert ok is False
    assert err == "cdp_bridge_stopped"
    assert manager.is_port_bridged(port) is False
    assert {t.ident for t in threading.enumerate()}.issubset(before_threads)


def test_bridge_manager_sync_ports_keep_ports_preserves_inflight_listener() -> None:
    keep_port = _find_free_loopback_port()
    stale_port = _find_free_loopback_port()
    while stale_port == keep_port:
        stale_port = _find_free_loopback_port()
    manager = LoopbackCdpBridgeManager(
        bind_host="127.0.0.1",
        allowed_cidrs=parse_allowed_bridge_cidrs("127.0.0.0/8", allow_loopback=True),
        allow_loopback_bind=True,
    )
    try:
        manager.start()
        assert manager.ensure_port(keep_port) == (True, None)
        assert manager.ensure_port(stale_port) == (True, None)

        status = manager.sync_ports([], keep_ports=[keep_port])
        assert status["active_ports"] == [keep_port]
        assert manager.is_port_bridged(keep_port) is True
        assert manager.is_port_bridged(stale_port) is False
    finally:
        manager.stop()
