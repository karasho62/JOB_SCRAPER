"""Scoped Linux Docker TCP bridge forwarding RFC1918 docker0 ports to loopback Chrome CDP."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from ipaddress import IPv4Address, IPv4Network, IPv6Address, ip_address
import logging
import socket
import struct
import sys
import threading
from typing import Any

logger = logging.getLogger(__name__)

_RFC1918_NETWORKS: tuple[IPv4Network, ...] = (
    IPv4Network("10.0.0.0/8"),
    IPv4Network("172.16.0.0/12"),
    IPv4Network("192.168.0.0/16"),
)
_LOOPBACK_NETWORK = IPv4Network("127.0.0.0/8")
_DISABLED_BIND_VALUES = frozenset({"off", "none", "false", "0"})
_SIOCGIFADDR = 0x8915
_RELAY_CHUNK_SIZE = 65536

DEFAULT_ALLOWED_BRIDGE_CIDRS: tuple[str, ...] = ("172.16.0.0/12",)
MAX_CONNECTIONS_PER_PORT = 64


def is_rfc1918_bridge_bind_ipv4(raw_ip: str, *, allow_loopback: bool = False) -> bool:
    """Return True only for explicit RFC1918 IPv4 addresses (optionally loopback in tests)."""
    cleaned = str(raw_ip or "").strip()
    if not cleaned or "/" in cleaned:
        return False
    try:
        addr = IPv4Address(cleaned)
    except ValueError:
        return False
    if addr.is_unspecified or addr.is_multicast or addr.is_link_local or addr.is_reserved:
        return False
    if any(addr in network for network in _RFC1918_NETWORKS):
        return True
    return allow_loopback and addr in _LOOPBACK_NETWORK


def _is_allowed_cidr_subset(network: IPv4Network, *, allow_loopback: bool = False) -> bool:
    if network.prefixlen == 0:
        return False
    if any(network.subnet_of(allowed) for allowed in _RFC1918_NETWORKS):
        return True
    return allow_loopback and network.subnet_of(_LOOPBACK_NETWORK)


def parse_allowed_bridge_cidrs(
    raw: str | None,
    *,
    allow_loopback: bool = False,
) -> tuple[IPv4Network, ...]:
    """Parse comma-separated IPv4 CIDR allowlist; fail closed on invalid/broad entries."""
    if raw is None or not str(raw).strip():
        return tuple(IPv4Network(cidr) for cidr in DEFAULT_ALLOWED_BRIDGE_CIDRS)

    networks: list[IPv4Network] = []
    for part in str(raw).split(","):
        token = part.strip()
        if not token:
            continue
        try:
            network = IPv4Network(token, strict=False)
        except ValueError as exc:
            raise ValueError(f"Invalid CDP bridge allowed CIDR {token!r}") from exc
        if not _is_allowed_cidr_subset(network, allow_loopback=allow_loopback):
            raise ValueError(
                f"Disallowed CDP bridge CIDR {token!r}: must be a subset of RFC1918 networks"
            )
        networks.append(network)

    if not networks:
        raise ValueError("CDP bridge allowed CIDRs must contain at least one valid IPv4 CIDR")
    return tuple(networks)


def is_allowed_cdp_bridge_peer(peer_ip: str, allowed_cidrs: Sequence[IPv4Network]) -> bool:
    """Return True when peer_ip (unwrapping IPv4-mapped IPv6) falls inside allowed_cidrs."""
    cleaned = str(peer_ip or "").strip()
    if not cleaned:
        return False
    try:
        addr = ip_address(cleaned)
    except ValueError:
        return False
    if isinstance(addr, IPv6Address):
        if addr.ipv4_mapped is None:
            return False
        addr = addr.ipv4_mapped
    return any(addr in cidr for cidr in allowed_cidrs)


def detect_linux_docker_bridge_ipv4(interface: str = "docker0") -> str | None:
    """Detect Linux docker0 IPv4 via SIOCGIFADDR without importing fcntl off Linux."""
    if not sys.platform.startswith("linux"):
        return None
    import fcntl

    ifreq = struct.pack("256s", interface[:15].encode("utf-8"))
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            res = fcntl.ioctl(sock.fileno(), _SIOCGIFADDR, ifreq)
    except OSError:
        return None
    detected = socket.inet_ntoa(res[20:24])
    return detected if is_rfc1918_bridge_bind_ipv4(detected) else None


def resolve_cdp_bridge_bind_host(
    configured_host: str | None,
    *,
    platform_name: str | None = None,
    detector: Callable[[], str | None] = detect_linux_docker_bridge_ipv4,
) -> str | None:
    """Resolve bind host: 'off' -> None, empty/'auto' -> Linux docker0, explicit -> validated IP."""
    normalized = str(configured_host or "").strip()
    if normalized.lower() in _DISABLED_BIND_VALUES:
        return None
    if not normalized or normalized.lower() == "auto":
        resolved_platform = platform_name or sys.platform
        if not resolved_platform.startswith("linux"):
            return None
        detected = detector()
        if detected is None:
            return None
        if not is_rfc1918_bridge_bind_ipv4(detected):
            logger.warning(
                "Ignoring non-RFC1918 auto-detected Docker bridge address: %s",
                detected,
            )
            return None
        return str(IPv4Address(detected))

    if not is_rfc1918_bridge_bind_ipv4(normalized):
        raise ValueError(
            f"Invalid CDP bridge bind host {normalized!r}: "
            "must be an explicit RFC1918 IPv4 address, 'auto', or 'off'"
        )
    return str(IPv4Address(normalized))


@dataclass(eq=False)
class _ActiveRelay:
    task: asyncio.Task[None]
    client_writer: asyncio.StreamWriter
    upstream_writer: asyncio.StreamWriter | None = None


@dataclass
class _BridgePortState:
    debug_port: int
    server: asyncio.Server
    connections: set[_ActiveRelay] = field(default_factory=set)
    closed: bool = False


def _abort_writer(writer: asyncio.StreamWriter | None) -> None:
    if writer is None:
        return
    transport = writer.transport
    if transport is not None and not transport.is_closing():
        transport.abort()
    else:
        try:
            writer.close()
        except Exception:  # noqa: BLE001
            pass


def _create_bound_ipv4_socket(bind_host: str, port: int) -> socket.socket:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((bind_host, port))
        sock.setblocking(False)
        return sock
    except BaseException:
        sock.close()
        raise


class LoopbackCdpBridgeManager:
    """Own a dedicated asyncio daemon thread forwarding allowed Docker peers to loopback CDP."""

    def __init__(
        self,
        *,
        bind_host: str | None = None,
        allowed_cidrs: Sequence[IPv4Network] | None = None,
        target_host: str = "127.0.0.1",
        target_port_mapper: Callable[[int], int] | None = None,
        allow_loopback_bind: bool = False,
        max_connections_per_port: int = MAX_CONNECTIONS_PER_PORT,
    ) -> None:
        if bind_host is not None and not is_rfc1918_bridge_bind_ipv4(
            bind_host,
            allow_loopback=allow_loopback_bind,
        ):
            raise ValueError(
                f"Invalid CDP bridge bind_host {bind_host!r}: must be an RFC1918 IPv4 address"
            )
        if allowed_cidrs is None:
            resolved_cidrs = parse_allowed_bridge_cidrs(None)
        else:
            cidr_tuple = tuple(allowed_cidrs)
            if not cidr_tuple or any(
                not _is_allowed_cidr_subset(net, allow_loopback=allow_loopback_bind)
                for net in cidr_tuple
            ):
                raise ValueError("allowed_cidrs must contain valid RFC1918 IPv4 CIDRs")
            resolved_cidrs = cidr_tuple

        self._bind_host = str(IPv4Address(bind_host)) if bind_host is not None else None
        self._allowed_cidrs: tuple[IPv4Network, ...] = resolved_cidrs
        self._target_host = target_host
        self._target_port_mapper = target_port_mapper
        self._max_connections_per_port = max(1, int(max_connections_per_port))

        # _lifecycle_lock serializes start/stop/ensure_port/remove_port/sync_ports across callers.
        # _state_lock is a leaf lock used only for snapshots shared with the event loop thread.
        self._lifecycle_lock = threading.Lock()
        self._state_lock = threading.Lock()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._thread: threading.Thread | None = None
        self._started = False
        self._stopped = False
        self._ports: dict[int, _BridgePortState] = {}
        self._active_ports: set[int] = set()
        self._failed_ports: dict[str, str] = {}

    @property
    def enabled(self) -> bool:
        return self._bind_host is not None

    @property
    def bind_host(self) -> str | None:
        return self._bind_host

    @property
    def allowed_cidrs(self) -> tuple[IPv4Network, ...]:
        return self._allowed_cidrs

    def _start_locked(self) -> None:
        if self._bind_host is None or self._stopped:
            return
        if self._started and self._thread is not None and self._thread.is_alive():
            return
        ready = threading.Event()
        loop = asyncio.new_event_loop()
        self._loop = loop

        def _runner() -> None:
            asyncio.set_event_loop(loop)
            loop.call_soon(ready.set)
            try:
                loop.run_forever()
            finally:
                pending = asyncio.all_tasks(loop)
                for task in pending:
                    task.cancel()
                if pending:
                    loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
                loop.close()

        thread = threading.Thread(
            target=_runner,
            name="cdp-bridge-loop",
            daemon=True,
        )
        self._thread = thread
        self._started = True
        thread.start()

        if not ready.wait(timeout=5.0):
            self._stop_locked()
            raise RuntimeError("CDP bridge event loop failed to start")

    def _stop_locked(self) -> None:
        loop = self._loop
        thread = self._thread
        self._stopped = True
        self._started = False
        self._loop = None
        self._thread = None

        if loop is not None and not loop.is_closed() and loop.is_running():
            try:
                future = asyncio.run_coroutine_threadsafe(self._shutdown_all_async(), loop)
                future.result(timeout=5.0)
            except Exception as exc:  # noqa: BLE001
                logger.warning("CDP bridge shutdown encountered error: %s", type(exc).__name__)
            try:
                loop.call_soon_threadsafe(loop.stop)
            except RuntimeError:
                pass

        if thread is not None and thread.is_alive():
            thread.join(timeout=5.0)

        with self._state_lock:
            self._ports.clear()
            self._active_ports.clear()
            self._failed_ports.clear()

    def start(self) -> None:
        if self._bind_host is None:
            return
        with self._lifecycle_lock:
            self._start_locked()

    def stop(self) -> None:
        with self._lifecycle_lock:
            self._stop_locked()

    def ensure_port(
        self,
        debug_port: int,
        *,
        prebound_sock: socket.socket | None = None,
    ) -> tuple[bool, str | None]:
        port = int(debug_port)
        if not self.enabled or self._bind_host is None:
            if prebound_sock is not None:
                prebound_sock.close()
            return False, "cdp_bridge_disabled"
        if port < 1 or port > 65535:
            if prebound_sock is not None:
                prebound_sock.close()
            return False, f"invalid_port:{port}"

        with self._lifecycle_lock:
            if self._stopped:
                if prebound_sock is not None:
                    prebound_sock.close()
                return False, "cdp_bridge_stopped"
            if not self._started or self._loop is None or self._loop.is_closed():
                try:
                    self._start_locked()
                except Exception as exc:  # noqa: BLE001
                    if prebound_sock is not None:
                        prebound_sock.close()
                    msg = f"{type(exc).__name__}: {exc}"
                    with self._state_lock:
                        self._failed_ports[str(port)] = msg
                    return False, msg
            loop = self._loop
            if loop is None or loop.is_closed() or not loop.is_running():
                if prebound_sock is not None:
                    prebound_sock.close()
                return False, "cdp_bridge_not_running"

            try:
                future = asyncio.run_coroutine_threadsafe(
                    self._ensure_port_async(port, prebound_sock),
                    loop,
                )
            except Exception as exc:  # noqa: BLE001
                if prebound_sock is not None:
                    try:
                        prebound_sock.close()
                    except OSError:
                        pass
                msg = f"{type(exc).__name__}: {exc}"
                with self._state_lock:
                    self._failed_ports[str(port)] = msg
                return False, msg

            # Ownership of prebound_sock has transferred atomically to _ensure_port_async.
            prebound_sock = None
            try:
                return future.result(timeout=5.0)
            except Exception as exc:  # noqa: BLE001
                msg = f"{type(exc).__name__}: {exc}"
                with self._state_lock:
                    self._failed_ports[str(port)] = msg
                return False, msg

    def remove_port(self, debug_port: int) -> None:
        port = int(debug_port)
        with self._lifecycle_lock:
            with self._state_lock:
                self._failed_ports.pop(str(port), None)
            loop = self._loop
            if loop is None or loop.is_closed() or not loop.is_running():
                with self._state_lock:
                    self._ports.pop(port, None)
                    self._active_ports.discard(port)
                return
            try:
                future = asyncio.run_coroutine_threadsafe(self._remove_port_async(port), loop)
                future.result(timeout=5.0)
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "CDP bridge failed removing port %s: %s",
                    port,
                    type(exc).__name__,
                )

    def sync_ports(
        self,
        live_ports: Iterable[int],
        *,
        keep_ports: Iterable[int] = (),
    ) -> dict[str, Any]:
        desired = {
            int(port)
            for port in (*live_ports, *keep_ports)
            if 1 <= int(port) <= 65535
        }
        with self._lifecycle_lock:
            if not self.enabled or self._stopped:
                return self.status()
            loop = self._loop
            if loop is None or loop.is_closed() or not loop.is_running():
                return self.status()
            try:
                future = asyncio.run_coroutine_threadsafe(
                    self._sync_ports_async(desired),
                    loop,
                )
                future.result(timeout=5.0)
            except Exception as exc:  # noqa: BLE001
                logger.warning(
                    "CDP bridge sync_ports failed: %s",
                    type(exc).__name__,
                )
        return self.status()

    def is_port_bridged(self, debug_port: int) -> bool:
        with self._state_lock:
            return int(debug_port) in self._active_ports

    def port_error(self, debug_port: int) -> str | None:
        with self._state_lock:
            return self._failed_ports.get(str(int(debug_port)))

    def status(self) -> dict[str, Any]:
        with self._state_lock:
            active_ports = sorted(self._active_ports)
            failed_ports = dict(self._failed_ports)
        return {
            "enabled": self.enabled,
            "bind_host": self._bind_host,
            "allowed_cidrs": [str(cidr) for cidr in self._allowed_cidrs],
            "active_ports": active_ports,
            "failed_ports": failed_ports,
        }

    async def _sync_ports_async(self, desired: set[int]) -> None:
        stale_ports = [port for port in self._ports if port not in desired]
        with self._state_lock:
            stale_failed = [key for key in self._failed_ports if int(key) not in desired]
            for key in stale_failed:
                self._failed_ports.pop(key, None)
        for port in sorted(stale_ports):
            await self._remove_port_async(port)
        for port in sorted(desired):
            await self._ensure_port_async(port, None)

    async def _ensure_port_async(
        self,
        debug_port: int,
        prebound_sock: socket.socket | None,
    ) -> tuple[bool, str | None]:
        sock: socket.socket | None = prebound_sock
        port_state: _BridgePortState | None = None
        try:
            existing = self._ports.get(debug_port)
            if existing is not None and not existing.closed:
                with self._state_lock:
                    self._failed_ports.pop(str(debug_port), None)
                return True, None

            assert self._bind_host is not None
            if sock is None:
                sock = _create_bound_ipv4_socket(self._bind_host, debug_port)
            else:
                sock.setblocking(False)

            async def _on_client(
                reader: asyncio.StreamReader,
                writer: asyncio.StreamWriter,
            ) -> None:
                assert port_state is not None
                await self._handle_client(port_state, reader, writer)

            server = await asyncio.start_server(_on_client, sock=sock, backlog=64)
            sock = None  # owned by asyncio.Server
            port_state = _BridgePortState(debug_port=debug_port, server=server)
            self._ports[debug_port] = port_state
            with self._state_lock:
                self._active_ports.add(debug_port)
                self._failed_ports.pop(str(debug_port), None)
            return True, None
        except OSError as exc:
            message = f"bind_failed:{exc.errno or type(exc).__name__}: {exc}"
            with self._state_lock:
                self._active_ports.discard(debug_port)
                self._failed_ports[str(debug_port)] = message
            logger.warning(
                "CDP bridge bind failed host=%s port=%s error=%s",
                self._bind_host,
                debug_port,
                message,
            )
            return False, message
        finally:
            if sock is not None:
                try:
                    sock.close()
                except OSError:
                    pass

    async def _remove_port_async(self, debug_port: int) -> None:
        port_state = self._ports.pop(debug_port, None)
        with self._state_lock:
            self._active_ports.discard(debug_port)
            self._failed_ports.pop(str(debug_port), None)
        if port_state is not None:
            await self._close_port_state(port_state)

    async def _shutdown_all_async(self) -> None:
        states = list(self._ports.values())
        self._ports.clear()
        with self._state_lock:
            self._active_ports.clear()
        if states:
            await asyncio.gather(
                *(self._close_port_state(state) for state in states),
                return_exceptions=True,
            )

    async def _close_port_state(self, port_state: _BridgePortState) -> None:
        port_state.closed = True
        port_state.server.close()
        relays = list(port_state.connections)
        for relay in relays:
            _abort_writer(relay.client_writer)
            _abort_writer(relay.upstream_writer)
            relay.task.cancel()
        if relays:
            await asyncio.gather(*(relay.task for relay in relays), return_exceptions=True)
        try:
            await port_state.server.wait_closed()
        except Exception:  # noqa: BLE001
            pass

    async def _handle_client(
        self,
        port_state: _BridgePortState,
        client_reader: asyncio.StreamReader,
        client_writer: asyncio.StreamWriter,
    ) -> None:
        peername = client_writer.get_extra_info("peername")
        peer_ip = str(peername[0]) if isinstance(peername, tuple) and peername else ""
        if not is_allowed_cdp_bridge_peer(peer_ip, self._allowed_cidrs):
            logger.warning(
                "CDP bridge rejected disallowed peer=%s port=%s",
                peer_ip or "unknown",
                port_state.debug_port,
            )
            _abort_writer(client_writer)
            return

        if port_state.closed or len(port_state.connections) >= self._max_connections_per_port:
            _abort_writer(client_writer)
            return

        current_task = asyncio.current_task()
        assert current_task is not None
        relay = _ActiveRelay(task=current_task, client_writer=client_writer)
        port_state.connections.add(relay)
        upstream_writer: asyncio.StreamWriter | None = None
        pipe_tasks: list[asyncio.Task[None]] = []
        try:
            upstream_port = (
                self._target_port_mapper(port_state.debug_port)
                if self._target_port_mapper is not None
                else port_state.debug_port
            )
            upstream_reader, opened_writer = await asyncio.wait_for(
                asyncio.open_connection(
                    self._target_host,
                    upstream_port,
                ),
                timeout=5.0,
            )
            upstream_writer = opened_writer
            relay.upstream_writer = opened_writer
            if port_state.closed:
                return

            pipe_tasks = [
                asyncio.create_task(self._pipe(client_reader, opened_writer)),
                asyncio.create_task(self._pipe(upstream_reader, client_writer)),
            ]
            done, pending = await asyncio.wait(
                pipe_tasks,
                return_when=asyncio.FIRST_COMPLETED,
            )
            for pending_task in pending:
                pending_task.cancel()
            await asyncio.gather(*done, *pending, return_exceptions=True)
        except (OSError, TimeoutError, asyncio.CancelledError):
            pass
        finally:
            port_state.connections.discard(relay)
            _abort_writer(upstream_writer)
            _abort_writer(client_writer)
            for pipe_task in pipe_tasks:
                if not pipe_task.done():
                    pipe_task.cancel()
            if pipe_tasks:
                await asyncio.gather(*pipe_tasks, return_exceptions=True)

    @staticmethod
    async def _pipe(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        while True:
            data = await reader.read(_RELAY_CHUNK_SIZE)
            if not data:
                if not writer.is_closing():
                    try:
                        writer.write_eof()
                    except (OSError, NotImplementedError):
                        pass
                return
            writer.write(data)
            await writer.drain()
