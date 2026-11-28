"""UDP socket helpers and free-port allocation."""

from __future__ import annotations

import socket as _socket


def free_port(host: str = "127.0.0.1") -> int:
    """Reserve and release an ephemeral port and return its number."""
    with _socket.socket(_socket.AF_INET, _socket.SOCK_DGRAM) as s:
        s.bind((host, 0))
        return s.getsockname()[1]


def udp_socket(
    host: str = "127.0.0.1", port: int | None = None
) -> _socket.socket:
    """Create a non-blocking UDP socket, optionally bound to ``port``."""
    s = _socket.socket(_socket.AF_INET, _socket.SOCK_DGRAM)
    s.setblocking(False)
    if port is not None:
        s.setsockopt(_socket.SOL_SOCKET, _socket.SO_REUSEADDR, 1)
        s.bind((host, port))
    return s
