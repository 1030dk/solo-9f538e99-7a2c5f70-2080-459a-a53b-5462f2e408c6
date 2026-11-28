"""Middle forwarding proxy: the *only* component that injects faults.

Two UDP relayers run inside one asyncio datagram protocol family:

* media relay (original / repair RTP packets);
* feedback relay (NACK packets), which also enforces the fixed one-way
  feedback delay.

Faults (drop, per-packet extra delay) are delivered to the proxy as a
sequence-number keyed table. The sender and receiver never see them, so the
receiver must genuinely detect loss itself. Retransmission and FEC packets
use distinct payload types, bypass the fault table and only get the fixed
repair one-way delay.
"""

from __future__ import annotations

import asyncio
import contextlib
import socket
from dataclasses import dataclass, field

from .ports import udp_socket
from .rtp import PT_FEC, PT_RETX, parse_nack, parse_rtp


@dataclass
class FaultRule:
    drop: bool
    delay_ms: int


@dataclass
class ProxyStats:
    media_in: int = 0
    media_dropped: int = 0
    media_delayed: int = 0
    nack_in: int = 0
    nack_out: int = 0


class _MediaRelay(asyncio.DatagramProtocol):
    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        downstream: tuple[str, int],
        sock_out: socket.socket,
        faults: dict[int, FaultRule],
        repair_delay_ms: int,
        stats: ProxyStats,
    ) -> None:
        self._loop = loop
        self._downstream = downstream
        self._sock_out = sock_out
        self._faults = faults
        self._repair_delay_ms = repair_delay_ms
        self._stats = stats
        self.transport: asyncio.DatagramTransport | None = None

    def connection_made(self, transport: asyncio.DatagramTransport) -> None:
        self.transport = transport

    def datagram_received(self, data: bytes, addr: tuple) -> None:  # noqa: ARG002
        self._stats.media_in += 1
        try:
            pkt = parse_rtp(data)
        except ValueError:
            return
        is_original = pkt.payload_type not in (PT_RETX, PT_FEC)
        if is_original:
            rule = self._faults.get(pkt.seq)
            if rule is not None:
                if rule.drop:
                    self._stats.media_dropped += 1
                    return
                if rule.delay_ms > 0:
                    self._stats.media_delayed += 1
                    self._loop.call_later(
                        rule.delay_ms / 1000.0,
                        self._forward,
                        data,
                    )
                    return
        else:
            # Repair traffic: fixed one-way delay, never fault-tabled.
            if self._repair_delay_ms > 0:
                self._loop.call_later(
                    self._repair_delay_ms / 1000.0,
                    self._forward,
                    data,
                )
                return
        self._forward(data)

    def _forward(self, data: bytes) -> None:
        with contextlib.suppress(OSError):
            self._sock_out.sendto(data, self._downstream)


class _FeedbackRelay(asyncio.DatagramProtocol):
    def __init__(
        self,
        loop: asyncio.AbstractEventLoop,
        downstream: tuple[str, int],
        sock_out,
        feedback_delay_ms: int,
        stats: ProxyStats,
    ) -> None:
        self._loop = loop
        self._downstream = downstream
        self._sock_out = sock_out
        self._feedback_delay_ms = feedback_delay_ms
        self._stats = stats
        self.transport: asyncio.DatagramTransport | None = None

    def connection_made(self, transport: asyncio.DatagramTransport) -> None:
        self.transport = transport

    def datagram_received(self, data: bytes, addr: tuple) -> None:  # noqa: ARG002
        try:
            parse_nack(data)
        except ValueError:
            return
        self._stats.nack_in += 1
        if self._feedback_delay_ms > 0:
            self._loop.call_later(
                self._feedback_delay_ms / 1000.0, self._forward, data
            )
        else:
            self._forward(data)

    def _forward(self, data: bytes) -> None:
        with contextlib.suppress(OSError):
            self._sock_out.sendto(data, self._downstream)
            self._stats.nack_out += 1


@dataclass
class Proxy:
    media_listen_port: int
    feedback_listen_port: int
    media_transport: asyncio.DatagramTransport
    feedback_transport: asyncio.DatagramTransport
    media_sock_out: object
    feedback_sock_out: object
    stats: ProxyStats = field(default_factory=ProxyStats)

    async def aclose(self) -> None:
        self.media_transport.close()
        self.feedback_transport.close()
        for s in (self.media_sock_out, self.feedback_sock_out):
            with contextlib.suppress(OSError):
                s.close()


async def start_proxy(
    host: str,
    media_listen_port: int,
    feedback_listen_port: int,
    receiver_media_addr: tuple[str, int],
    sender_feedback_addr: tuple[str, int],
    faults: dict[int, FaultRule],
    repair_delay_ms: int,
    feedback_delay_ms: int,
) -> Proxy:
    loop = asyncio.get_running_loop()
    stats = ProxyStats()

    media_in_sock = udp_socket(host, media_listen_port)
    media_out_sock = udp_socket(host)
    fb_in_sock = udp_socket(host, feedback_listen_port)
    fb_out_sock = udp_socket(host)

    media_proto = _MediaRelay(
        loop, receiver_media_addr, media_out_sock, faults, repair_delay_ms, stats
    )
    fb_proto = _FeedbackRelay(
        loop, sender_feedback_addr, fb_out_sock, feedback_delay_ms, stats
    )

    media_transport, _ = await loop.create_datagram_endpoint(
        lambda: media_proto, sock=media_in_sock
    )
    fb_transport, _ = await loop.create_datagram_endpoint(
        lambda: fb_proto, sock=fb_in_sock
    )

    return Proxy(
        media_listen_port=media_listen_port,
        feedback_listen_port=feedback_listen_port,
        media_transport=media_transport,
        feedback_transport=fb_transport,
        media_sock_out=media_out_sock,
        feedback_sock_out=fb_out_sock,
        stats=stats,
    )
