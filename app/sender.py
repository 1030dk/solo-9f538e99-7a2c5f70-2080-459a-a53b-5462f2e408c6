"""RTP sender: paced originals plus one of two repair strategies.

The sender has no knowledge of the fault table. In ``nack`` mode it only
retransmits when the receiver's feedback asks for a sequence number, and at
most one extra media packet per group is allowed (retransmission and
redundancy share that budget). In ``red`` mode it proactively emits one XOR
FEC packet per group instead.
"""

from __future__ import annotations

import asyncio
import contextlib
from dataclasses import dataclass, field

from .ports import udp_socket
from .rtp import (
    GROUP_SIZE,
    PT_RETX,
    build_fec,
    build_media,
    build_retx,
    parse_nack,
    seq_add,
    xor_payloads,
)

SSRC = 0xC0FFEE
CLOCK_STEP = 320  # 20 ms of a 16 kHz clock, used as RTP timestamp step


@dataclass
class SenderStats:
    original_packets_sent: int = 0
    repair_packets_sent: int = 0
    nacks_received: int = 0
    nacks_ignored_budget: int = 0
    nacks_ignored_unknown: int = 0


class _NackListener(asyncio.DatagramProtocol):
    def __init__(self) -> None:
        self.queue: asyncio.Queue[bytes] = asyncio.Queue()
        self.transport: asyncio.DatagramTransport | None = None

    def connection_made(self, transport: asyncio.DatagramTransport) -> None:
        self.transport = transport

    def datagram_received(self, data: bytes, addr: tuple) -> None:  # noqa: ARG002
        self.queue.put_nowait(data)


@dataclass
class Sender:
    mode: str
    media_sock: object
    proxy_media_addr: tuple[str, int]
    base_seq: int
    interval_s: float
    t0: float
    payloads: list[bytes]
    emit: object
    stats: SenderStats = field(default_factory=SenderStats)
    _extras_used: list[int] = field(default_factory=lambda: [0, 0])
    _retx_seqs: set[int] = field(default_factory=set)
    _tasks: list[asyncio.Task] = field(default_factory=list)
    _stop: asyncio.Event = field(default_factory=asyncio.Event)
    listener: _NackListener | None = None
    listener_transport: object = None
    fb_sock: object | None = None

    def _send_original(self, index: int) -> None:
        seq = seq_add(self.base_seq, index)
        payload = self.payloads[index]
        pkt = build_media(seq, index * CLOCK_STEP, SSRC, payload)
        with contextlib.suppress(OSError):
            self.media_sock.sendto(pkt, self.proxy_media_addr)
        self.stats.original_packets_sent += 1
        group = index // GROUP_SIZE
        # The event records the actual send moment, not the planned one.
        now = asyncio.get_running_loop().time()
        self.emit(
            {
                "type": "packet_sent",
                "kind": "original",
                "seq": seq,
                "group": group,
                "offset_in_group": index % GROUP_SIZE,
                "payload": payload.decode(),
                "t_offset_ms": round((now - self.t0) * 1000.0, 3),
            }
        )

    def _send_fec(self, group: int) -> None:
        if self._extras_used[group] >= 1:
            return
        chunk = self.payloads[
            group * GROUP_SIZE : (group + 1) * GROUP_SIZE
        ]
        xored = xor_payloads(chunk)
        fec_seq = seq_add(self.base_seq, group * GROUP_SIZE)
        pkt = build_fec(fec_seq, group * GROUP_SIZE * CLOCK_STEP, SSRC, xored)
        with contextlib.suppress(OSError):
            self.media_sock.sendto(pkt, self.proxy_media_addr)
        self._extras_used[group] += 1
        self.stats.repair_packets_sent += 1
        now = asyncio.get_running_loop().time()
        self.emit(
            {
                "type": "packet_sent",
                "kind": "fec",
                "seq": fec_seq,
                "group": group,
                "payload": xored.hex(),
                "t_offset_ms": round((now - self.t0) * 1000.0, 3),
            }
        )

    def _handle_nack(self, data: bytes, now: float) -> None:
        try:
            nack_ssrc, missing_seq, group = parse_nack(data)
        except ValueError:
            return
        self.stats.nacks_received += 1
        if nack_ssrc != SSRC or group not in (0, 1):
            self.stats.nacks_ignored_unknown += 1
            return
        base = seq_add(self.base_seq, group * GROUP_SIZE)
        offset = (missing_seq - base) & 0xFFFF
        if offset >= GROUP_SIZE:
            self.stats.nacks_ignored_unknown += 1
            return
        index = group * GROUP_SIZE + offset
        if missing_seq in self._retx_seqs:
            # Duplicate request for the same packet: do not spend the budget
            # twice, but still record it.
            self.stats.nacks_ignored_budget += 1
            self.emit(
                {
                    "type": "nack_ignored",
                    "seq": missing_seq,
                    "group": group,
                    "reason": "already_retransmitted",
                    "t_offset_ms": round((now - self.t0) * 1000.0, 3),
                }
            )
            return
        if self._extras_used[group] >= 1:
            self.stats.nacks_ignored_budget += 1
            self.emit(
                {
                    "type": "nack_ignored",
                    "seq": missing_seq,
                    "group": group,
                    "reason": "group_extra_budget_exhausted",
                    "t_offset_ms": round((now - self.t0) * 1000.0, 3),
                }
            )
            return
        payload = self.payloads[index]
        pkt = build_retx(missing_seq, index * CLOCK_STEP, SSRC, payload)
        with contextlib.suppress(OSError):
            self.media_sock.sendto(pkt, self.proxy_media_addr)
        self._retx_seqs.add(missing_seq)
        self._extras_used[group] += 1
        self.stats.repair_packets_sent += 1
        self.emit(
            {
                "type": "packet_sent",
                "kind": "retransmission",
                "seq": missing_seq,
                "group": group,
                "payload": payload.decode(),
                "pt": PT_RETX,
                "t_offset_ms": round((now - self.t0) * 1000.0, 3),
            }
        )

    async def _nack_worker(self) -> None:
        assert self.listener is not None
        while not self._stop.is_set():
            try:
                data = await asyncio.wait_for(self.listener.queue.get(), 0.05)
            except asyncio.TimeoutError:
                continue
            self._handle_nack(data, asyncio.get_running_loop().time())

    async def run(self) -> None:
        loop = asyncio.get_running_loop()
        n = len(self.payloads)
        # Schedule every original at its planned time.
        for i in range(n):
            scheduled_at = self.t0 + i * self.interval_s
            loop.call_at(scheduled_at, self._send_original, i)
            if self.mode == "red" and i % GROUP_SIZE == GROUP_SIZE - 1:
                fec_at = scheduled_at + self.interval_s
                loop.call_at(fec_at, self._send_fec, i // GROUP_SIZE)

        if self.mode != "nack":
            # Redundancy mode never listens for feedback: wait out the
            # scheduled send window (last FEC, one interval after last
            # original) and return naturally.
            last_send = self.t0 + n * self.interval_s
            try:
                await asyncio.wait_for(
                    self._stop.wait(),
                    timeout=max(last_send - loop.time(), 0.05),
                )
            except asyncio.TimeoutError:
                return
            return

        worker = asyncio.create_task(self._nack_worker())
        self._tasks.append(worker)
        try:
            await self._stop.wait()
        finally:
            worker.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await worker
            self._tasks.clear()

    def request_stop(self) -> None:
        self._stop.set()

    async def aclose(self) -> None:
        self.request_stop()
        for t in self._tasks:
            t.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await t
        self._tasks.clear()
        if self.listener_transport is not None:
            self.listener_transport.close()
        for s in (self.media_sock, self.fb_sock):
            if s is not None:
                with contextlib.suppress(OSError):
                    s.close()


async def start_sender(
    *,
    mode: str,
    host: str,
    feedback_port: int,
    proxy_media_addr: tuple[str, int],
    base_seq: int,
    interval_s: float,
    t0: float,
    payloads: list[bytes],
    emit,
) -> Sender:
    media_sock = udp_socket(host)
    # Must be bound up front: the proxy relays NACKs to this concrete port.
    fb_sock = udp_socket(host, feedback_port)
    loop = asyncio.get_running_loop()
    listener = _NackListener()
    fb_transport, _ = await loop.create_datagram_endpoint(
        lambda: listener, sock=fb_sock
    )
    return Sender(
        mode=mode,
        media_sock=media_sock,
        proxy_media_addr=proxy_media_addr,
        base_seq=base_seq,
        interval_s=interval_s,
        t0=t0,
        payloads=payloads,
        emit=emit,
        listener=listener,
        listener_transport=fb_transport,
        fb_sock=fb_sock,
    )
