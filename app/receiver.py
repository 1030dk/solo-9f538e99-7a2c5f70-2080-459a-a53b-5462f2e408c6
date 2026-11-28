"""RTP receiver with ordered, deadline-driven group delivery.

Behaviour per group of four original packets:

* originals are buffered as they arrive; a retransmission fills the same
  slot, an FEC packet allows XOR reconstruction of one missing slot;
* a gap seen on reception triggers an immediate NACK; a missing last packet
  is detected by a timer (``last_packet_detect_ms``);
* one NACK per missing sequence is sent;
* the group is delivered in order as soon as all four slots are filled, or at
  its deadline (``group_deadline_ms`` measured from the group's planned first
  send) with the still-missing numbers flagged;
* delivered groups are frozen: late packets afterwards are logged but never
  rewrite a completed delivery;
* all sequence arithmetic handles the 16-bit wrap-around.
"""

from __future__ import annotations

import asyncio
import contextlib
from dataclasses import dataclass, field

from .ports import udp_socket
from .rtp import (
    GROUP_SIZE,
    NACK_LEN,
    PT_FEC,
    PT_RETX,
    RtpPacket,
    build_nack,
    group_base_seq,
    group_index_of,
    parse_rtp,
    seq_add,
    seq_diff,
    xor_payloads,
)


@dataclass
class GroupState:
    index: int
    base_seq: int
    deadline: float
    slots: list[bytes | None] = field(
        default_factory=lambda: [None] * GROUP_SIZE
    )
    sources: list[str | None] = field(
        default_factory=lambda: [None] * GROUP_SIZE
    )
    nacked: set[int] = field(default_factory=set)
    fec: bytes | None = None
    delivered: bool = False
    missing_at_delivery: list[int] = field(default_factory=list)
    delivered_at: float | None = None


@dataclass
class ReceiverStats:
    originals_received: int = 0
    retransmissions_received: int = 0
    fec_received: int = 0
    fec_recovered: int = 0
    nacks_sent: int = 0
    groups_delivered_complete: int = 0
    groups_delivered_incomplete: int = 0
    late_packets_ignored: int = 0


class _MediaListener(asyncio.DatagramProtocol):
    def __init__(self) -> None:
        self.queue: asyncio.Queue[bytes] = asyncio.Queue()
        self.transport: asyncio.DatagramTransport | None = None

    def connection_made(self, transport: asyncio.DatagramTransport) -> None:
        self.transport = transport

    def datagram_received(self, data: bytes, addr: tuple) -> None:  # noqa: ARG002
        self.queue.put_nowait(data)


@dataclass
class Receiver:
    mode: str
    media_sock: object
    fb_sock: object
    proxy_feedback_addr: tuple[str, int]
    base_seq: int
    num_groups: int
    t0: float
    interval_s: float
    deadline_s: float
    last_detect_s: float
    ssrc: int
    emit: object
    stats: ReceiverStats = field(default_factory=ReceiverStats)
    groups: dict[int, GroupState] = field(default_factory=dict)
    listener: _MediaListener | None = None
    transport: object = None
    _stop: asyncio.Event = field(default_factory=asyncio.Event)
    _deadline_handles: dict[int, asyncio.TimerHandle] = field(default_factory=dict)
    _last_detect_handles: dict[int, asyncio.TimerHandle] = field(default_factory=dict)
    _tasks: list[asyncio.Task] = field(default_factory=list)

    def __post_init__(self) -> None:
        for g in range(self.num_groups):
            base = group_base_seq(self.base_seq, g)
            deadline = self.t0 + g * GROUP_SIZE * self.interval_s + self.deadline_s
            self.groups[g] = GroupState(index=g, base_seq=base, deadline=deadline)

    # ------------------------------------------------------------------ utils
    def _now(self) -> float:
        return asyncio.get_running_loop().time()

    def _send_nack(self, group: int, seq: int) -> None:
        if seq in self.groups[group].nacked:
            return
        pkt = build_nack(self.ssrc, seq, group)
        with contextlib.suppress(OSError):
            self.fb_sock.sendto(pkt, self.proxy_feedback_addr)
        self.groups[group].nacked.add(seq)
        self.stats.nacks_sent += 1
        self.emit(
            {
                "type": "nack_sent",
                "group": group,
                "seq": seq,
                "t_offset_ms": round((self._now() - self.t0) * 1000.0, 3),
            }
        )

    def _try_fec_recover(self, group: int) -> None:
        st = self.groups[group]
        if st.fec is None or st.delivered:
            return
        missing = [i for i, p in enumerate(st.slots) if p is None]
        if len(missing) != 1:
            return
        known = [p for p in st.slots if p is not None]
        recovered = xor_payloads(known + [st.fec])
        slot = missing[0]
        st.slots[slot] = recovered
        st.sources[slot] = "fec"
        self.stats.fec_recovered += 1
        seq = seq_add(st.base_seq, slot)
        self.emit(
            {
                "type": "fec_recovered",
                "group": group,
                "seq": seq,
                "payload": recovered.decode(errors="replace"),
                "t_offset_ms": round((self._now() - self.t0) * 1000.0, 3),
            }
        )
        self._maybe_deliver(group)

    def _maybe_deliver(self, group: int) -> None:
        st = self.groups[group]
        if st.delivered or any(p is None for p in st.slots):
            return
        self._deliver(group)

    def _deliver(self, group: int) -> None:
        st = self.groups[group]
        if st.delivered:
            return
        st.delivered = True
        now = self._now()
        st.delivered_at = now
        handle = self._deadline_handles.pop(group, None)
        if handle is not None:
            handle.cancel()
        handle = self._last_detect_handles.pop(group, None)
        if handle is not None:
            handle.cancel()

        missing = [i for i, p in enumerate(st.slots) if p is None]
        st.missing_at_delivery = missing
        complete = not missing
        if complete:
            self.stats.groups_delivered_complete += 1
        else:
            self.stats.groups_delivered_incomplete += 1
        items = []
        for i, p in enumerate(st.slots):
            items.append(
                {
                    "seq": seq_add(st.base_seq, i),
                    "payload": p.decode(errors="replace") if p else None,
                    "source": st.sources[i] if p else None,
                    "missing": p is None,
                }
            )
        self.emit(
            {
                "type": "group_delivered",
                "group": group,
                "complete": complete,
                "missing_seqs": [
                    seq_add(st.base_seq, i) for i in missing
                ],
                "deadline_offset_ms": round(
                    (st.deadline - self.t0) * 1000.0, 3
                ),
                "delivered_offset_ms": round((now - self.t0) * 1000.0, 3),
                "within_deadline": now <= st.deadline + 1e-6,
                "items": items,
            }
        )

    # --------------------------------------------------------------- deadlines
    def _on_last_detect(self, group: int) -> None:
        self._last_detect_handles.pop(group, None)
        st = self.groups[group]
        if st.delivered or self.mode != "nack":
            return
        last_seq = seq_add(st.base_seq, GROUP_SIZE - 1)
        if st.slots[GROUP_SIZE - 1] is None:
            self._send_nack(group, last_seq)

    def _on_deadline(self, group: int) -> None:
        self._deadline_handles.pop(group, None)
        st = self.groups[group]
        if not st.delivered:
            # Final attempt: mark whatever is still missing and move on.
            self._deliver(group)

    # ------------------------------------------------------------ packet path
    def _handle_rtp(self, pkt: RtpPacket) -> None:
        now = self._now()
        if pkt.payload_type == PT_FEC:
            group = group_index_of(pkt.seq, self.base_seq)
            if group not in self.groups:
                return
            st = self.groups[group]
            if st.delivered:
                self.stats.late_packets_ignored += 1
                self._emit_late(pkt, now)
                return
            # Strip the 0x02 tag; keep the pure XOR body.
            st.fec = pkt.payload[1:] if pkt.payload else b""
            self.stats.fec_received += 1
            self.emit(
                {
                    "type": "fec_received",
                    "group": group,
                    "t_offset_ms": round((now - self.t0) * 1000.0, 3),
                }
            )
            self._try_fec_recover(group)
            return

        group = group_index_of(pkt.seq, self.base_seq)
        if group not in self.groups:
            return
        st = self.groups[group]
        offset = seq_diff(pkt.seq, st.base_seq)
        if not 0 <= offset < GROUP_SIZE:
            return

        if st.delivered:
            self.stats.late_packets_ignored += 1
            self._emit_late(pkt, now)
            return

        if pkt.payload_type == PT_RETX:
            self.stats.retransmissions_received += 1
            source = "retransmission"
            body = pkt.payload[1:] if pkt.payload and pkt.payload[0] == 1 else pkt.payload
            kind = "retx_received"
        else:
            self.stats.originals_received += 1
            source = "original"
            body = pkt.payload
            kind = "original_received"

        if st.slots[offset] is None:
            st.slots[offset] = body
            st.sources[offset] = source
        self.emit(
            {
                "type": kind,
                "group": group,
                "seq": pkt.seq,
                "payload": body.decode(errors="replace"),
                "t_offset_ms": round((now - self.t0) * 1000.0, 3),
            }
        )

        if self.mode == "nack":
            # Gap detection: every still-empty lower slot must have been lost.
            # The missing-last-packet case is covered by the detect timer that
            # was armed in run() (a gap cannot reveal a missing tail).
            for lower in range(offset):
                if st.slots[lower] is None:
                    self._send_nack(group, seq_add(st.base_seq, lower))

        self._try_fec_recover(group)
        self._maybe_deliver(group)

    def _emit_late(self, pkt: RtpPacket, now: float) -> None:
        group = group_index_of(pkt.seq, self.base_seq)
        self.emit(
            {
                "type": "late_packet_ignored",
                "group": group,
                "seq": pkt.seq,
                "payload_type": pkt.payload_type,
                "t_offset_ms": round((now - self.t0) * 1000.0, 3),
            }
        )

    async def run(self) -> None:
        loop = asyncio.get_running_loop()
        # Deadline timers for every group, plus last-packet detect timers in
        # nack mode.
        for g, st in self.groups.items():
            self._deadline_handles[g] = loop.call_at(
                st.deadline, self._on_deadline, g
            )
            if self.mode == "nack":
                detect_at = (
                    self.t0
                    + g * GROUP_SIZE * self.interval_s
                    + (GROUP_SIZE - 1) * self.interval_s
                    + self.last_detect_s
                )
                self._last_detect_handles[g] = loop.call_at(
                    detect_at, self._on_last_detect, g
                )

        worker = asyncio.create_task(self._worker())
        self._tasks.append(worker)
        try:
            await self._stop.wait()
        finally:
            # Guarantee the worker is torn down even if run() itself is
            # cancelled while awaiting the stop event.
            worker.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await worker
            self._tasks.clear()

    async def _worker(self) -> None:
        assert self.listener is not None
        while True:
            data = await self.listener.queue.get()
            if len(data) >= NACK_LEN:
                try:
                    pkt = parse_rtp(data)
                except ValueError:
                    continue
                self._handle_rtp(pkt)

    def request_stop(self) -> None:
        self._stop.set()

    async def aclose(self) -> None:
        self.request_stop()
        # Cancel any still-running background task regardless of run() state.
        for t in self._tasks:
            t.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await t
        self._tasks.clear()
        for h in list(self._deadline_handles.values()):
            h.cancel()
        for h in list(self._last_detect_handles.values()):
            h.cancel()
        if self.transport is not None:
            self.transport.close()
        for s in (self.media_sock, self.fb_sock):
            with contextlib.suppress(OSError):
                s.close()


async def start_receiver(
    *,
    mode: str,
    host: str,
    media_port: int,
    base_seq: int,
    num_groups: int,
    t0: float,
    interval_s: float,
    deadline_s: float,
    last_detect_s: float,
    ssrc: int,
    proxy_feedback_addr: tuple[str, int],
    emit,
) -> Receiver:
    media_sock = udp_socket(host, media_port)
    fb_sock = udp_socket(host)
    loop = asyncio.get_running_loop()
    listener = _MediaListener()
    transport, _ = await loop.create_datagram_endpoint(
        lambda: listener, sock=media_sock
    )
    return Receiver(
        mode=mode,
        media_sock=media_sock,
        fb_sock=fb_sock,
        proxy_feedback_addr=proxy_feedback_addr,
        base_seq=base_seq,
        num_groups=num_groups,
        t0=t0,
        interval_s=interval_s,
        deadline_s=deadline_s,
        last_detect_s=last_detect_s,
        ssrc=ssrc,
        emit=emit,
        listener=listener,
        transport=transport,
    )
