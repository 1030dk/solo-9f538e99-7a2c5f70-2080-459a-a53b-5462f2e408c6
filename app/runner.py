"""End-to-end test orchestration.

Wires sender -> fault-injecting proxy -> receiver over real UDP sockets,
runs the timed scenario, and streams structured events to the caller. Only
the proxy ever sees the fault configuration.

Decoupling (backpressure safety)
--------------------------------
The UDP round runs in its own asyncio task, created when the session
starts — *before* and independently of SSE consumption:

* while the SSE stream is stalled, originals keep their planned cadence,
  feedback and group delivery proceed, and ``packet_sent`` events carry
  the actual send time;
* when the run ends, its UDP sockets are released immediately, even if
  the client still cannot receive;
* events that cannot be delivered yet are JSON-encoded into an
  :class:`~app.spool.EventSpool` (<= 1 KiB in memory, overflow on a local
  temp file) and replayed in order, exactly once, when the stream
  resumes; the round's actual statistics come last;
* if the client disconnects, this round's tasks are cancelled and its
  spool/temp file discarded; other rounds are unaffected.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import weakref
from collections.abc import AsyncIterator

from .config import GROUP_SIZE, NUM_GROUPS, TestRequest
from .ports import free_port
from .proxy import FaultRule, start_proxy
from .receiver import start_receiver
from .rtp import seq_add
from .sender import SSRC, start_sender
from .spool import EventSpool

HOST = "127.0.0.1"

log = logging.getLogger("rtp.runner")

# Live sessions (weak refs): observability for tests and diagnostics.
ACTIVE_SESSIONS: weakref.WeakSet[RunSession] = weakref.WeakSet()

# Pending per-packet records may use at most this many bytes of memory
# per round; the rest spills to the spool's temporary file.
SPOOL_MEM_LIMIT = 1024  # 1 KiB


def _encode(payload: dict) -> bytes:
    return json.dumps(payload, ensure_ascii=False).encode("utf-8")


def _frame(record: bytes) -> bytes:
    return b"data: " + record + b"\n\n"


class RunSession:
    """One ``/run`` round: UDP endpoints + run task + event spool."""

    def __init__(self, req: TestRequest) -> None:
        self.req = req
        self.spool = EventSpool(mem_limit=SPOOL_MEM_LIMIT)
        self._control: asyncio.Queue[dict] = asyncio.Queue()
        self._run_task: asyncio.Task | None = None
        self.sender = None
        self.receiver = None
        self.proxy = None
        self.t0 = 0.0
        self.end_at = 0.0

    # ------------------------------------------------------------- setup
    async def start(self) -> None:
        """Bind sockets, queue ``run_started`` and launch the run task."""
        loop = asyncio.get_running_loop()
        req = self.req
        self.t0 = loop.time() + 0.15  # breathing room for endpoint setup

        # Port layout (all ephemeral, all real UDP):
        #   sender.media -> proxy.media_in  -> proxy.media_out -> receiver.media
        #   receiver.fb  -> proxy.fb_in     -> proxy.fb_out    -> sender.fb
        receiver_media_port = free_port(HOST)
        proxy_media_port = free_port(HOST)
        proxy_fb_port = free_port(HOST)
        sender_fb_port = free_port(HOST)

        payloads = [
            f"G{g}-P{i}".encode()
            for g in range(NUM_GROUPS)
            for i in range(GROUP_SIZE)
        ]
        faults = {
            seq_add(req.start_seq, idx): FaultRule(
                drop=f.drop, delay_ms=f.delay_ms
            )
            for idx, f in enumerate(req.faults)
        }

        try:
            # Receiver first (the proxy needs its address), then proxy,
            # then sender.
            self.receiver = await start_receiver(
                mode=req.repair_mode,
                host=HOST,
                media_port=receiver_media_port,
                base_seq=req.start_seq,
                num_groups=NUM_GROUPS,
                t0=self.t0,
                interval_s=req.original_interval_ms / 1000.0,
                deadline_s=req.group_deadline_ms / 1000.0,
                last_detect_s=req.last_packet_detect_ms / 1000.0,
                ssrc=SSRC,
                proxy_feedback_addr=(HOST, proxy_fb_port),
                emit=self._emit,
            )
            self.proxy = await start_proxy(
                host=HOST,
                media_listen_port=proxy_media_port,
                feedback_listen_port=proxy_fb_port,
                receiver_media_addr=(HOST, receiver_media_port),
                sender_feedback_addr=(HOST, sender_fb_port),
                faults=faults,
                repair_delay_ms=req.repair_one_way_ms,
                feedback_delay_ms=req.feedback_one_way_ms,
            )
            self.sender = await start_sender(
                mode=req.repair_mode,
                host=HOST,
                feedback_port=sender_fb_port,
                proxy_media_addr=(HOST, proxy_media_port),
                base_seq=req.start_seq,
                interval_s=req.original_interval_ms / 1000.0,
                t0=self.t0,
                payloads=payloads,
                emit=self._emit,
            )
        except Exception:
            await self._close_endpoints()
            self.spool.close()
            raise

        max_fault_delay_ms = max((f.delay_ms for f in req.faults), default=0)
        last_group_start_ms = (
            (NUM_GROUPS - 1) * GROUP_SIZE * req.original_interval_ms
        )
        self.end_at = (
            self.t0
            + (
                last_group_start_ms
                + req.group_deadline_ms
                + max_fault_delay_ms
                + 120
            )
            / 1000.0
        )

        config_event = {
            "type": "run_started",
            "start_seq": req.start_seq,
            "repair_mode": req.repair_mode,
            "num_groups": NUM_GROUPS,
            "group_size": GROUP_SIZE,
            "original_interval_ms": req.original_interval_ms,
            "feedback_one_way_ms": req.feedback_one_way_ms,
            "repair_one_way_ms": req.repair_one_way_ms,
            "group_deadline_ms": req.group_deadline_ms,
            "faults": [f.model_dump() for f in req.faults],
            "ports": {
                "proxy_media": proxy_media_port,
                "proxy_feedback": proxy_fb_port,
                "receiver_media": receiver_media_port,
                "sender_feedback": sender_fb_port,
            },
        }
        self.spool.append(_encode(config_event))

        ACTIVE_SESSIONS.add(self)
        # The round now runs on its own schedule, regardless of whether
        # the SSE consumer ever reads a single byte.
        self._run_task = asyncio.create_task(self._run())
        self._run_task.add_done_callback(self._on_run_done)

    # ------------------------------------------------------- event intake
    def _emit(self, event: dict) -> None:
        # Encoded immediately and retained in the bounded spool; the SSE
        # writer replays from there whenever the client can receive.
        self.spool.append(_encode(event))
        if event.get("type") == "group_delivered":
            self._control.put_nowait(event)

    # ------------------------------------------------------------ run task
    async def _run(self) -> None:
        assert self.sender is not None and self.receiver is not None
        sender_task = asyncio.create_task(self.sender.run())
        receiver_task = asyncio.create_task(self.receiver.run())
        delivered_groups: set[int] = set()
        try:
            while True:
                remaining = self.end_at - asyncio.get_running_loop().time()
                if remaining <= 0:
                    break
                try:
                    event = await asyncio.wait_for(
                        self._control.get(), timeout=remaining
                    )
                except asyncio.TimeoutError:
                    break
                delivered_groups.add(event["group"])
                if len(delivered_groups) == NUM_GROUPS:
                    # Everything that will be delivered has been delivered;
                    # the late-packet tail is still observed until end_at.
                    self.sender.request_stop()
        finally:
            # The round is over (or cancelled): release this round's UDP
            # sockets and tasks right away, even if the SSE client is
            # still unable to receive.
            try:
                self.sender.request_stop()
                self.receiver.request_stop()
                for t in (sender_task, receiver_task):
                    t.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await t
                await self._close_endpoints()
            finally:
                # Actual end-of-round statistics always come last.
                self.spool.append(_encode(self._summary()))
                self.spool.append(_encode({"type": "stream_end"}))
                self.spool.finish()

    async def _close_endpoints(self) -> None:
        if self.sender is not None:
            with contextlib.suppress(OSError):
                await self.sender.aclose()
        if self.receiver is not None:
            with contextlib.suppress(OSError):
                await self.receiver.aclose()
        if self.proxy is not None:
            with contextlib.suppress(OSError):
                await self.proxy.aclose()

    def _summary(self) -> dict:
        assert self.sender is not None and self.receiver is not None
        assert self.proxy is not None
        return {
            "type": "run_finished",
            "sender": {
                "original_packets_sent": self.sender.stats.original_packets_sent,
                "repair_packets_sent": self.sender.stats.repair_packets_sent,
                "nacks_received": self.sender.stats.nacks_received,
                "nacks_ignored_budget": self.sender.stats.nacks_ignored_budget,
                "nacks_ignored_unknown": self.sender.stats.nacks_ignored_unknown,
            },
            "receiver": self.receiver.stats.__dict__,
            "proxy": self.proxy.stats.__dict__,
            "feedback_packets_sent": self.receiver.stats.nacks_sent,
            "repair_packets_sent_actual": self.sender.stats.repair_packets_sent,
        }

    def _on_run_done(self, task: asyncio.Task) -> None:
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            log.error("run task failed", exc_info=exc)
            # Never leave the SSE stream hanging after an internal error.
            self.spool.finish()

    # ---------------------------------------------------------- SSE stream
    async def stream(self) -> AsyncIterator[bytes]:
        """Yield SSE frames in order; terminate on drain or disconnect."""
        try:
            while True:
                record = await self.spool.read()
                if record is None:
                    return
                yield _frame(record)
        finally:
            # Normal end, client disconnect, or server shutdown: make sure
            # this round's tasks and temporary resources are cleaned up.
            # (Sync-only here: the stream may be torn down under a
            # cancelled anyio scope where awaits would not complete. The
            # run task finishes its own socket teardown asynchronously.)
            self._teardown()

    def _teardown(self) -> None:
        task = self._run_task
        if task is not None and not task.done():
            task.cancel()
        self.spool.close()
        ACTIVE_SESSIONS.discard(self)

    async def ateardown(self) -> None:
        """Async wrapper used as the StreamingResponse background task.

        Runs deterministically when the response cycle ends — normal
        completion or client disconnect — even if the stream generator
        itself is suspended at a yield and would only be reaped by GC.
        Idempotent; safe alongside the generator's own finally block.
        """
        self._teardown()
