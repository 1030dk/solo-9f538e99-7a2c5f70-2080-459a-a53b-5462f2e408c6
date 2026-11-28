"""End-to-end test orchestration.

Wires sender -> fault-injecting proxy -> receiver over real UDP sockets,
runs the timed scenario, and streams structured events to the caller. Only
the proxy ever sees the fault configuration.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator

from .config import GROUP_SIZE, NUM_GROUPS, TestRequest
from .ports import free_port
from .proxy import FaultRule, start_proxy
from .receiver import start_receiver
from .rtp import seq_add
from .sender import SSRC, start_sender

HOST = "127.0.0.1"


def _sse(payload: dict) -> str:
    return f"data: {json.dumps(payload, ensure_ascii=False)}\n\n"


async def run_stream(req: TestRequest) -> AsyncIterator[str]:
    loop = asyncio.get_running_loop()
    t0 = loop.time() + 0.15  # give sockets and endpoint setup breathing room

    # Port layout (all ephemeral, all real UDP):
    #   sender.media -> proxy.media_in  -> proxy.media_out -> receiver.media
    #   receiver.fb  -> proxy.fb_in     -> proxy.fb_out    -> sender.fb
    receiver_media_port = free_port(HOST)
    proxy_media_port = free_port(HOST)
    proxy_fb_port = free_port(HOST)
    sender_fb_port = free_port(HOST)

    events: asyncio.Queue[dict] = asyncio.Queue()

    def emit(event: dict) -> None:
        events.put_nowait(event)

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

    # Receiver first (the proxy needs its address), then proxy, then sender.
    receiver = await start_receiver(
        mode=req.repair_mode,
        host=HOST,
        media_port=receiver_media_port,
        base_seq=req.start_seq,
        num_groups=NUM_GROUPS,
        t0=t0,
        interval_s=req.original_interval_ms / 1000.0,
        deadline_s=req.group_deadline_ms / 1000.0,
        last_detect_s=req.last_packet_detect_ms / 1000.0,
        ssrc=SSRC,
        proxy_feedback_addr=(HOST, proxy_fb_port),
        emit=emit,
    )

    proxy = await start_proxy(
        host=HOST,
        media_listen_port=proxy_media_port,
        feedback_listen_port=proxy_fb_port,
        receiver_media_addr=(HOST, receiver_media_port),
        sender_feedback_addr=(HOST, sender_fb_port),
        faults=faults,
        repair_delay_ms=req.repair_one_way_ms,
        feedback_delay_ms=req.feedback_one_way_ms,
    )

    sender = await start_sender(
        mode=req.repair_mode,
        host=HOST,
        feedback_port=sender_fb_port,
        proxy_media_addr=(HOST, proxy_media_port),
        base_seq=req.start_seq,
        interval_s=req.original_interval_ms / 1000.0,
        t0=t0,
        payloads=payloads,
        emit=emit,
    )

    max_fault_delay_ms = max((f.delay_ms for f in req.faults), default=0)
    last_group_start_ms = (
        (NUM_GROUPS - 1) * GROUP_SIZE * req.original_interval_ms
    )
    end_at = (
        t0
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
    yield _sse(config_event)

    sender_task = asyncio.create_task(sender.run())
    receiver_task = asyncio.create_task(receiver.run())

    delivered_groups: set[int] = set()
    try:
        while True:
            remaining = end_at - loop.time()
            if remaining <= 0:
                break
            try:
                event = await asyncio.wait_for(
                    events.get(), timeout=remaining
                )
            except asyncio.TimeoutError:
                break
            if event.get("type") == "group_delivered":
                delivered_groups.add(event["group"])
                if len(delivered_groups) == NUM_GROUPS:
                    # Everything that will be delivered has been delivered;
                    # the late-packet tail is still observed below.
                    sender.request_stop()
            yield _sse(event)
    finally:
        # Drain anything already queued (e.g. the late packet that lands
        # right around the run end), then tear everything down.
        while not events.empty():
            yield _sse(events.get_nowait())

        sender.request_stop()
        receiver.request_stop()
        for t in (sender_task, receiver_task):
            t.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await t
        with contextlib.suppress(OSError):
            await sender.aclose()
        with contextlib.suppress(OSError):
            await receiver.aclose()
        await proxy.aclose()

    summary = {
        "type": "run_finished",
        "sender": {
            "original_packets_sent": sender.stats.original_packets_sent,
            "repair_packets_sent": sender.stats.repair_packets_sent,
            "nacks_received": sender.stats.nacks_received,
            "nacks_ignored_budget": sender.stats.nacks_ignored_budget,
            "nacks_ignored_unknown": sender.stats.nacks_ignored_unknown,
        },
        "receiver": receiver.stats.__dict__,
        "proxy": proxy.stats.__dict__,
        "feedback_packets_sent": receiver.stats.nacks_sent,
        "repair_packets_sent_actual": sender.stats.repair_packets_sent,
    }
    yield _sse(summary)
    yield _sse({"type": "stream_end"})
