"""Request/response models for the test API."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field, field_validator

from .rtp import GROUP_SIZE

NUM_GROUPS = 2
PACKETS_PER_RUN = NUM_GROUPS * GROUP_SIZE  # two groups, four originals each


class PacketFault(BaseModel):
    """Per-original-packet fault, applied *only* by the forwarding proxy."""

    drop: bool = Field(False, description="Drop the original packet entirely.")
    delay_ms: int = Field(
        0,
        ge=0,
        le=10_000,
        description="Extra one-way delay for this original packet, in ms.",
    )


class TestRequest(BaseModel):
    start_seq: int = Field(
        65533,
        ge=0,
        le=65535,
        description="RTP sequence number of the first original packet "
        "(pick 65533 to exercise the 16-bit wrap-around).",
    )
    faults: list[PacketFault] = Field(
        ...,
        min_length=PACKETS_PER_RUN,
        max_length=PACKETS_PER_RUN,
        description=f"Exactly {PACKETS_PER_RUN} entries, one per original "
        "packet, ordered by sequence number (group 0 then group 1).",
    )
    repair_mode: Literal["nack", "red"] = Field(
        "nack",
        description="nack = receiver-driven retransmission (feedback + "
        "repair); red = proactive XOR redundancy (one FEC packet per group).",
    )
    original_interval_ms: int = Field(20, ge=1, le=1000)
    feedback_one_way_ms: int = Field(20, ge=0, le=1000)
    repair_one_way_ms: int = Field(20, ge=0, le=1000)
    group_deadline_ms: int = Field(150, ge=1, le=10_000)
    last_packet_detect_ms: int = Field(
        30,
        ge=1,
        le=1000,
        description="NACK mode only: how long after the group deadline timer "
        "starts the receiver waits for a missing last packet before asking "
        "for retransmission.",
    )

    @field_validator("faults")
    @classmethod
    def _one_drop_per_group(cls, faults: list[PacketFault]) -> list[PacketFault]:
        for g in range(NUM_GROUPS):
            chunk = faults[g * GROUP_SIZE : (g + 1) * GROUP_SIZE]
            if sum(1 for f in chunk if f.drop) > 1:
                raise ValueError(
                    f"group {g}: at most one original packet may be dropped"
                )
        return faults
