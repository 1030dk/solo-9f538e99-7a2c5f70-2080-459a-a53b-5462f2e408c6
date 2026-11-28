"""Minimal RTP packet codecs plus the custom feedback and repair formats.

Wire formats
------------
* Original media packet: plain RTP (RFC 3550), PT=96, 12-byte header,
  ASCII payload such as ``G0-P0``.
* Retransmitted media packet (RFC 4588 style): RTP header with PT=97 and the
  *same* sequence number as the original, payload is byte 0x01 followed by the
  original payload. The proxy treats these as repair packets (fixed delay,
  no fault table).
* XOR redundancy packet: RTP header with PT=98, payload is byte 0x02 followed
  by the XOR of the four original payloads (zero padded).
* Feedback packet (custom, on a separate UDP socket): magic b"NACK" +
  4-byte sender ssrc + 2-byte big-endian missing sequence number +
  2-byte group index.
"""

from __future__ import annotations

import struct
from dataclasses import dataclass

PT_MEDIA = 96
PT_RETX = 97
PT_FEC = 98

RTP_VERSION = 2
RTP_HEADER_LEN = 12
NACK_MAGIC = b"NACK"
NACK_LEN = 12
SEQ_MOD = 1 << 16
SEQ_MASK = SEQ_MOD - 1
GROUP_SIZE = 4


@dataclass(frozen=True)
class RtpPacket:
    version: int
    payload_type: int
    seq: int
    timestamp: int
    ssrc: int
    payload: bytes

    def encode(self) -> bytes:
        header = struct.pack(
            "!BBHII",
            (self.version << 6),  # V=2, no padding/extension/CC/Marker
            self.payload_type & 0x7F,
            self.seq & SEQ_MASK,
            self.timestamp & 0xFFFFFFFF,
            self.ssrc & 0xFFFFFFFF,
        )
        return header + self.payload


def parse_rtp(data: bytes) -> RtpPacket:
    if len(data) < RTP_HEADER_LEN:
        raise ValueError("datagram shorter than RTP header")
    b0, b1, seq, ts, ssrc = struct.unpack("!BBHII", data[:RTP_HEADER_LEN])
    version = b0 >> 6
    if version != RTP_VERSION:
        raise ValueError("not an RTPv2 packet")
    return RtpPacket(
        version=version,
        payload_type=b1 & 0x7F,
        seq=seq,
        timestamp=ts,
        ssrc=ssrc,
        payload=data[RTP_HEADER_LEN:],
    )


def build_media(seq: int, ts: int, ssrc: int, payload: bytes) -> bytes:
    return RtpPacket(RTP_VERSION, PT_MEDIA, seq, ts, ssrc, payload).encode()


def build_retx(seq: int, ts: int, ssrc: int, original_payload: bytes) -> bytes:
    # 0x01 tag so the receiver can tell repair frames apart from originals.
    return RtpPacket(
        RTP_VERSION, PT_RETX, seq, ts, ssrc, b"\x01" + original_payload
    ).encode()


def build_fec(seq: int, ts: int, ssrc: int, xor_payload: bytes) -> bytes:
    return RtpPacket(
        RTP_VERSION, PT_FEC, seq, ts, ssrc, b"\x02" + xor_payload
    ).encode()


def build_nack(ssrc: int, missing_seq: int, group_index: int) -> bytes:
    return struct.pack(
        "!4sIHH",
        NACK_MAGIC,
        ssrc & 0xFFFFFFFF,
        missing_seq & SEQ_MASK,
        group_index & 0xFFFF,
    )


def parse_nack(data: bytes) -> tuple[int, int, int]:
    if len(data) != NACK_LEN or data[:4] != NACK_MAGIC:
        raise ValueError("not a NACK datagram")
    _, ssrc, missing_seq, group_index = struct.unpack("!4sIHH", data)
    return ssrc, missing_seq, group_index


def seq_add(seq: int, delta: int) -> int:
    return (seq + delta) & SEQ_MASK


def seq_diff(a: int, b: int) -> int:
    """Signed forward distance from sequence number ``b`` to ``a``.

    Correct across the 16-bit wrap, e.g. seq_diff(2, 65534) == 4.
    """
    d = (a - b) & SEQ_MASK
    if d >= SEQ_MOD // 2:
        d -= SEQ_MOD
    return d


def group_index_of(seq: int, base_seq: int) -> int:
    """Zero-based group (block of GROUP_SIZE) containing ``seq``."""
    return seq_diff(seq, base_seq) // GROUP_SIZE


def group_base_seq(base_seq: int, group_index: int) -> int:
    return seq_add(base_seq, group_index * GROUP_SIZE)


def xor_payloads(payloads: list[bytes]) -> bytes:
    width = max((len(p) for p in payloads), default=0)
    out = bytearray(width)
    for p in payloads:
        for i, byte in enumerate(p):
            out[i] ^= byte
    return bytes(out)
