"""Bounded-memory, disk-backed FIFO spool for pending SSE event records.

A test round keeps producing events even when the SSE consumer is
temporarily not reading (client backpressure, buffering intermediary).
Pending per-event records are JSON-encoded at append time and retained
here until the stream catches up:

* at most ``mem_limit`` bytes of pending records live in application
  memory (default 1 KiB);
* anything beyond that is appended to a local temporary file, which is
  deleted when the spool is closed;
* reads are strictly FIFO, each record is handed out exactly once, and
  ``read()`` returns ``None`` once the producer called ``finish()`` and
  everything has been drained.

All methods run on the event-loop thread; appends are synchronous so they
can be called from ``loop.call_at`` callbacks.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import tempfile
from collections import deque

_LEN_BYTES = 4  # big-endian record length prefix used on disk


class EventSpool:
    def __init__(self, mem_limit: int = 1024) -> None:
        self._mem_limit = mem_limit
        self._mem: deque[bytes] = deque()
        self._mem_bytes = 0
        # Unnamed temporary file: no directory entry, removed on close.
        self._file = tempfile.TemporaryFile(mode="w+b", prefix="rtp-sse-spool-")
        self._file_unread = 0
        self._file_read_pos = 0
        self._finished = False
        self._closed = False
        self._wakeup = asyncio.Event()

    # ------------------------------------------------------------ producer
    @property
    def mem_bytes(self) -> int:
        """Pending record bytes currently held in memory (observability)."""
        return self._mem_bytes

    @property
    def file_bytes(self) -> int:
        """Pending record bytes currently spilled to the temp file."""
        return self._file_unread

    @property
    def closed(self) -> bool:
        return self._closed

    def append(self, record: bytes) -> None:
        """Enqueue an encoded record; no-op after ``close()``."""
        if self._closed:
            return
        if (
            self._file_unread == 0
            and self._mem_bytes + len(record) <= self._mem_limit
        ):
            self._mem.append(record)
            self._mem_bytes += len(record)
        else:
            # Once the file holds unread data, everything newer must follow
            # it to preserve ordering.
            self._file.seek(0, os.SEEK_END)
            self._file.write(len(record).to_bytes(_LEN_BYTES, "big"))
            self._file.write(record)
            self._file.flush()
            self._file_unread += _LEN_BYTES + len(record)
        self._wakeup.set()

    def finish(self) -> None:
        """Signal that no more records will be appended."""
        self._finished = True
        self._wakeup.set()

    # ------------------------------------------------------------ consumer
    async def read(self) -> bytes | None:
        """Oldest pending record, or None when finished/closed and drained."""
        while True:
            if self._mem:
                record = self._mem.popleft()
                self._mem_bytes -= len(record)
                return record
            if self._file_unread:
                return self._read_file_record()
            if self._finished or self._closed:
                return None
            self._wakeup.clear()
            # Re-check after clearing to avoid missing a concurrent append.
            if self._mem or self._file_unread or self._finished or self._closed:
                continue
            await self._wakeup.wait()

    def _read_file_record(self) -> bytes:
        self._file.seek(self._file_read_pos)
        raw_len = self._file.read(_LEN_BYTES)
        n = int.from_bytes(raw_len, "big")
        record = self._file.read(n)
        consumed = _LEN_BYTES + n
        self._file_read_pos += consumed
        self._file_unread -= consumed
        if self._file_unread == 0:
            # Fully drained: rewind so a later spill reuses a small file.
            self._file.seek(0)
            self._file.truncate()
            self._file_read_pos = 0
        return record

    def close(self) -> None:
        """Drop pending records, delete the temp file, wake any reader."""
        self._closed = True
        self._mem.clear()
        self._mem_bytes = 0
        self._file_unread = 0
        self._wakeup.set()
        with contextlib.suppress(OSError):
            self._file.close()
