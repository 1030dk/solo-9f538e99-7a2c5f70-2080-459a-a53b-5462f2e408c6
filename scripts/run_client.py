#!/usr/bin/env python3
"""Minimal SSE client for the /run endpoint.

Usage: python3 scripts/run_client.py [scenario.json]
Reads a TestRequest JSON body from file (or stdin), prints every event.
"""

import json
import sys
import urllib.request

BASE = "http://127.0.0.1:8000"


def main() -> int:
    if len(sys.argv) > 1:
        with open(sys.argv[1], "rb") as fh:
            body = fh.read()
    else:
        body = sys.stdin.buffer.read()

    req = urllib.request.Request(
        BASE + "/run",
        data=body,
        headers={"Content-Type": "application/json", "Accept": "text/event-stream"},
        method="POST",
    )
    events = []
    with urllib.request.urlopen(req, timeout=30) as resp:
        for raw in resp:
            line = raw.strip()
            if not line.startswith(b"data: "):
                continue
            event = json.loads(line[6:])
            events.append(event)
            print(json.dumps(event, ensure_ascii=False))
            if event.get("type") == "stream_end":
                break

    # Compact verdict for quick eyeballing.
    print("\n=== VERDICT ===")
    for ev in events:
        if ev.get("type") == "group_delivered":
            print(
                f"group {ev['group']}: complete={ev['complete']} "
                f"within_deadline={ev['within_deadline']} "
                f"delivered@{ev['delivered_offset_ms']}ms "
                f"deadline@{ev['deadline_offset_ms']}ms "
                f"missing={ev['missing_seqs']}"
            )
        if ev.get("type") == "run_finished":
            print("summary:", json.dumps(ev, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
