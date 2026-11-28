#!/usr/bin/env bash
# Stop whatever listens on 8000 (TCP) and start a fresh dev server.
# Requires a Python environment that already provides fastapi/uvicorn
# (venv activated, or PYTHONPATH pointing at their install location).
set -euo pipefail
cd "$(dirname "$0")/.."

PID=$(python3 - <<'EOF'
inodes = set()
try:
    lines = open('/proc/net/tcp')
except OSError:
    lines = []
for line in lines:
    p = line.split()
    if len(p) > 9 and p[1].endswith(':1F40') and p[3] == '0A':
        inodes.add(p[9])
import glob, os
for fd in glob.glob('/proc/[0-9]*/fd/*'):
    try:
        link = os.readlink(fd)
    except OSError:
        continue
    if link.startswith('socket:[') and link[8:-1] in inodes:
        print(fd.split('/')[2]); break
EOF
)
if [ -n "${PID:-}" ]; then
  kill "$PID" 2>/dev/null || true
  for _ in $(seq 1 20); do
    sleep 0.1
    kill -0 "$PID" 2>/dev/null || break
  done
fi
exec python3 -m uvicorn app.main:app --host 127.0.0.1 --port "${PORT:-8000}"
