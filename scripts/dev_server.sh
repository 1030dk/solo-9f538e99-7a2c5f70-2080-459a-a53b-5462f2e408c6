#!/usr/bin/env bash
# Start the test API. Requires fastapi/uvicorn to be importable
# (activate a venv or set PYTHONPATH to their install location first).
set -euo pipefail
cd "$(dirname "$0")/.."
exec python3 -m uvicorn app.main:app --host 127.0.0.1 --port "${PORT:-8000}"
