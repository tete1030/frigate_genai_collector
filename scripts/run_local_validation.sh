#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

export PYTHONPATH="$ROOT_DIR:${PYTHONPATH:-}"

echo "[1/2] Running local unit/integration validation against mocked Frigate + mocked sinks..."
python3 -m unittest discover -s tests -p 'test_*.py' -v

echo
echo "[2/2] Quick one-shot DRY_RUN smoke test (no sinks configured)..."
python3 collector.py \
  --once \
  --dry-run \
  --frigate-url "http://127.0.0.1:59999" \
  --sqlite-path "$ROOT_DIR/state/local_smoke.db" \
  --no-stdout \
  --log-level INFO || true

echo
echo "Validation complete."
