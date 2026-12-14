#!/usr/bin/env bash
set -euo pipefail

SRC_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

git clone --quiet "$SRC_DIR" "$TMP_DIR/repo"
cd "$TMP_DIR/repo"

python3 -m venv .venv
if [ -f ".venv/bin/activate" ]; then
  source .venv/bin/activate
else
  source .venv/Scripts/activate
fi

python -m pip install -q --upgrade pip
pip install -q -r requirements.txt
if [ -f requirements-dev.txt ]; then
  pip install -q -r requirements-dev.txt
fi
pip install -q pytest

python scripts/render_readme.py --check
python -m pytest -q
echo "FRESH CLONE OK: NSEI Daily Stock Pipeline"
