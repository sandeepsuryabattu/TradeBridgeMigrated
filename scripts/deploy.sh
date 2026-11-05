#!/usr/bin/env bash
# Safe deploy: tests gate everything. Never pushes or restarts on red.
set -euo pipefail

cd "$(dirname "$0")/.."

# Prefer project virtual environment Python if available
PYBIN="python3"
if [ -x "./venv/bin/python3" ]; then
    PYBIN="./venv/bin/python3"
elif [ -n "${VIRTUAL_ENV:-}" ] && [ -x "$VIRTUAL_ENV/bin/python3" ]; then
    PYBIN="$VIRTUAL_ENV/bin/python3"
fi

echo "=== tests ==="
"$PYBIN" -m pytest tests/ -q
echo "=== tests green, committing (if needed) ==="
git add -A
if ! git diff --cached --quiet; then
    msg="${1:-chore: deploy}"
    git commit -m "$msg"
fi

# Detect whether we are already executing locally on the trading host
IS_LOCAL=0
if command -v pm2 >/dev/null 2>&1 && pm2 describe kotak-trader >/dev/null 2>&1; then
    IS_LOCAL=1
fi

if [ "$IS_LOCAL" -eq 1 ]; then
    echo "=== local deployment mode detected ==="
    echo "=== push (if configured) ==="
    if GIT_TERMINAL_PROMPT=0 git push origin main 2>/dev/null; then
        echo "Pushed to origin/main successfully."
    else
        echo "Notice: git push to origin skipped (no push credentials or remote unreachable). Continuing local deploy."
    fi

    echo "=== local restart ==="
    pm2 restart kotak-trader

    echo "=== health ==="
    sleep 45
    curl -s -m 15 'http://127.0.0.1:8001/api/health' | "$PYBIN" -c 'import json,sys; d=json.load(sys.stdin); assert d.get("ok") and d.get("market_feed"), d; print("health ok: feed live")'
    curl -s -m 15 'http://127.0.0.1:8001/api/autotrender/engine-status' | "$PYBIN" -c 'import json,sys; d=json.load(sys.stdin); assert d["scheduler"]["running"], d; print("engine-status ok: scheduler running")'
else
    echo "=== push ==="
    git push origin main
    echo "=== VM pull + restart ==="
    ssh -o BatchMode=yes -o ConnectTimeout=15 -o StrictHostKeyChecking=no Mumbai-Bot \
        "git -C /home/ubuntu/kotaktegramv2 pull --ff-only && pm2 restart kotak-trader"
    echo "=== health ==="
    sleep 45
    ssh -o BatchMode=yes -o ConnectTimeout=15 -o StrictHostKeyChecking=no Mumbai-Bot \
        "curl -s -m 15 'http://127.0.0.1:8001/api/health' | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d.get(\"ok\") and d.get(\"market_feed\"), d; print(\"health ok: feed live\")'"
    ssh -o BatchMode=yes -o ConnectTimeout=15 -o StrictHostKeyChecking=no Mumbai-Bot \
        "curl -s -m 15 'http://127.0.0.1:8001/api/autotrender/engine-status' | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d[\"scheduler\"][\"running\"], d; print(\"engine-status ok: scheduler running\")'"
fi
echo "=== deployed ==="
