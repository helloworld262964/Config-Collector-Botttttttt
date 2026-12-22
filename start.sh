#!/usr/bin/env bash
set -e

echo "🚀 Starting web dashboard on port ${PORT:-8080} (background)..."
python3 dashboard.py &
DASHBOARD_PID=$!

cleanup() {
    echo "🛑 Shutting down dashboard (pid $DASHBOARD_PID)..."
    kill "$DASHBOARD_PID" 2>/dev/null || true
}
trap cleanup EXIT

echo "🤖 Starting bot (foreground)..."
python3 app.py
