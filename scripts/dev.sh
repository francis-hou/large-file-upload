#!/usr/bin/env bash
# Start the Go API and the Vite page together. Ctrl+C stops both.
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
backend_pid=""

cleanup() {
  if [[ -n "$backend_pid" ]]; then
    kill "$backend_pid" 2>/dev/null || true
    wait "$backend_pid" 2>/dev/null || true
  fi
}
trap cleanup EXIT INT TERM

if [[ ! -d "$root/frontend/node_modules" ]]; then
  npm install --prefix "$root/frontend"
fi

(
  cd "$root/backend"
  go run ./cmd/server
) &
backend_pid=$!

for _ in $(seq 1 50); do
  if curl -sf -o /dev/null "http://127.0.0.1:8080/api/debug/settings"; then
    break
  fi
  if ! kill -0 "$backend_pid" 2>/dev/null; then
    wait "$backend_pid" || true
    exit 1
  fi
  sleep 0.2
done

cd "$root/frontend"
npm run dev
