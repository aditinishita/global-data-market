#!/usr/bin/env bash

set -euo pipefail

project_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$project_dir"

if [[ "${1:-}" != "--skip-build" ]]; then
    make build
fi

demo_dir=$(mktemp -d /tmp/market-data-demo.XXXXXX)
declare -a demo_pids=()

cleanup() {
    if ((${#demo_pids[@]})); then
        kill "${demo_pids[@]}" 2>/dev/null || true
        wait "${demo_pids[@]}" 2>/dev/null || true
    fi
}
trap cleanup EXIT INT TERM

echo "=== Market Data Platform Demo ==="
echo "Runtime data and logs: $demo_dir"

./bin/broker -node-id=1 -port=9090 -data-dir="$demo_dir/data" -bootstrap \
    >"$demo_dir/broker.log" 2>&1 &
demo_pids+=("$!")
sleep 1

./bin/feed-simulator -brokers=localhost:9090 -symbols=AAPL,MSFT -rate=5 \
    >"$demo_dir/simulator.log" 2>&1 &
demo_pids+=("$!")

./bin/pricing-engine -brokers=localhost:9090 -symbols=AAPL,MSFT \
    >"$demo_dir/pricing.log" 2>&1 &
demo_pids+=("$!")

echo "Broker, simulator, and pricing engine are running."
echo "Press Ctrl+C to stop. Logs remain in $demo_dir"
wait
