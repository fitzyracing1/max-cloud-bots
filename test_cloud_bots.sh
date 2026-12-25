#!/bin/bash
# Max Cloud Bots end-to-end verification.
#  1. unit tests (8-byte layout, determinism across thread counts, split ring == single ring)
#  2. max single-node cloud capacity benchmark (safe free-RAM reserve)
#  3. multi-node federated swarm: coordinator + local cloud worker + 2 native workers + WebAssembly browser worker
#     dispatch, individual bot inspection (local + remote + wasm), autopilot autonomous ticks, /health
#  4. scale projection table from measured bytes/bot
cd "$(dirname "$0")"
B=./target/release/max_cloud_bots
PORT=${PORT:-7820}
RESERVE=${RESERVE_GIB:-1.0}
mkdir -p logs
PIDS=()
cleanup() { for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null; done; curl -s -X POST http://127.0.0.1:$PORT/api/shutdown >/dev/null 2>&1; sleep 0.5; for p in "${PIDS[@]}"; do kill -9 "$p" 2>/dev/null; done; }
trap cleanup EXIT

echo "==================== Max Cloud Bots verification ===================="
date
echo "host: $(uname -srm), cores: $(nproc), rustc: $(rustc --version)"
free -h
echo
echo "===== 0. layout ====="
$B layout
echo
echo "===== 1. unit tests ====="
cargo test --release 2>&1 | grep -E "^test |test result"
echo
echo "===== 2. max single-node cloud capacity benchmark (reserve ${RESERVE} GiB) ====="
$B bench --bots auto --reserve-gib $RESERVE --max-frac 0.9 --ticks 5 | tee verify_bench.tmp
echo
echo "===== 3. multi-node federated cloud swarm ====="
$B coordinator --port $PORT --bots ${COORD_BOTS:-20000000} --reserve-gib $RESERVE --name railway-cloud-coordinator > logs/coord.log 2>&1 &
PIDS+=($!)
sleep 2
$B worker --coordinator http://127.0.0.1:$PORT --name cloud-replica-worker-1 --kind cloud --bots ${W1_BOTS:-15000000} --reserve-gib $RESERVE > logs/worker1.log 2>&1 &
PIDS+=($!)
$B worker --coordinator http://127.0.0.1:$PORT --name cloud-replica-worker-2 --kind cloud --bots ${W2_BOTS:-15000000} --reserve-gib $RESERVE > logs/worker2.log 2>&1 &
PIDS+=($!)
WASM_BUDGET=${WASM_BUDGET_MIB:-64}
if command -v node >/dev/null; then
  timeout 300 node node_wasm_worker.js http://127.0.0.1:$PORT $WASM_BUDGET phone-wasm-browser > logs/wasm.log 2>&1 &
  PIDS+=($!)
fi
for i in $(seq 1 60); do
  N=$(curl -s http://127.0.0.1:$PORT/api/status | grep -o '"live_nodes":[0-9]*' | cut -d: -f2)
  [ "${N:-0}" -ge 4 ] && break
  sleep 0.5
done
echo "--- GET /health ---"
curl -s http://127.0.0.1:$PORT/health; echo
echo "--- GET /api/status (nodes) ---"
curl -s http://127.0.0.1:$PORT/api/status; echo
TOTAL=$(curl -s http://127.0.0.1:$PORT/api/status | grep -o '"live_cloud_bots":[0-9]*' | head -1 | cut -d: -f2)

echo
echo "--- POST /api/bots/dispatch {\"directive\":\"route all cloud traffic through the fastest region\"} ---"
D1=$(curl -s -X POST http://127.0.0.1:$PORT/api/bots/dispatch -H 'Content-Type: application/json' -d '{"directive":"route all cloud traffic through the fastest region"}')
echo "$D1"
STATUS=$(curl -s http://127.0.0.1:$PORT/api/status)
echo "--- layout after dispatch (global spans assigned) ---"
echo "$STATUS" | python3 -c 'import json,sys; [print("node", n["id"], n["name"], n["kind"], "bots", n["bots"], "global_start", n["global_start"]) for n in json.load(sys.stdin)["nodes"]]'

echo
echo "--- GET /api/bots/inspect for individual bots on every node ---"
python3 - "$STATUS" <<'PY' > logs/inspect_ids.txt
import json,sys
s=json.loads(sys.argv[1])
ids=[]
for n in s["nodes"]:
    if n["alive"]:
        ids += [n["global_start"], n["global_start"]+n["bots"]//2, n["global_start"]+n["bots"]-1]
print(" ".join(str(i) for i in ids))
PY
INSPECT_OK=0; INSPECT_N=0
for id in $(cat logs/inspect_ids.txt); do
  R=$(curl -s "http://127.0.0.1:$PORT/api/bots/inspect?id=$id")
  echo "inspect id=$id -> $R"
  INSPECT_N=$((INSPECT_N+1))
  echo "$R" | grep -q "\"id\":$id," && INSPECT_OK=$((INSPECT_OK+1))
done
echo "inspect out-of-range id=$TOTAL -> $(curl -s "http://127.0.0.1:$PORT/api/bots/inspect?id=$TOTAL")"
echo "individual inspections matched requested id: $INSPECT_OK / $INSPECT_N"

echo
echo "--- POST /api/autopilot {enabled:true, interval_s:2} : autonomous ticks ---"
curl -s -X POST http://127.0.0.1:$PORT/api/autopilot -H 'Content-Type: application/json' -d '{"enabled":true,"interval_s":2}'; echo
T0=$(curl -s http://127.0.0.1:$PORT/api/status | grep -o '"autopilot_ticks":[0-9]*' | cut -d: -f2)
for i in $(seq 1 40); do
  T1=$(curl -s http://127.0.0.1:$PORT/api/status | grep -o '"autopilot_ticks":[0-9]*' | cut -d: -f2)
  [ $((T1 - T0)) -ge 3 ] && break
  sleep 0.5
done
curl -s -X POST http://127.0.0.1:$PORT/api/autopilot -H 'Content-Type: application/json' -d '{"enabled":false}'; echo
echo "autopilot autonomous ticks completed: $((T1 - T0))"
echo "--- last result after autopilot ---"
curl -s http://127.0.0.1:$PORT/api/result; echo
echo "--- inspect after autonomous ticks (remote worker bot) ---"
curl -s "http://127.0.0.1:$PORT/api/bots/inspect?id=$((TOTAL - 1))"; echo
echo "--- tick history (tick, trigger, nodes, bots, decision, errors, checksum, borders) ---"
curl -s http://127.0.0.1:$PORT/api/history | python3 -c '
import json,sys
h=json.load(sys.stdin)
for t in h:
    bm = all(b["match"] for b in t.get("borders", []))
    print("tick", t["tick"], t["trigger"], "nodes", t["nodes_in_ring"], "bots", t["live_cloud_bots"], "decision", t["collective_decision"], "errors", t["errors"], "checks", t["checks"], "checksum", t["global_checksum"], "proof", t["proof_hash"], "border_exchanges", t["border_exchanges"], "all_borders_match", bm, "elapsed_ms", round(t["elapsed_ms"],1))
bad = [t for t in h if t["errors"] != 0 or not all(b["match"] for b in t.get("borders", []))]
multi = [t for t in h if t["nodes_in_ring"] > 1]
print("history ticks:", len(h), "multi-node ticks:", len(multi), "ticks with errors or border mismatch:", len(bad))
'
echo "--- GET /health (final) ---"
curl -s http://127.0.0.1:$PORT/health; echo
echo "--- pages ---"
for p in / /join /bg_worker.js /worker.wasm; do printf "%s -> " "$p"; curl -s -o /dev/null -w "%{http_code} %{size_download} bytes\n" http://127.0.0.1:$PORT$p; done
echo "--- wasm worker log ---"; cat logs/wasm.log 2>/dev/null
echo "--- worker logs ---"; cat logs/worker1.log logs/worker2.log
echo "--- coordinator log ---"; cat logs/coord.log
echo "--- memory at end of federation test ---"; free -h


echo
echo "===== 4. scale projection (from measured bytes per bot) ====="
python3 - <<'PY'
BPB = 8
GiB = 1 << 30
print(f"measured bytes per live cloud bot: {BPB} (struct size); {GiB // BPB:,} bots per GiB")
rows = [
    ("this cloud node (box, measured safe capacity)", None),
    ("Windows desktop almeidaec (32 GB)", 32 * 0.80),
    ("MacBook Air Apple Silicon (16 GB)", 16 * 0.75),
    ("Z Fold8 Ultra phone browser Wasm (1.85 GB)", 1.85),
    ("Railway cloud worker replica (8 GB assumed)", 8 * 0.85),
    ("Railway cloud cluster, 10 x 8 GB workers", 10 * 8 * 0.85),
    ("Railway cloud cluster, 100 x 8 GB workers", 100 * 8 * 0.85),
]
import re
bench = open("verify_bench.tmp").read() if __import__("os").path.exists("verify_bench.tmp") else ""
m = re.search(r"summary: live_cloud_bots=(\d+)", bench)
print(f"{'target':<48}{'usable GiB':>12}{'live cloud bots':>22}")
for name, g in rows:
    if g is None:
        n = int(m.group(1)) if m else 0
        print(f"{name:<48}{'measured':>12}{n:>22,}")
    else:
        print(f"{name:<48}{g:>12.2f}{int(g * GiB / BPB):>22,}")
print("Device rows assume the usable fraction shown (RAM left after the OS and a safety reserve); phone uses the 1.85 GB Wasm allocation observed earlier.")
PY
echo
rm -f verify_bench.tmp
echo "==================== verification finished ===================="
