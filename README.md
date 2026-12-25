# Max Cloud Bots

Zero-dependency (std-only) Rust federated cloud bot swarm engine. It runs the maximum number of live, genuinely stateful, individually addressable, autonomous cloud bots across cloud containers (Railway / Docker / VPS), macOS (Apple Silicon), Windows x86_64, Linux, and browser/phone WebAssembly workers.

## Bot record: 8 bytes, real RAM

| field | type | meaning |
|---|---|---|
| state | u16 | current action/decision register (decision in the top 3 bits after a tick) |
| memory | u16 | persistent rolling memory |
| inbox | u16 | neighbour / swarm message delivered this tick |
| role | u8 | scout, analyst, router, guardian, planner, builder, courier, archivist |
| energy | u8 | health / confidence |

8 bytes per live cloud bot = 134,217,728 bots per GiB. Every bot is deterministically initialized from its global id, which touches every page, so RSS matches the allocation (measured 8.000 RSS bytes/bot). Auto-sizing uses physical available RAM (capped by cgroup limits inside containers) minus `--reserve-gib`, and also never more than `--max-frac` of available RAM.

## Tick and consensus

The global swarm is one ring split into contiguous spans, one per federated node. On every tick (manual, dispatch, or Autopilot) every bot:
1. receives its ring neighbour's state into `inbox` (inside a span locally; across nodes the coordinator relays each node's east border to the next node over HTTP, wrapping last -> first),
2. runs a deterministic role-specific decision from its own state, memory, inbox, role, energy, global id, tick number and the swarm objective (FNV-1a 64 hash of the directive),
3. is verified by deterministic replay (the step is recomputed from the saved pre-step record) and border integrity is checked for every bot.

Each node reports a 64-bit checksum, role x decision vote tallies, energy sum, errors and checks. The coordinator sums them, re-checks that each node's received west border equals the east border its predecessor sent, and produces the collective decision (plurality), vote breakdown by role, average energy and a 64-bit proof hash.

## Modes

```sh
cargo build --release
# Coordinator: binds 0.0.0.0:$PORT (PORT env supported), built-in local cloud worker, dashboard /, join /join, /health
./target/release/max_cloud_bots coordinator --port 7800 --reserve-gib 1 --autopilot
# Cloud replica / device worker: outbound HTTP, or HTTPS through the system curl
./target/release/max_cloud_bots worker --coordinator https://<your-coordinator> --reserve-gib 1 --kind cloud
# Single-node max-capacity benchmark
./target/release/max_cloud_bots bench --bots auto --reserve-gib 1 --ticks 5
```

Phone / browser: open `http://<coordinator>:7800/join`, choose Auto-Max, tap **Allocate bots and join**, keep the tab visible. The page requests a Screen Wake Lock so the phone stays awake.

## HTTP API

- `GET /health`, `GET /api/status`, `GET /api/result`, `GET /api/history`
- `POST /api/bots/dispatch` body `{"directive":"..."}`: broadcasts the directive to every live node, runs one federated tick, returns collective decision, votes by role, sample live bots, bots/sec, checksum and proof hash
- `GET /api/bots/inspect?id=<global_bot_id>`: that bot's node, role, state, memory, inbox, energy, last decision
- `POST /api/tick`, `POST /api/autopilot` `{"enabled":true,"interval_s":30}`
- federation: `POST /api/join`, `GET /api/cmd`, `POST /api/border`, `GET /api/west`, `POST /api/report`, `POST /api/inspect_result`, `POST /api/leave`, `POST /api/shutdown`

## Verified results (this box, Linux x86_64, 8 cores, 15.6 GiB RAM)

See `verify_cloud_bots.log` (produced by `./test_cloud_bots.sh`).

## Cloud deployment (not deployed)

- `Dockerfile`: multi-stage build to a static musl binary; `MCB_MODE=worker` + `MCB_COORDINATOR=https://...` runs a replica worker.
- `railway.json`: Dockerfile builder, health check `/health`.
- Railway coordinator: deploy this directory, Railway sets `PORT`. Replicas: deploy the same image with `MCB_MODE=worker` and `MCB_COORDINATOR` set to the coordinator URL.
- LAN: `./target/release/max_cloud_bots coordinator --port 7800`, then on other devices `max_cloud_bots worker --coordinator http://<lan-ip>:7800`.

Prebuilt binaries: `dist/`.
