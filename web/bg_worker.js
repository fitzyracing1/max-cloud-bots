// Max Cloud Bots background Web Worker: runs the WebAssembly swarm engine off the UI thread.
const ROLES = ["scout", "analyst", "router", "guardian", "planner", "builder", "courier", "archivist"];
const DECISIONS = ["hold", "explore", "analyze", "route", "guard", "plan", "execute", "report"];
let ex = null, base = "", id = null, name = "browser", start = 0, lastTick = 0, bots = 0;

const post = (m) => self.postMessage(m);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const u64 = (lo, hi) => (BigInt(hi >>> 0) << 32n) | BigInt(lo >>> 0);
const lo32 = (v) => Number(BigInt(v) & 0xffffffffn);
const hi32 = (v) => Number((BigInt(v) >> 32n) & 0xffffffffn);

async function api(method, path, body) {
  const opt = { method, cache: "no-store" };
  if (body !== undefined) { opt.body = typeof body === "string" ? body : JSON.stringify(body); opt.headers = { "Content-Type": "application/json" }; }
  const r = await fetch(base + path, opt);
  const t = await r.text();
  let j = null; try { j = JSON.parse(t); } catch (e) {}
  return { status: r.status, json: j, text: t };
}

// Auto-Max RAM probe: grow real touched allocations until the engine refuses, then back off.
function probeAutoMax() {
  let okMiB = 0;
  const steps = [64, 128, 256, 384, 512, 768, 1024, 1280, 1536, 1792, 2048, 2304, 2560, 3072, 3584, 4096];
  for (const m of steps) {
    post({ state: "probing RAM", probe_mib: m });
    let ok = 0;
    try { ok = ex.mcb_probe(m); } catch (e) { ok = 0; }
    if (!ok) break;
    okMiB = m;
  }
  const dm = (typeof navigator !== "undefined" && navigator.deviceMemory) ? navigator.deviceMemory : null;
  // safety back-off: keep 25% of the probed maximum free (and never above 75% of deviceMemory when known)
  let target = Math.floor(okMiB * 0.75);
  if (dm) target = Math.min(target, Math.floor(dm * 1024 * 0.75));
  return { probedMiB: okMiB, targetMiB: Math.max(16, target), deviceMemoryGiB: dm };
}

function botObj(local) {
  const gid = start + local;
  const role = ex.mcb_bot(local, 3), st = ex.mcb_bot(local, 0);
  return { id: gid, node: id, node_name: name, local_index: local, role: ROLES[role % 8], role_id: role,
    state: st, memory: ex.mcb_bot(local, 1), inbox: ex.mcb_bot(local, 2), energy: ex.mcb_bot(local, 4),
    last_decision: lastTick === 0 ? "none" : DECISIONS[(st >> 13) % 8], tick: lastTick, bytes: 8 };
}

async function runTick(cmd) {
  const t0 = performance.now();
  const tick = cmd.tick;
  start = cmd.start;
  ex.mcb_reinit(lo32(cmd.start), hi32(cmd.start), lo32(cmd.total), hi32(cmd.total), cmd.epoch);
  const east = ex.mcb_east();
  await api("POST", "/api/border?id=" + id + "&tick=" + tick, { east });
  let west = null;
  for (let i = 0; i < 200 && west === null; i++) {
    const w = await api("GET", "/api/west?id=" + id + "&tick=" + tick);
    if (w.status === 200) west = w.json.west; else if (w.status === 409) return; else await sleep(250);
  }
  if (west === null) { post({ state: "error", error: "border timeout" }); return; }
  let errors = ex.mcb_deliver(west);
  const obj = BigInt(cmd.objective);
  errors += ex.mcb_step(lo32(obj), hi32(obj), tick);
  lastTick = tick;
  const checksum = u64(ex.mcb_stat(0), ex.mcb_stat(1));
  const energy = u64(ex.mcb_stat(2), ex.mcb_stat(3));
  const votes = []; for (let i = 0; i < 64; i++) votes.push(ex.mcb_vote(i));
  const samples = [0, Math.floor(bots / 2), Math.max(0, bots - 1)].map(botObj);
  const ms = performance.now() - t0;
  const rep = { id, tick, checksum: checksum.toString(), votes, energy_sum: Number(energy), errors, checks: bots * 2,
    east, west, compute_ms: ms, rss: bots * 8, samples };
  await api("POST", "/api/report", JSON.stringify(rep).replace(/"samples":\[(.*?)\](?=[,}])/, (m) => m));
  post({ state: "tick " + tick + " done", id, bots, tick, errors, checksum: checksum.toString(), east, west, compute_ms: ms });
}

self.onmessage = async (ev) => {
  const cfg = ev.data || {};
  base = cfg.base || "";
  name = cfg.name || "browser";
  try {
    const resp = await fetch(base + "/worker.wasm");
    const { instance } = await WebAssembly.instantiate(await resp.arrayBuffer(), {});
    ex = instance.exports;
    let budgetMiB, probe = null;
    if (cfg.autoMax) { probe = probeAutoMax(); budgetMiB = probe.targetMiB; }
    else budgetMiB = cfg.budgetMiB || 256;
    let want = Math.floor(budgetMiB * 1048576 / 8);
    const t0 = performance.now();
    while (want > 100000 && ex.mcb_alloc(want) === 0) want = Math.floor(want * 0.8);
    if (ex.mcb_alloc(want) === 0 && want <= 100000) { post({ state: "error", error: "allocation failed" }); return; }
    bots = want;
    ex.mcb_reinit(0, 0, lo32(bots), hi32(bots), 0);
    const alloc_ms = performance.now() - t0;
    const j = await api("POST", "/api/join", { name, kind: "wasm-browser", os: cfg.os || "browser-wasm", bots, rss: bots * 8 });
    if (j.status !== 200) { post({ state: "error", error: "join failed " + j.status }); return; }
    id = j.json.id;
    post({ state: "ready", id, bots, ram_bytes: bots * 8, alloc_ms, budget_mib: budgetMiB, probe, engine: "wasm" });
    for (;;) {
      let c;
      try { c = await api("GET", "/api/cmd?id=" + id); } catch (e) { await sleep(1500); continue; }
      if (c.status === 404) { post({ state: "error", error: "coordinator lost this node" }); return; }
      const cmd = c.json || {};
      if (cmd.cmd === "stop") { post({ state: "stopped", id }); return; }
      if (cmd.cmd === "inspect") {
        const b = botObj(cmd.local);
        await api("POST", "/api/inspect_result?id=" + id, JSON.stringify(b));
        post({ state: "inspected bot " + b.id, id, bots });
      } else if (cmd.cmd === "tick") {
        await runTick(cmd);
      }
    }
  } catch (e) {
    post({ state: "error", error: String(e && e.message || e) });
  }
};
