// Coordinator: federation hub, tick orchestration, cross-node ring border exchange, consensus,
// dispatch / inspect / autopilot APIs, dashboard and WebAssembly join page.
use crate::core::*;
use crate::http::*;
use std::collections::HashMap;
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const INDEX_HTML: &str = include_str!("../web/index.html");
const JOIN_HTML: &str = include_str!("../web/join.html");
const BG_WORKER_JS: &str = include_str!("../web/bg_worker.js");
const WORKER_WASM: &[u8] = include_bytes!("../web/worker.wasm");

#[derive(Clone)]
pub struct Report {
    pub checksum: u64,
    pub votes: Vec<u64>,
    pub energy_sum: u64,
    pub errors: u64,
    pub checks: u64,
    pub east: u16,
    pub west: u16,
    pub compute_ms: f64,
    pub rss: u64,
    pub samples: String,
    pub border_from: u64,
}

pub struct Node {
    pub id: u64,
    pub name: String,
    pub kind: String,
    pub os: String,
    pub bots: u64,
    pub ram_bytes: u64,
    pub rss: u64,
    pub local: bool,
    pub start: u64,
    pub last_seen: Instant,
    pub joined_ms: u128,
    pub east: Option<u16>,
    pub west: Option<u16>,
    pub west_from: u64,
    pub report: Option<Report>,
    pub inspect_req: Option<u64>, // local index
    pub inspect_res: Option<String>,
    pub ticks_done: u64,
    pub left: bool,
}

pub struct TickRec {
    pub tick: u64,
    pub trigger: String,
    pub directive: String,
    pub objective: u64,
    pub epoch: u64,
    pub participants: Vec<u64>,
    pub total_bots: u64,
    pub borders_in: usize,
    pub reports_in: usize,
    pub border_exchanges: u64,
    pub done: bool,
    pub started: Instant,
    pub elapsed_ms: f64,
    pub checksum: u64,
    pub proof: u64,
    pub votes: [[u64; DECISIONS]; ROLES],
    pub energy_sum: u64,
    pub errors: u64,
    pub checks: u64,
    pub samples: Vec<String>,
    pub borders: Vec<String>,
    pub failed: Option<String>,
}

pub struct Coord {
    pub nodes: Vec<Node>,
    pub next_id: u64,
    pub epoch: u64,
    pub layout_sig: Vec<(u64, u64)>,
    pub tick: u64,
    pub cur: Option<TickRec>,
    pub history: Vec<String>,
    pub last_result: Option<String>,
    pub directive: String,
    pub objective: u64,
    pub autopilot: bool,
    pub autopilot_interval: f64,
    pub autopilot_ticks: u64,
    pub inspect_wait: Option<(u64, u64)>,
    pub shutdown: bool,
    pub started_ms: u128,
    pub total_errors: u64,
    pub total_checks: u64,
    pub dispatches: u64,
}

pub type Shared = Arc<(Mutex<Coord>, Condvar)>;

impl Coord {
    fn alive(&self, n: &Node) -> bool {
        !n.left && (n.local || n.last_seen.elapsed() < Duration::from_secs(20))
    }
    fn participants(&self) -> Vec<u64> {
        self.nodes.iter().filter(|n| self.alive(n) && n.bots > 0).map(|n| n.id).collect()
    }
    fn node_mut(&mut self, id: u64) -> Option<&mut Node> {
        self.nodes.iter_mut().find(|n| n.id == id)
    }
    fn node(&self, id: u64) -> Option<&Node> {
        self.nodes.iter().find(|n| n.id == id)
    }
    /// Assign contiguous spans in ring order (join order). Returns true if layout changed.
    fn layout(&mut self) -> Vec<u64> {
        let parts = self.participants();
        let sig: Vec<(u64, u64)> = parts.iter().map(|id| (*id, self.node(*id).map(|n| n.bots).unwrap_or(0))).collect();
        if sig != self.layout_sig {
            self.layout_sig = sig;
            self.epoch += 1;
        }
        let mut start = 0u64;
        for id in &parts {
            if let Some(n) = self.node_mut(*id) {
                n.start = start;
                start += n.bots;
            }
        }
        parts
    }
    fn total_bots(&self, parts: &[u64]) -> u64 {
        parts.iter().map(|id| self.node(*id).map(|n| n.bots).unwrap_or(0)).sum()
    }
    fn busy(&self) -> bool {
        matches!(&self.cur, Some(t) if !t.done)
    }
    fn start_tick(&mut self, trigger: &str, directive: Option<String>) -> Result<u64, String> {
        if self.busy() { return Err("a tick is already running".into()); }
        if let Some(d) = directive {
            self.objective = fnv1a64(&d);
            self.directive = d;
        }
        let parts = self.layout();
        if parts.is_empty() { return Err("no live nodes".into()); }
        self.tick += 1;
        for n in self.nodes.iter_mut() {
            n.east = None;
            n.west = None;
            n.report = None;
        }
        let total = self.total_bots(&parts);
        self.cur = Some(TickRec {
            tick: self.tick, trigger: trigger.into(), directive: self.directive.clone(), objective: self.objective,
            epoch: self.epoch, participants: parts, total_bots: total, borders_in: 0, reports_in: 0, border_exchanges: 0,
            done: false, started: Instant::now(), elapsed_ms: 0.0, checksum: 0, proof: 0,
            votes: [[0; DECISIONS]; ROLES], energy_sum: 0, errors: 0, checks: 0, samples: Vec::new(), borders: Vec::new(), failed: None,
        });
        Ok(self.tick)
    }
    fn try_deliver_borders(&mut self) {
        let Some(t) = self.cur.as_ref() else { return };
        if t.done || t.borders_in < t.participants.len() { return; }
        let parts = t.participants.clone();
        let k = parts.len();
        let mut deliveries = Vec::new();
        for (i, id) in parts.iter().enumerate() {
            let prev = parts[(i + k - 1) % k];
            let east_prev = self.node(prev).and_then(|n| n.east).unwrap_or(0);
            deliveries.push((*id, east_prev, prev));
        }
        for (id, w, prev) in deliveries {
            if let Some(n) = self.node_mut(id) {
                n.west = Some(w);
                n.west_from = prev;
            }
        }
        let need = matches!(&self.cur, Some(t) if t.border_exchanges == 0);
        if need {
            let mut lines = Vec::new();
            for (i, id) in parts.iter().enumerate() {
                let prev = parts[(i + k - 1) % k];
                let w = self.node(*id).and_then(|n| n.west).unwrap_or(0);
                let e = self.node(prev).and_then(|n| n.east).unwrap_or(0);
                lines.push(format!("{{\"from_node\":{},\"to_node\":{},\"east_sent\":{},\"west_delivered\":{},\"match\":{}}}", prev, id, e, w, e == w));
            }
            if let Some(t) = self.cur.as_mut() {
                t.border_exchanges = if k > 1 { k as u64 } else { 1 };
                t.borders = lines;
            }
        }
    }
    fn try_finish(&mut self) {
        let Some(t) = self.cur.as_ref() else { return };
        if t.done || t.reports_in < t.participants.len() { return; }
        let parts = t.participants.clone();
        let tick = t.tick;
        let objective = t.objective;
        let total_bots = t.total_bots;
        let started = t.started;
        let mut checksum = 0u64;
        let mut votes = [[0u64; DECISIONS]; ROLES];
        let mut energy = 0u64;
        let mut errors = 0u64;
        let mut checks = 0u64;
        let mut samples = Vec::new();
        let k = parts.len();
        for (i, id) in parts.iter().enumerate() {
            let prev = parts[(i + k - 1) % k];
            let prev_east = self.node(prev).and_then(|n| n.east);
            if let Some(n) = self.node_mut(*id) {
                n.ticks_done += 1;
                if let Some(r) = n.report.clone() {
                    checksum = checksum.wrapping_add(r.checksum);
                    for rr in 0..ROLES { for d in 0..DECISIONS { votes[rr][d] += r.votes.get(rr * DECISIONS + d).copied().unwrap_or(0); } }
                    energy += r.energy_sum;
                    errors += r.errors;
                    checks += r.checks;
                    // coordinator-side border integrity: the west a node used must equal the east its ring predecessor sent
                    checks += 1;
                    if Some(r.west) != prev_east { errors += 1; }
                    if !r.samples.is_empty() { samples.push(r.samples.clone()); }
                    n.rss = r.rss;
                } else {
                    errors += 1;
                }
            }
        }
        let proof = splitmix(checksum ^ objective.rotate_left(17) ^ tick.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ total_bots);
        let elapsed = started.elapsed().as_secs_f64() * 1000.0;
        let t = self.cur.as_mut().unwrap();
        t.done = true;
        t.elapsed_ms = elapsed;
        t.checksum = checksum;
        t.proof = proof;
        t.votes = votes;
        t.energy_sum = energy;
        t.errors = errors;
        t.checks = checks;
        t.samples = samples;
        self.total_errors += errors;
        self.total_checks += checks;
        if t.trigger == "autopilot" { self.autopilot_ticks += 1; }
        let summary = self.result_json();
        self.last_result = Some(summary.clone());
        self.history.push(summary);
        if self.history.len() > 50 { self.history.remove(0); }
    }
    fn check_timeout(&mut self) {
        let timeout = Duration::from_secs(180);
        let expired = matches!(&self.cur, Some(t) if !t.done && t.started.elapsed() > timeout);
        if expired {
            let t = self.cur.as_mut().unwrap();
            t.done = true;
            t.failed = Some("tick timed out waiting for nodes".into());
            t.errors += 1;
            t.elapsed_ms = t.started.elapsed().as_secs_f64() * 1000.0;
            self.total_errors += 1;
            let s = self.result_json();
            self.last_result = Some(s);
        }
    }
    pub fn result_json(&self) -> String {
        let Some(t) = self.cur.as_ref() else { return "{\"tick\":0,\"status\":\"no ticks yet\"}".into() };
        let totals = decision_totals(&t.votes);
        let win = plurality(&totals);
        let secs = t.elapsed_ms / 1000.0;
        let bps = if secs > 0.0 { t.total_bots as f64 / secs } else { 0.0 };
        let mut nodes = Vec::new();
        for id in &t.participants {
            if let Some(n) = self.node(*id) {
                let r = n.report.as_ref();
                nodes.push(format!("{{\"id\":{},\"name\":\"{}\",\"kind\":\"{}\",\"os\":\"{}\",\"bots\":{},\"global_start\":{},\"checksum\":\"{}\",\"errors\":{},\"checks\":{},\"compute_ms\":{:.3},\"rss_bytes\":{},\"east\":{},\"west\":{},\"west_from_node\":{}}}",
                    n.id, jesc(&n.name), jesc(&n.kind), jesc(&n.os), n.bots, n.start,
                    r.map(|r| r.checksum.to_string()).unwrap_or_default(), r.map(|r| r.errors).unwrap_or(0), r.map(|r| r.checks).unwrap_or(0),
                    r.map(|r| r.compute_ms).unwrap_or(0.0), n.rss, n.east.unwrap_or(0), r.map(|r| r.west).unwrap_or(0), n.west_from));
            }
        }
        let samples: Vec<String> = t.samples.iter().flat_map(|s| split_json_objects(s)).collect();
        format!(
            "{{\"tick\":{},\"status\":\"{}\",\"trigger\":\"{}\",\"directive\":\"{}\",\"objective_hash\":\"{}\",\"layout_epoch\":{},\"nodes_in_ring\":{},\"live_cloud_bots\":{},\"collective_decision\":\"{}\",\"decision_totals\":{},\"votes_by_role\":{},\"avg_energy\":{:.3},\"global_checksum\":\"{}\",\"proof_hash\":\"{}\",\"errors\":{},\"checks\":{},\"verified_zero_errors\":{},\"border_exchanges\":{},\"borders\":[{}],\"elapsed_ms\":{:.3},\"bots_per_sec\":{:.0},\"nodes\":[{}],\"sample_live_bots\":[{}]{}}}",
            t.tick,
            if !t.done { "running" } else if t.failed.is_some() { "failed" } else { "done" },
            jesc(&t.trigger), jesc(&t.directive), t.objective, t.epoch, t.participants.len(), t.total_bots,
            DECISION_NAMES[win], totals_json(&totals), votes_json(&t.votes),
            if t.total_bots > 0 { t.energy_sum as f64 / t.total_bots as f64 } else { 0.0 },
            t.checksum, t.proof, t.errors, t.checks, t.done && t.errors == 0 && t.failed.is_none(),
            t.border_exchanges, t.borders.join(","), t.elapsed_ms, bps, nodes.join(","), samples.join(","),
            t.failed.as_ref().map(|f| format!(",\"failure\":\"{}\"", jesc(f))).unwrap_or_default()
        )
    }
    fn status_json(&self) -> String {
        let parts = self.participants();
        let total = self.total_bots(&parts);
        let mut nodes = Vec::new();
        for n in &self.nodes {
            nodes.push(format!("{{\"id\":{},\"name\":\"{}\",\"kind\":\"{}\",\"os\":\"{}\",\"bots\":{},\"global_start\":{},\"ram_bytes\":{},\"rss_bytes\":{},\"alive\":{},\"local\":{},\"ticks_done\":{},\"last_seen_s\":{:.1},\"joined_ms\":{}}}",
                n.id, jesc(&n.name), jesc(&n.kind), jesc(&n.os), n.bots, n.start, n.ram_bytes, n.rss, self.alive(n), n.local, n.ticks_done, n.last_seen.elapsed().as_secs_f64(), n.joined_ms));
        }
        format!("{{\"product\":\"Max Cloud Bots\",\"bytes_per_bot\":{},\"tick\":{},\"tick_running\":{},\"live_nodes\":{},\"live_cloud_bots\":{},\"layout_epoch\":{},\"directive\":\"{}\",\"objective_hash\":\"{}\",\"autopilot\":{},\"autopilot_interval_s\":{},\"autopilot_ticks\":{},\"dispatches\":{},\"total_checks\":{},\"total_errors\":{},\"uptime_s\":{:.1},\"nodes\":[{}],\"last_result\":{}}}",
            BYTES_PER_BOT, self.tick, self.busy(), parts.len(), total, self.epoch, jesc(&self.directive), self.objective,
            self.autopilot, self.autopilot_interval, self.autopilot_ticks, self.dispatches, self.total_checks, self.total_errors,
            (now_ms().saturating_sub(self.started_ms)) as f64 / 1000.0, nodes.join(","), self.last_result.clone().unwrap_or("null".into()))
    }
}

/// split "a},{b" sample lists into objects (samples are stored as comma-separated JSON objects)
fn split_json_objects(s: &str) -> Vec<String> {
    let s = s.trim();
    if s.is_empty() { return Vec::new(); }
    let mut out = Vec::new();
    let mut depth = 0;
    let mut cur = String::new();
    for c in s.chars() {
        if c == '{' { depth += 1; }
        if depth > 0 { cur.push(c); }
        if c == '}' { depth -= 1; if depth == 0 { out.push(cur.clone()); cur.clear(); } }
    }
    out
}

fn q_u64(q: &HashMap<String, String>, k: &str) -> Option<u64> {
    q.get(k).and_then(|v| v.parse().ok())
}

fn wait_done(shared: &Shared, tick: u64, max: Duration) -> bool {
    let (m, cv) = &**shared;
    let deadline = Instant::now() + max;
    let mut g = m.lock().unwrap();
    loop {
        if let Some(t) = g.cur.as_ref() {
            if t.tick == tick && t.done { return true; }
        }
        let now = Instant::now();
        if now >= deadline { return false; }
        let (ng, _) = cv.wait_timeout(g, deadline - now).unwrap();
        g = ng;
    }
}

fn run_tick_blocking(shared: &Shared, trigger: &str, directive: Option<String>) -> (u16, String) {
    let (m, cv) = &**shared;
    let tick;
    {
        let mut g = m.lock().unwrap();
        let start = Instant::now();
        while g.busy() {
            if start.elapsed() > Duration::from_secs(180) { return (409, "{\"error\":\"busy\"}".into()); }
            let (ng, _) = cv.wait_timeout(g, Duration::from_millis(200)).unwrap();
            g = ng;
        }
        match g.start_tick(trigger, directive) {
            Ok(t) => tick = t,
            Err(e) => return (409, format!("{{\"error\":\"{}\"}}", jesc(&e))),
        }
        cv.notify_all();
    }
    let ok = wait_done(shared, tick, Duration::from_secs(200));
    let mut g = m.lock().unwrap();
    g.check_timeout();
    let body = g.result_json();
    if trigger == "dispatch" { g.dispatches += 1; }
    (if ok { 200 } else { 504 }, body)
}

fn handle(mut stream: TcpStream, shared: Shared) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(60)));
    let Some(req) = read_request(&mut stream) else { return };
    let (m, cv) = &*shared;
    let key = (req.method.as_str(), req.path.as_str());
    match key {
        ("OPTIONS", _) => return respond(&mut stream, 204, "text/plain", b""),
        ("GET", "/") | ("GET", "/index.html") => return respond(&mut stream, 200, "text/html; charset=utf-8", INDEX_HTML.as_bytes()),
        ("GET", "/join") | ("GET", "/join.html") => return respond(&mut stream, 200, "text/html; charset=utf-8", JOIN_HTML.as_bytes()),
        ("GET", "/bg_worker.js") => return respond(&mut stream, 200, "application/javascript", BG_WORKER_JS.as_bytes()),
        ("GET", "/worker.wasm") => return respond(&mut stream, 200, "application/wasm", WORKER_WASM),
        ("GET", "/health") => {
            let g = m.lock().unwrap();
            let parts = g.participants();
            return json(&mut stream, 200, format!("{{\"ok\":true,\"product\":\"Max Cloud Bots\",\"live_nodes\":{},\"live_cloud_bots\":{},\"tick\":{},\"total_errors\":{}}}", parts.len(), g.total_bots(&parts), g.tick, g.total_errors));
        }
        ("GET", "/api/status") | ("GET", "/api/nodes") => {
            let g = m.lock().unwrap();
            return json(&mut stream, 200, g.status_json());
        }
        ("GET", "/api/result") => {
            let g = m.lock().unwrap();
            return json(&mut stream, 200, g.result_json());
        }
        ("GET", "/api/history") => {
            let g = m.lock().unwrap();
            return json(&mut stream, 200, format!("[{}]", g.history.join(",")));
        }
        ("POST", "/api/join") => {
            let body = String::from_utf8_lossy(&req.body).to_string();
            let mut g = m.lock().unwrap();
            let id = g.next_id;
            g.next_id += 1;
            let bots: u64 = jnum(&body, "bots").unwrap_or(0);
            g.nodes.push(Node {
                id, name: jfield(&body, "name").unwrap_or_else(|| format!("node-{}", id)), kind: jfield(&body, "kind").unwrap_or_else(|| "native".into()),
                os: jfield(&body, "os").unwrap_or_default(), bots, ram_bytes: bots * BYTES_PER_BOT as u64, rss: jnum(&body, "rss").unwrap_or(0),
                local: false, start: 0, last_seen: Instant::now(), joined_ms: now_ms(), east: None, west: None, west_from: 0, report: None,
                inspect_req: None, inspect_res: None, ticks_done: 0, left: false,
            });
            println!("[{}] node {} joined: {} bots ({})", now_ms(), id, bots, jfield(&body, "name").unwrap_or_default());
            return json(&mut stream, 200, format!("{{\"ok\":true,\"id\":{},\"bytes_per_bot\":{}}}", id, BYTES_PER_BOT));
        }
        ("POST, GET", _) => {}
        _ => {}
    }
    match key {
        ("GET", "/api/cmd") => {
            let Some(id) = q_u64(&req.query, "id") else { return json(&mut stream, 400, "{\"error\":\"id required\"}".into()) };
            let deadline = Instant::now() + Duration::from_millis(1500);
            let mut g = m.lock().unwrap();
            loop {
                let busy_tick = g.busy();
                let cur = g.cur.as_ref().map(|t| (t.tick, t.objective, t.epoch, t.participants.clone(), t.total_bots, t.directive.clone()));
                let shutdown = g.shutdown;
                let Some(n) = g.node_mut(id) else { return json(&mut stream, 404, "{\"error\":\"unknown node\"}".into()) };
                n.last_seen = Instant::now();
                if shutdown { return json(&mut stream, 200, "{\"cmd\":\"stop\"}".into()); }
                if let Some(l) = n.inspect_req.take() {
                    return json(&mut stream, 200, format!("{{\"cmd\":\"inspect\",\"local\":{}}}", l));
                }
                if busy_tick {
                    if let Some((tick, objective, epoch, parts, total, directive)) = cur {
                        if parts.contains(&id) && n.report.is_none() && n.east.is_none() {
                            return json(&mut stream, 200, format!("{{\"cmd\":\"tick\",\"tick\":{},\"objective\":\"{}\",\"epoch\":{},\"start\":{},\"total\":{},\"directive\":\"{}\"}}", tick, objective, epoch, n.start, total, jesc(&directive)));
                        }
                    }
                }
                let now = Instant::now();
                if now >= deadline { return json(&mut stream, 200, "{\"cmd\":\"idle\"}".into()); }
                let (ng, _) = cv.wait_timeout(g, deadline - now).unwrap();
                g = ng;
            }
        }
        ("POST", "/api/border") => {
            let (Some(id), Some(tick)) = (q_u64(&req.query, "id"), q_u64(&req.query, "tick")) else { return json(&mut stream, 400, "{\"error\":\"id,tick required\"}".into()) };
            let body = String::from_utf8_lossy(&req.body).to_string();
            let east: u16 = jnum(&body, "east").or_else(|| q_u64(&req.query, "east").map(|v| v as u16)).unwrap_or(0);
            let mut g = m.lock().unwrap();
            let valid = matches!(&g.cur, Some(t) if t.tick == tick && !t.done && t.participants.contains(&id));
            if !valid { return json(&mut stream, 409, "{\"error\":\"stale tick\"}".into()); }
            if let Some(n) = g.node_mut(id) { n.last_seen = Instant::now(); if n.east.is_none() { n.east = Some(east); if let Some(t) = g.cur.as_mut() { t.borders_in += 1; } } }
            g.try_deliver_borders();
            cv.notify_all();
            return json(&mut stream, 200, "{\"ok\":true}".into());
        }
        ("GET", "/api/west") => {
            let (Some(id), Some(tick)) = (q_u64(&req.query, "id"), q_u64(&req.query, "tick")) else { return json(&mut stream, 400, "{\"error\":\"id,tick required\"}".into()) };
            let deadline = Instant::now() + Duration::from_secs(150);
            let mut g = m.lock().unwrap();
            loop {
                if let Some(n) = g.node_mut(id) { n.last_seen = Instant::now(); }
                let stale = !matches!(&g.cur, Some(t) if t.tick == tick);
                if stale { return json(&mut stream, 409, "{\"error\":\"stale tick\"}".into()); }
                if let Some(n) = g.node(id) {
                    if let Some(w) = n.west {
                        return json(&mut stream, 200, format!("{{\"west\":{},\"from_node\":{}}}", w, n.west_from));
                    }
                }
                let now = Instant::now();
                if now >= deadline { return json(&mut stream, 504, "{\"error\":\"border timeout\"}".into()); }
                let (ng, _) = cv.wait_timeout(g, (deadline - now).min(Duration::from_millis(500))).unwrap();
                g = ng;
            }
        }
        ("POST", "/api/report") => {
            let body = String::from_utf8_lossy(&req.body).to_string();
            let (Some(id), Some(tick)) = (jnum::<u64>(&body, "id"), jnum::<u64>(&body, "tick")) else { return json(&mut stream, 400, "{\"error\":\"id,tick required\"}".into()) };
            let samples = {
                // extract raw samples array content
                match body.find("\"samples\"") {
                    Some(p) => {
                        let rest = &body[p..];
                        match (rest.find('['), rest.find(']')) { (Some(a), Some(b)) if b > a => rest[a + 1..b].to_string(), _ => String::new() }
                    }
                    None => String::new(),
                }
            };
            let rep = Report {
                checksum: jfield(&body, "checksum").and_then(|v| v.parse().ok()).unwrap_or(0),
                votes: jarray_u64(&body, "votes").unwrap_or_default(),
                energy_sum: jnum(&body, "energy_sum").unwrap_or(0),
                errors: jnum(&body, "errors").unwrap_or(0),
                checks: jnum(&body, "checks").unwrap_or(0),
                east: jnum(&body, "east").unwrap_or(0),
                west: jnum(&body, "west").unwrap_or(0),
                compute_ms: jnum(&body, "compute_ms").unwrap_or(0.0),
                rss: jnum(&body, "rss").unwrap_or(0),
                samples,
                border_from: 0,
            };
            let mut g = m.lock().unwrap();
            let valid = matches!(&g.cur, Some(t) if t.tick == tick && !t.done && t.participants.contains(&id));
            if !valid { return json(&mut stream, 409, "{\"error\":\"stale tick\"}".into()); }
            let mut counted = false;
            if let Some(n) = g.node_mut(id) { n.last_seen = Instant::now(); if n.report.is_none() { n.report = Some(rep); counted = true; } }
            if counted { if let Some(t) = g.cur.as_mut() { t.reports_in += 1; } }
            g.try_finish();
            cv.notify_all();
            return json(&mut stream, 200, "{\"ok\":true}".into());
        }
        ("POST", "/api/inspect_result") => {
            let body = String::from_utf8_lossy(&req.body).to_string();
            let Some(id) = q_u64(&req.query, "id") else { return json(&mut stream, 400, "{\"error\":\"id required\"}".into()) };
            let mut g = m.lock().unwrap();
            if let Some(n) = g.node_mut(id) { n.last_seen = Instant::now(); n.inspect_res = Some(body.clone()); }
            cv.notify_all();
            return json(&mut stream, 200, "{\"ok\":true}".into());
        }
        ("POST", "/api/leave") => {
            let body = String::from_utf8_lossy(&req.body).to_string();
            let mut g = m.lock().unwrap();
            if let Some(id) = jnum::<u64>(&body, "id") { if let Some(n) = g.node_mut(id) { n.left = true; } }
            return json(&mut stream, 200, "{\"ok\":true}".into());
        }
        ("POST", "/api/tick") | ("GET", "/api/tick") => {
            return { let (c, b) = run_tick_blocking(&shared, "manual", None); json(&mut stream, c, b) };
        }
        ("POST", "/api/bots/dispatch") => {
            let body = String::from_utf8_lossy(&req.body).to_string();
            let directive = jfield(&body, "directive").unwrap_or_else(|| "dispatch".into());
            let (c, b) = run_tick_blocking(&shared, "dispatch", Some(directive));
            return json(&mut stream, c, b);
        }
        ("POST", "/api/autopilot") | ("GET", "/api/autopilot") => {
            let body = String::from_utf8_lossy(&req.body).to_string();
            let mut g = m.lock().unwrap();
            if let Some(e) = jfield(&body, "enabled") { g.autopilot = e == "true" || e == "1"; }
            else if req.method == "POST" && body.trim().is_empty() { g.autopilot = !g.autopilot; }
            if let Some(i) = jnum::<f64>(&body, "interval_s").or_else(|| jnum::<f64>(&body, "interval_sec")) { g.autopilot_interval = i.max(0.2); }
            if let Some(d) = jfield(&body, "directive") { g.objective = fnv1a64(&d); g.directive = d; }
            cv.notify_all();
            return json(&mut stream, 200, format!("{{\"autopilot\":{},\"interval_s\":{},\"autopilot_ticks\":{},\"tick\":{}}}", g.autopilot, g.autopilot_interval, g.autopilot_ticks, g.tick));
        }
        ("GET", "/api/bots/inspect") => {
            let Some(gid) = q_u64(&req.query, "id") else { return json(&mut stream, 400, "{\"error\":\"id required\"}".into()) };
            // find owner in current layout
            let target;
            {
                let mut g = m.lock().unwrap();
                let start = Instant::now();
                while g.busy() && start.elapsed() < Duration::from_secs(60) {
                    let (ng, _) = cv.wait_timeout(g, Duration::from_millis(100)).unwrap();
                    g = ng;
                }
                if g.layout_sig.is_empty() { g.layout(); }
                let parts = g.participants();
                let mut found = None;
                for id in &parts {
                    if let Some(n) = g.node(*id) {
                        if gid >= n.start && gid < n.start + n.bots { found = Some((*id, (gid - n.start) as usize, n.local, n.name.clone())); }
                    }
                }
                let Some(f) = found else {
                    let total = g.total_bots(&parts);
                    return json(&mut stream, 404, format!("{{\"error\":\"no live bot with id {}\",\"live_cloud_bots\":{}}}", gid, total));
                };
                target = f;
            }
            let (nid, local, is_local, _name) = target;
            if is_local {
                let res = LOCAL_INSPECT.lock().unwrap().as_ref().map(|f| f(local)).unwrap_or(None);
                return match res {
                    Some(s) => json(&mut stream, 200, s),
                    None => json(&mut stream, 500, "{\"error\":\"local inspect failed\"}".into()),
                };
            }
            {
                let mut g = m.lock().unwrap();
                if let Some(n) = g.node_mut(nid) { n.inspect_req = Some(local as u64); n.inspect_res = None; }
                cv.notify_all();
            }
            let deadline = Instant::now() + Duration::from_secs(30);
            let mut g = m.lock().unwrap();
            loop {
                if let Some(n) = g.node_mut(nid) {
                    if let Some(r) = n.inspect_res.take() {
                        // worker returns {"bot":{...}} fields; add node info
                        return json(&mut stream, 200, r.trim().to_string());
                    }
                }
                let now = Instant::now();
                if now >= deadline { return json(&mut stream, 504, "{\"error\":\"inspect timeout\"}".into()); }
                let (ng, _) = cv.wait_timeout(g, deadline - now).unwrap();
                g = ng;
            }
        }
        ("POST", "/api/shutdown") => {
            let mut g = m.lock().unwrap();
            g.shutdown = true;
            cv.notify_all();
            json(&mut stream, 200, "{\"ok\":true,\"shutdown\":true}".into());
            drop(g);
            thread::spawn(|| { thread::sleep(Duration::from_millis(300)); std::process::exit(0); });
            return;
        }
        _ => return json(&mut stream, 404, "{\"error\":\"not found\"}".into()),
    }
}

pub static LOCAL_INSPECT: Mutex<Option<Box<dyn Fn(usize) -> Option<String> + Send>>> = Mutex::new(None);

pub struct CoordCfg {
    pub bind: String,
    pub port: u16,
    pub local_bots: Option<u64>,
    pub reserve_gib: f64,
    pub max_frac: f64,
    pub threads: usize,
    pub name: String,
    pub autopilot: bool,
    pub autopilot_interval: f64,
}

pub fn run_coordinator(cfg: CoordCfg) {
    let listener = TcpListener::bind((cfg.bind.as_str(), cfg.port)).unwrap_or_else(|e| { eprintln!("bind {}:{} failed: {}", cfg.bind, cfg.port, e); std::process::exit(1) });
    let mut coord = Coord {
        nodes: Vec::new(), next_id: 0, epoch: 0, layout_sig: Vec::new(), tick: 0, cur: None, history: Vec::new(), last_result: None,
        directive: "boot".into(), objective: fnv1a64("boot"), autopilot: cfg.autopilot, autopilot_interval: cfg.autopilot_interval,
        autopilot_ticks: 0, inspect_wait: None, shutdown: false, started_ms: now_ms(), total_errors: 0, total_checks: 0, dispatches: 0,
    };
    // built-in local cloud worker
    let local: Option<Arc<Mutex<Swarm>>> = if cfg.local_bots == Some(0) { None } else {
        let (cap, avail) = safe_bot_capacity(cfg.reserve_gib, cfg.max_frac);
        let want = cfg.local_bots.unwrap_or(cap);
        let n = want.min(cap.max(1));
        if want > cap { println!("requested {} local bots exceeds safe capacity {}; using {}", want, cap, n); }
        let t0 = Instant::now();
        match Swarm::alloc(n as usize, cfg.threads) {
            Ok(s) => {
                let rss = rss_bytes();
                println!("local cloud worker: {} live cloud bots, {} bytes bot RAM, RSS {:.1} MiB, init {:.3} s, available before {:.2} GiB, reserve {} GiB",
                    n, s.ram_bytes(), rss as f64 / 1048576.0, t0.elapsed().as_secs_f64(), avail as f64 / (1u64 << 30) as f64, cfg.reserve_gib);
                let id = coord.next_id;
                coord.next_id += 1;
                coord.nodes.push(Node { id, name: cfg.name.clone(), kind: "cloud-local".into(), os: os_name(), bots: n, ram_bytes: s.ram_bytes(), rss,
                    local: true, start: 0, last_seen: Instant::now(), joined_ms: now_ms(), east: None, west: None, west_from: 0, report: None,
                    inspect_req: None, inspect_res: None, ticks_done: 0, left: false });
                Some(Arc::new(Mutex::new(s)))
            }
            Err(e) => { eprintln!("{}", e); None }
        }
    };
    let shared: Shared = Arc::new((Mutex::new(coord), Condvar::new()));

    if let Some(sw) = local.clone() {
        let s2 = shared.clone();
        let lid = 0u64;
        let name = cfg.name.clone();
        let insp = sw.clone();
        let inm = name.clone();
        *LOCAL_INSPECT.lock().unwrap() = Some(Box::new(move |local: usize| {
            let s = insp.lock().unwrap();
            let b = s.get(local)?;
            let tick = LOCAL_TICK.load(std::sync::atomic::Ordering::SeqCst);
            Some(bot_json(s.start + local as u64, lid, &inm, local, &b, tick))
        }));
        thread::spawn(move || local_worker_loop(s2, sw, lid));
    }

    // autopilot loop
    {
        let s2 = shared.clone();
        thread::spawn(move || autopilot_loop(s2));
    }

    println!("Max Cloud Bots coordinator listening on http://{}:{}/  (dashboard /, join /join, health /health)", cfg.bind, cfg.port);
    for stream in listener.incoming() {
        match stream {
            Ok(s) => {
                let sh = shared.clone();
                thread::spawn(move || handle(s, sh));
            }
            Err(_) => {}
        }
        let g = shared.0.lock().unwrap();
        if g.shutdown { break; }
    }
}

pub static LOCAL_TICK: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn local_worker_loop(shared: Shared, sw: Arc<Mutex<Swarm>>, lid: u64) {
    let (m, cv) = &*shared;
    let mut last_done = 0u64;
    loop {
        let job;
        {
            let mut g = m.lock().unwrap();
            loop {
                if g.shutdown { return; }
                if let Some(t) = g.cur.as_ref() {
                    if !t.done && t.tick != last_done && t.participants.contains(&lid) {
                        job = (t.tick, t.objective, t.epoch, t.total_bots, g.node(lid).map(|n| n.start).unwrap_or(0));
                        break;
                    }
                }
                let (ng, _) = cv.wait_timeout(g, Duration::from_millis(500)).unwrap();
                g = ng;
            }
        }
        let (tick, objective, epoch, total, start) = job;
        last_done = tick;
        let t0 = Instant::now();
        let mut s = sw.lock().unwrap();
        s.reinit(start, total, epoch);
        let east = s.east_border();
        s.east = east;
        {
            let mut g = m.lock().unwrap();
            if let Some(n) = g.node_mut(lid) { if n.east.is_none() { n.east = Some(east); if let Some(t) = g.cur.as_mut() { t.borders_in += 1; } } }
            g.try_deliver_borders();
            cv.notify_all();
        }
        let west;
        let from;
        {
            let mut g = m.lock().unwrap();
            loop {
                if let Some(w) = g.node(lid).and_then(|n| n.west) { west = w; from = g.node(lid).map(|n| n.west_from).unwrap_or(0); break; }
                if !matches!(&g.cur, Some(t) if t.tick == tick && !t.done) { west = 0; from = 0; break; }
                let (ng, _) = cv.wait_timeout(g, Duration::from_millis(500)).unwrap();
                g = ng;
            }
        }
        let berr = s.deliver_inbox(west);
        let mut st = s.step_and_verify(objective, tick);
        st.errors += berr;
        st.checks += s.n() as u64;
        LOCAL_TICK.store(tick, std::sync::atomic::Ordering::SeqCst);
        let compute_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let n = s.n();
        let name = { m.lock().unwrap().node(lid).map(|x| x.name.clone()).unwrap_or_default() };
        let mut samples = Vec::new();
        for l in [0usize, n / 2, n.saturating_sub(1)] {
            if let Some(b) = s.get(l) { samples.push(bot_json(start + l as u64, lid, &name, l, &b, tick)); }
        }
        let votes = st.votes_flat_pub();
        drop(s);
        let rep = Report { checksum: st.checksum, votes, energy_sum: st.energy_sum, errors: st.errors, checks: st.checks, east, west, compute_ms,
            rss: rss_bytes(), samples: samples.join(","), border_from: from };
        let mut g = m.lock().unwrap();
        let valid = matches!(&g.cur, Some(t) if t.tick == tick && !t.done);
        if valid {
            let mut counted = false;
            if let Some(nd) = g.node_mut(lid) { if nd.report.is_none() { nd.report = Some(rep); counted = true; } }
            if counted { if let Some(t) = g.cur.as_mut() { t.reports_in += 1; } }
            g.try_finish();
        }
        cv.notify_all();
    }
}

fn autopilot_loop(shared: Shared) {
    let (m, cv) = &*shared;
    loop {
        let interval;
        {
            let mut g = m.lock().unwrap();
            while !g.autopilot && !g.shutdown {
                g = cv.wait(g).unwrap();
            }
            if g.shutdown { return; }
            interval = g.autopilot_interval;
        }
        thread::sleep(Duration::from_secs_f64(interval));
        let go = {
            let g = m.lock().unwrap();
            g.autopilot && !g.busy() && !g.participants().is_empty()
        };
        if go {
            let (_, body) = run_tick_blocking(&shared, "autopilot", None);
            let brief: String = body.chars().take(160).collect();
            println!("[autopilot] {}", brief);
        }
    }
}
