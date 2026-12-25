// Native federated worker: outbound HTTP/HTTPS to the coordinator (cloud replicas, Windows, Mac, Linux, VPS).
use crate::core::*;
use crate::http::*;
use std::time::{Duration, Instant};

pub struct WorkerCfg {
    pub coordinator: String,
    pub name: String,
    pub kind: String,
    pub bots: Option<u64>,
    pub mem_gib: Option<f64>,
    pub reserve_gib: f64,
    pub max_frac: f64,
    pub threads: usize,
    pub exit_after_ticks: Option<u64>,
}

fn samples_json(s: &Swarm, id: u64, name: &str, tick: u64) -> String {
    let n = s.n();
    let mut out = Vec::new();
    for l in [0usize, n / 2, n.saturating_sub(1)] {
        if let Some(b) = s.get(l) { out.push(bot_json(s.start + l as u64, id, name, l, &b, tick)); }
    }
    out.join(",")
}

pub fn run_worker(cfg: WorkerCfg) {
    let url = parse_url(&cfg.coordinator);
    let (cap, avail) = safe_bot_capacity(cfg.reserve_gib, cfg.max_frac);
    // verification replay uses a temporary copy of 1/threads of the span; keep it inside the budget
    let scratch_factor = 1.0; // replay verification keeps only each bot's pre-step record (O(1) scratch)
    let safe = (cap as f64 / scratch_factor) as u64;
    let want = if let Some(b) = cfg.bots { b }
        else if let Some(g) = cfg.mem_gib { ((g * (1u64 << 30) as f64) as u64) / BYTES_PER_BOT as u64 }
        else { safe };
    let n = want.min(safe.max(1));
    if want > safe {
        println!("requested {} bots exceeds safe capacity {} (available {:.2} GiB, reserve {} GiB); using {}", want, safe, avail as f64 / (1u64 << 30) as f64, cfg.reserve_gib, n);
    }
    let t0 = Instant::now();
    let mut swarm = match Swarm::alloc(n as usize, cfg.threads) {
        Ok(s) => s,
        Err(e) => { eprintln!("{}", e); std::process::exit(1); }
    };
    let rss = rss_bytes();
    println!("worker {}: {} live cloud bots, {:.1} MiB bot RAM, RSS {:.1} MiB ({:.2} bytes RSS/bot), init {:.3} s",
        cfg.name, n, swarm.ram_bytes() as f64 / 1048576.0, rss as f64 / 1048576.0, rss as f64 / n.max(1) as f64, t0.elapsed().as_secs_f64());
    let join = format!("{{\"name\":\"{}\",\"kind\":\"{}\",\"os\":\"{}\",\"bots\":{},\"rss\":{}}}", jesc(&cfg.name), jesc(&cfg.kind), os_name(), n, rss);
    let id: u64 = loop {
        match http_request(&url, "POST", "/api/join", join.as_bytes(), "application/json") {
            Ok((200, b)) => {
                let s = String::from_utf8_lossy(&b).to_string();
                if let Some(id) = jnum::<u64>(&s, "id") { break id; }
            }
            Ok((c, b)) => eprintln!("join failed: {} {}", c, String::from_utf8_lossy(&b)),
            Err(e) => eprintln!("join error: {} (retrying)", e),
        }
        std::thread::sleep(Duration::from_secs(2));
    };
    println!("joined coordinator {} as node {}", cfg.coordinator, id);
    let mut done = 0u64;
    let mut last_tick = 0u64;
    loop {
        let cmd = match http_request(&url, "GET", &format!("/api/cmd?id={}", id), &[], "") {
            Ok((200, b)) => String::from_utf8_lossy(&b).to_string(),
            Ok((404, _)) => { eprintln!("coordinator forgot this node; rejoining"); std::process::exit(2); }
            Ok((c, _)) => { eprintln!("cmd status {}", c); std::thread::sleep(Duration::from_secs(1)); continue; }
            Err(e) => { eprintln!("cmd error: {}", e); std::thread::sleep(Duration::from_secs(2)); continue; }
        };
        match jfield(&cmd, "cmd").as_deref() {
            Some("stop") => { println!("stop received"); break; }
            Some("inspect") => {
                let local = jnum::<usize>(&cmd, "local").unwrap_or(0);
                if let Some(b) = swarm.get(local) {
                    let body = bot_json(swarm.start + local as u64, id, &cfg.name, local, &b, last_tick);
                    let _ = http_request(&url, "POST", &format!("/api/inspect_result?id={}", id), body.as_bytes(), "application/json");
                }
            }
            Some("tick") => {
                let tick = jnum::<u64>(&cmd, "tick").unwrap_or(0);
                let objective = jfield(&cmd, "objective").and_then(|v| v.parse::<u64>().ok()).unwrap_or(0);
                let epoch = jnum::<u64>(&cmd, "epoch").unwrap_or(0);
                let start = jnum::<u64>(&cmd, "start").unwrap_or(0);
                let total = jnum::<u64>(&cmd, "total").unwrap_or(n);
                let t0 = Instant::now();
                swarm.reinit(start, total, epoch);
                let east = swarm.east_border();
                swarm.east = east;
                let _ = http_request(&url, "POST", &format!("/api/border?id={}&tick={}", id, tick), format!("{{\"east\":{}}}", east).as_bytes(), "application/json");
                let west: u16 = match http_request(&url, "GET", &format!("/api/west?id={}&tick={}", id, tick), &[], "") {
                    Ok((200, b)) => jnum::<u16>(&String::from_utf8_lossy(&b), "west").unwrap_or(0),
                    Ok((c, b)) => { eprintln!("west status {} {}", c, String::from_utf8_lossy(&b)); continue; }
                    Err(e) => { eprintln!("west error {}", e); continue; }
                };
                let berr = swarm.deliver_inbox(west);
                let mut st = swarm.step_and_verify(objective, tick);
                st.errors += berr;
                st.checks += swarm.n() as u64;
                last_tick = tick;
                let compute_ms = t0.elapsed().as_secs_f64() * 1000.0;
                let votes = st.votes_flat_pub().iter().map(|v| v.to_string()).collect::<Vec<_>>().join(",");
                let rep = format!("{{\"id\":{},\"tick\":{},\"checksum\":\"{}\",\"votes\":[{}],\"energy_sum\":{},\"errors\":{},\"checks\":{},\"east\":{},\"west\":{},\"compute_ms\":{:.3},\"rss\":{},\"samples\":[{}]}}",
                    id, tick, st.checksum, votes, st.energy_sum, st.errors, st.checks, east, west, compute_ms, rss_bytes(), samples_json(&swarm, id, &cfg.name, tick));
                let _ = http_request(&url, "POST", "/api/report", rep.as_bytes(), "application/json");
                done += 1;
                println!("tick {} node {}: bots {} east {} west {} checksum {} errors {} checks {} {:.1} ms", tick, id, swarm.n(), east, west, st.checksum, st.errors, st.checks, compute_ms);
                if let Some(x) = cfg.exit_after_ticks { if done >= x { break; } }
            }
            _ => {}
        }
    }
    let _ = http_request(&url, "POST", "/api/leave", format!("{{\"id\":{}}}", id).as_bytes(), "application/json");
}
