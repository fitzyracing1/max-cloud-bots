// Max Cloud Bots - zero-dependency federated cloud bot swarm engine.
//
// usage:
//   max_cloud_bots coordinator [--port P (or $PORT)] [--bind 0.0.0.0] [--bots N|auto] [--no-local-worker]
//                              [--reserve-gib G] [--max-frac F] [--threads T] [--name N] [--autopilot] [--autopilot-interval S]
//   max_cloud_bots worker --coordinator http(s)://host:port [--name N] [--kind cloud|native|windows|mac]
//                         [--bots N | --mem-gib G | auto] [--reserve-gib G] [--max-frac F] [--threads T] [--exit-after-ticks N]
//   max_cloud_bots bench [--bots N|auto] [--reserve-gib G] [--max-frac F] [--ticks N] [--threads T] [--directive D]
mod core;
mod http;
mod coord;
mod worker;

use core::*;
use std::env;
use std::time::Instant;

fn arg_val(args: &[String], key: &str) -> Option<String> {
    args.iter().position(|a| a == key).and_then(|i| args.get(i + 1).cloned())
        .or_else(|| args.iter().find_map(|a| a.strip_prefix(&format!("{}=", key)).map(|v| v.to_string())))
}
fn has_flag(args: &[String], key: &str) -> bool { args.iter().any(|a| a == key) }

fn threads_default(args: &[String]) -> usize {
    arg_val(args, "--threads").and_then(|v| v.parse().ok()).unwrap_or_else(|| std::thread::available_parallelism().map(|n| n.get()).unwrap_or(1))
}

fn usage() {
    println!("Max Cloud Bots {} - federated cloud bot swarm engine, {} bytes per live cloud bot", env!("CARGO_PKG_VERSION"), BYTES_PER_BOT);
    println!("  max_cloud_bots coordinator [--port P|$PORT] [--bind 0.0.0.0] [--bots N|auto] [--no-local-worker] [--reserve-gib G] [--max-frac F] [--threads T] [--name N] [--autopilot] [--autopilot-interval S]");
    println!("  max_cloud_bots worker --coordinator http(s)://host:port [--name N] [--kind K] [--bots N|--mem-gib G] [--reserve-gib G] [--threads T]");
    println!("  max_cloud_bots bench [--bots N|auto] [--reserve-gib G] [--max-frac F] [--ticks N] [--threads T] [--directive D]");
    println!("  max_cloud_bots layout");
}

fn bench(args: &[String]) {
    let reserve: f64 = arg_val(args, "--reserve-gib").and_then(|v| v.parse().ok()).unwrap_or(1.0);
    let max_frac: f64 = arg_val(args, "--max-frac").and_then(|v| v.parse().ok()).unwrap_or(0.9);
    let ticks: u64 = arg_val(args, "--ticks").and_then(|v| v.parse().ok()).unwrap_or(5);
    let threads = threads_default(args);
    let directive = arg_val(args, "--directive").unwrap_or_else(|| "max cloud bots benchmark".into());
    let objective = fnv1a64(&directive);
    let (cap, avail) = safe_bot_capacity(reserve, max_frac);
    let scratch_factor = 1.0; // replay verification keeps only each bot's pre-step record (O(1) scratch)
    let safe = (cap as f64 / scratch_factor) as u64;
    let req = arg_val(args, "--bots").filter(|v| v != "auto").and_then(|v| parse_count(&v));
    let n = req.map(|r| r.min(safe)).unwrap_or(safe);
    println!("Max Cloud Bots bench on {} ({} threads)", os_name(), threads);
    println!("physical RAM total {:.2} GiB, available {:.2} GiB, reserve {:.2} GiB, max-frac {:.2}", mem_total_bytes() as f64 / (1u64 << 30) as f64, avail as f64 / (1u64 << 30) as f64, reserve, max_frac);
    println!("bytes per bot (struct size) = {}", std::mem::size_of::<Bot>());
    println!("safe capacity {} live cloud bots (scratch for full replay verification accounted: factor {:.3})", safe, scratch_factor);
    if let Some(r) = req { if r > safe { println!("requested {} exceeds safe capacity; using {}", r, n); } }
    let rss0 = rss_bytes();
    let t0 = Instant::now();
    let mut s = match Swarm::alloc(n as usize, threads) { Ok(s) => s, Err(e) => { eprintln!("{}", e); std::process::exit(1) } };
    let init_s = t0.elapsed().as_secs_f64();
    let rss1 = rss_bytes();
    let bot_rss = rss1.saturating_sub(rss0);
    println!("allocated {} live cloud bots = {} bytes ({:.2} MiB, {:.3} GiB) in {:.3} s", n, s.ram_bytes(), s.ram_bytes() as f64 / 1048576.0, s.ram_bytes() as f64 / (1u64 << 30) as f64, init_s);
    println!("RSS before {:.1} MiB, RSS after init {:.1} MiB, bot RSS {:.1} MiB => {:.3} RSS bytes/bot", rss0 as f64 / 1048576.0, rss1 as f64 / 1048576.0, bot_rss as f64 / 1048576.0, bot_rss as f64 / n.max(1) as f64);
    // verify deterministic initialization of every bot
    let t = Instant::now();
    let mut init_errors = 0u64;
    for (i, b) in s.bots.iter().enumerate() { if *b != init_bot(i as u64) { init_errors += 1; } }
    println!("initialization check: {} bots verified against deterministic seed, {} errors ({:.3} s)", n, init_errors, t.elapsed().as_secs_f64());
    let mut total_errors = init_errors;
    let mut total_checks = n;
    let mut tick_times = Vec::new();
    let mut last = 0u64;
    for t in 1..=ticks {
        let t0 = Instant::now();
        let st = s.local_tick(objective, t);
        let dt = t0.elapsed().as_secs_f64();
        tick_times.push(dt);
        total_errors += st.errors;
        total_checks += st.checks;
        last = st.checksum;
        let totals = decision_totals(&st.votes);
        println!("tick {}: {:.3} s, {:.0} bots/s, checksum {}, errors {}, checks {}, decision {}, avg energy {:.2}, RSS {:.1} MiB",
            t, dt, n as f64 / dt, st.checksum, st.errors, st.checks, DECISION_NAMES[plurality(&totals)], st.energy_sum as f64 / n.max(1) as f64, rss_bytes() as f64 / 1048576.0);
    }
    let avg = tick_times.iter().sum::<f64>() / tick_times.len().max(1) as f64;
    let best = tick_times.iter().cloned().fold(f64::MAX, f64::min);
    println!("summary: live_cloud_bots={} bytes_per_bot={} bot_ram_bytes={} rss_after_init_bytes={} peak_rss_bytes={} rss_bytes_per_bot={:.3} init_s={:.3} avg_tick_s={:.3} best_tick_s={:.3} ticks_per_s={:.3} bots_per_s={:.0} best_bots_per_s={:.0} total_checks={} total_errors={} final_checksum={} proof_hash={}",
        n, BYTES_PER_BOT, s.ram_bytes(), rss1, peak_rss_bytes(), bot_rss as f64 / n.max(1) as f64, init_s, avg, best, 1.0 / avg, n as f64 / avg, n as f64 / best, total_checks, total_errors, last,
        splitmix(last ^ objective ^ ticks));
    println!("available after run: {:.2} GiB", mem_available_bytes() as f64 / (1u64 << 30) as f64);
    if total_errors != 0 { std::process::exit(3); }
}

fn main() {
    let args: Vec<String> = env::args().collect();
    let mode = args.get(1).map(|s| s.as_str()).unwrap_or("help");
    match mode {
        "coordinator" | "serve" => {
            let port: u16 = arg_val(&args, "--port").and_then(|v| v.parse().ok())
                .or_else(|| env::var("PORT").ok().and_then(|v| v.parse().ok())).unwrap_or(7800);
            let local_bots = if has_flag(&args, "--no-local-worker") { Some(0) } else { arg_val(&args, "--bots").filter(|v| v != "auto").and_then(|v| parse_count(&v)) };
            let cfg = coord::CoordCfg {
                bind: arg_val(&args, "--bind").unwrap_or_else(|| "0.0.0.0".into()),
                port,
                local_bots,
                reserve_gib: arg_val(&args, "--reserve-gib").and_then(|v| v.parse().ok()).unwrap_or(1.0),
                max_frac: arg_val(&args, "--max-frac").and_then(|v| v.parse().ok()).unwrap_or(0.8),
                threads: threads_default(&args),
                name: arg_val(&args, "--name").unwrap_or_else(|| "cloud-coordinator-local".into()),
                autopilot: has_flag(&args, "--autopilot"),
                autopilot_interval: arg_val(&args, "--autopilot-interval").and_then(|v| v.parse().ok()).unwrap_or(30.0),
            };
            coord::run_coordinator(cfg);
        }
        "worker" => {
            let Some(c) = arg_val(&args, "--coordinator") else { eprintln!("--coordinator URL required"); std::process::exit(1) };
            let cfg = worker::WorkerCfg {
                coordinator: c,
                name: arg_val(&args, "--name").unwrap_or_else(|| format!("worker-{}", std::process::id())),
                kind: arg_val(&args, "--kind").unwrap_or_else(|| "native".into()),
                bots: arg_val(&args, "--bots").filter(|v| v != "auto").and_then(|v| parse_count(&v)),
                mem_gib: arg_val(&args, "--mem-gib").and_then(|v| v.parse().ok()),
                reserve_gib: arg_val(&args, "--reserve-gib").and_then(|v| v.parse().ok()).unwrap_or(1.0),
                max_frac: arg_val(&args, "--max-frac").and_then(|v| v.parse().ok()).unwrap_or(0.8),
                threads: threads_default(&args),
                exit_after_ticks: arg_val(&args, "--exit-after-ticks").and_then(|v| v.parse().ok()),
            };
            worker::run_worker(cfg);
        }
        "bench" => bench(&args),
        "layout" => {
            println!("Bot record: state u16 @0 | memory u16 @2 | inbox u16 @4 | role u8 @6 | energy u8 @7 = {} bytes", std::mem::size_of::<Bot>());
            println!("live cloud bots per GiB = {}", (1u64 << 30) / BYTES_PER_BOT as u64);
            println!("roles: {}", ROLE_NAMES.join(", "));
            println!("decisions: {}", DECISION_NAMES.join(", "));
        }
        _ => usage(),
    }
}
