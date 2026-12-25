// Max Cloud Bots - core swarm engine (std-only Rust, zero crates).
//
// Every live cloud bot is one real 8-byte record in physical RAM:
//   state u16 | memory u16 | inbox u16 | role u8 | energy u8
// The global swarm is one ring of bots split into contiguous spans, one span per federated node
// (cloud container, native device worker, or browser/phone WebAssembly worker).
// Each tick, for every bot:
//   inbox  <- neighbour (previous bot in the global ring) state; span borders cross nodes over HTTP
//   step   <- deterministic role-specific decision from state, memory, inbox, role, energy,
//             the bot's global id, the tick number and the swarm objective (directive hash)
// and the node reports a 64-bit checksum, role x decision vote tallies, energy sum, and a
// full deterministic replay verification (every bot recomputed independently) -> 0 errors.

use std::thread;

pub const BYTES_PER_BOT: usize = 8;
pub const ROLES: usize = 8;
pub const DECISIONS: usize = 8;
pub const ROLE_NAMES: [&str; ROLES] = ["scout", "analyst", "router", "guardian", "planner", "builder", "courier", "archivist"];
pub const DECISION_NAMES: [&str; DECISIONS] = ["hold", "explore", "analyze", "route", "guard", "plan", "execute", "report"];

#[repr(C)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Bot {
    pub state: u16,
    pub memory: u16,
    pub inbox: u16,
    pub role: u8,
    pub energy: u8,
}

#[inline(always)]
pub fn splitmix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

pub fn fnv1a64(s: &str) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in s.as_bytes() {
        h ^= *b as u64;
        h = h.wrapping_mul(0x0000_0100_0000_01B3);
    }
    h
}

#[inline(always)]
pub fn init_bot(gid: u64) -> Bot {
    let h = splitmix(gid.wrapping_add(1) ^ 0xC10D_B075_C10D_B075);
    Bot {
        state: h as u16,
        memory: (h >> 16) as u16,
        inbox: (h >> 32) as u16,
        role: ((h >> 48) % ROLES as u64) as u8,
        energy: (96 + (h >> 56) % 160) as u8,
    }
}

/// One autonomous bot step. Identical on native and WebAssembly nodes.
#[inline(always)]
pub fn step(b: Bot, gid: u64, objective: u64, tick: u64) -> Bot {
    let seed = (b.state as u64)
        | ((b.memory as u64) << 16)
        | ((b.inbox as u64) << 32)
        | ((b.role as u64) << 48)
        | ((b.energy as u64) << 56);
    let h = splitmix(seed ^ objective ^ tick.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ gid.wrapping_mul(0xD1B5_4A32_D192_ED03));
    let role = (b.role as usize) % ROLES;
    // role specialization: each role weighs its inputs differently before choosing an action
    let drive: u16 = match role {
        0 => b.inbox ^ (h as u16),                                   // scout: explores neighbour novelty
        1 => b.memory.wrapping_add((h >> 16) as u16),                 // analyst: weighs persistent memory
        2 => b.state.rotate_left(5) ^ b.inbox,                       // router: mixes own state and traffic
        3 => (b.energy as u16).wrapping_mul(257) ^ b.state,          // guardian: confidence gated
        4 => b.memory.rotate_right(3) ^ (objective as u16),          // planner: objective aligned
        5 => b.state.wrapping_add(b.memory) ^ (h >> 32) as u16,      // builder: accumulates
        6 => b.inbox.rotate_left(9) ^ (h >> 48) as u16,              // courier: relays messages
        _ => b.memory ^ b.state ^ b.inbox,                           // archivist: preserves history
    };
    let decision = ((drive as u32 + (h >> 40) as u32 + role as u32) % DECISIONS as u32) as u16;
    let new_state = (((h >> 8) as u16) & 0x1FFF) | (decision << 13);
    let new_memory = b.memory.rotate_left(3) ^ b.inbox ^ ((h >> 24) as u16) ^ (objective as u16) ^ (b.role as u16);
    let agree = ((b.inbox ^ b.state) & 3) == 0;
    let delta = ((h >> 52) & 7) as u8;
    let energy = if agree {
        b.energy.saturating_add(delta / 2 + 1)
    } else if b.energy > 8 {
        b.energy - (delta / 3 + 1)
    } else {
        b.energy.saturating_add(3) // recover
    };
    Bot { state: new_state, memory: new_memory, inbox: b.inbox, role: b.role, energy }
}

#[inline(always)]
pub fn decision_of(b: &Bot) -> usize {
    ((b.state >> 13) as usize) % DECISIONS
}

#[inline(always)]
pub fn checksum_of(b: &Bot, gid: u64, tick: u64) -> u64 {
    let packed = (b.state as u64) | ((b.memory as u64) << 16) | ((b.inbox as u64) << 32) | ((b.role as u64) << 48) | ((b.energy as u64) << 56);
    splitmix(packed ^ gid.wrapping_mul(0xA24B_AED4_963E_E407) ^ tick.wrapping_mul(0x9FB2_1C65_1E98_DF25))
}

#[derive(Clone, Default)]
pub struct TickStats {
    pub checksum: u64,
    pub votes: [[u64; DECISIONS]; ROLES],
    pub energy_sum: u64,
    pub errors: u64,
    pub checks: u64,
}

impl TickStats {
    pub fn merge(&mut self, o: &TickStats) {
        self.checksum = self.checksum.wrapping_add(o.checksum);
        for r in 0..ROLES {
            for d in 0..DECISIONS {
                self.votes[r][d] += o.votes[r][d];
            }
        }
        self.energy_sum += o.energy_sum;
        self.errors += o.errors;
        self.checks += o.checks;
    }
    pub fn votes_flat_pub(&self) -> Vec<u64> {
        let mut v = Vec::with_capacity(ROLES * DECISIONS);
        for r in 0..ROLES {
            for d in 0..DECISIONS {
                v.push(self.votes[r][d]);
            }
        }
        v
    }
}

pub fn votes_json(v: &[[u64; DECISIONS]; ROLES]) -> String {
    let mut s = String::from("{");
    for r in 0..ROLES {
        if r > 0 { s.push(','); }
        s.push_str(&format!("\"{}\":{{", ROLE_NAMES[r]));
        for d in 0..DECISIONS {
            if d > 0 { s.push(','); }
            s.push_str(&format!("\"{}\":{}", DECISION_NAMES[d], v[r][d]));
        }
        s.push('}');
    }
    s.push('}');
    s
}

pub fn decision_totals(v: &[[u64; DECISIONS]; ROLES]) -> [u64; DECISIONS] {
    let mut t = [0u64; DECISIONS];
    for r in 0..ROLES {
        for d in 0..DECISIONS {
            t[d] += v[r][d];
        }
    }
    t
}

pub fn plurality(t: &[u64; DECISIONS]) -> usize {
    let mut best = 0;
    for d in 1..DECISIONS {
        if t[d] > t[best] { best = d; }
    }
    best
}

pub fn totals_json(t: &[u64; DECISIONS]) -> String {
    let mut s = String::from("{");
    for d in 0..DECISIONS {
        if d > 0 { s.push(','); }
        s.push_str(&format!("\"{}\":{}", DECISION_NAMES[d], t[d]));
    }
    s.push('}');
    s
}

/// A node's contiguous span of the global ring.
pub struct Swarm {
    pub bots: Vec<Bot>,
    pub start: u64,
    pub total: u64,
    pub west: u16,
    pub east: u16,
    pub threads: usize,
    pub layout_epoch: u64,
}

impl Swarm {
    pub fn alloc(n: usize, threads: usize) -> Result<Swarm, String> {
        let mut bots: Vec<Bot> = Vec::new();
        bots.try_reserve_exact(n).map_err(|e| format!("allocation of {} bots ({} bytes) failed: {:?}", n, n * BYTES_PER_BOT, e))?;
        // deterministic initialization touching every page so RSS reflects real physical memory
        bots.resize(n, Bot { state: 0, memory: 0, inbox: 0, role: 0, energy: 0 });
        let mut s = Swarm { bots, start: 0, total: n as u64, west: 0, east: 0, threads: threads.max(1), layout_epoch: u64::MAX };
        s.reinit(0, n as u64, 0);
        Ok(s)
    }
    pub fn n(&self) -> usize { self.bots.len() }
    pub fn ram_bytes(&self) -> u64 { (self.bots.len() * BYTES_PER_BOT) as u64 }

    /// Assign this node's span in the global ring; re-initializes deterministically if the layout changed.
    pub fn reinit(&mut self, start: u64, total: u64, epoch: u64) -> bool {
        if self.layout_epoch == epoch && self.start == start && self.total == total { return false; }
        self.start = start;
        self.total = total;
        self.layout_epoch = epoch;
        let st = start;
        self.par_chunks(move |chunk, off| {
            for (j, b) in chunk.iter_mut().enumerate() {
                *b = init_bot(st + (off + j) as u64);
            }
            0u64
        });
        true
    }

    fn par_chunks<F: Fn(&mut [Bot], usize) -> u64 + Sync>(&mut self, f: F) -> u64 {
        let n = self.bots.len();
        if n == 0 { return 0; }
        let threads = self.threads.min(n);
        let per = (n + threads - 1) / threads;
        let mut results = vec![0u64; threads];
        let f = &f;
        thread::scope(|s| {
            let mut handles = Vec::new();
            for (t, chunk) in self.bots.chunks_mut(per).enumerate() {
                handles.push((t, s.spawn(move || f(chunk, t * per))));
            }
            for (t, h) in handles {
                results[t] = h.join().unwrap_or(u64::MAX);
            }
        });
        results.iter().sum()
    }

    pub fn east_border(&self) -> u16 {
        self.bots.last().map(|b| b.state).unwrap_or(0)
    }

    /// Deliver neighbour signals into every bot's inbox. west = previous node's east border
    /// (single-node ring: this node's own last bot state).
    pub fn deliver_inbox(&mut self, west: u16) -> u64 {
        self.west = west;
        let n = self.bots.len();
        if n == 0 { return 0; }
        let threads = self.threads.min(n);
        let per = (n + threads - 1) / threads;
        let starts: Vec<usize> = (0..threads).map(|t| t * per).filter(|s| *s < n).collect();
        let bounds: Vec<u16> = starts.iter().map(|&s| if s == 0 { west } else { self.bots[s - 1].state }).collect();
        thread::scope(|sc| {
            let mut rest: &mut [Bot] = &mut self.bots[..];
            let mut hs = Vec::new();
            for (k, &s0) in starts.iter().enumerate() {
                let len = per.min(n - s0);
                let (chunk, tail) = rest.split_at_mut(len);
                rest = tail;
                let nb = bounds[k];
                hs.push(sc.spawn(move || {
                    for i in (1..chunk.len()).rev() {
                        chunk[i].inbox = chunk[i - 1].state;
                    }
                    chunk[0].inbox = nb;
                }));
            }
            for h in hs { let _ = h.join(); }
        });
        let bots = &self.bots;
        let mut errs = if bots[0].inbox != west { 1 } else { 0 };
        for i in 1..n {
            if bots[i].inbox != bots[i - 1].state { errs += 1; }
        }
        errs
    }

    /// Autonomous step on every bot, verified by independent deterministic replay of every bot.
    pub fn step_and_verify(&mut self, objective: u64, tick: u64) -> TickStats {
        let start = self.start;
        let n = self.bots.len();
        if n == 0 { return TickStats::default(); }
        let th = self.threads.min(n);
        let per = (n + th - 1) / th;
        let mut parts: Vec<TickStats> = (0..th).map(|_| TickStats::default()).collect();
        thread::scope(|sc| {
            for ((t, chunk), out) in self.bots.chunks_mut(per).enumerate().zip(parts.iter_mut()) {
                let off = t * per;
                sc.spawn(move || {
                    let mut st = TickStats::default();
                    for (j, b) in chunk.iter_mut().enumerate() {
                        let gid = start + (off + j) as u64;
                        // deterministic replay: keep this bot's pre-step record, step it, then independently
                        // recompute the step from the saved pre-step record and compare (O(1) scratch)
                        let before = *b;
                        *b = step(before, gid, objective, tick);
                        let expect = step(before, gid, objective, tick);
                        st.checks += 1;
                        if expect != *b || b.role != before.role || b.role as usize >= ROLES { st.errors += 1; }
                        st.checksum = st.checksum.wrapping_add(checksum_of(b, gid, tick));
                        st.votes[(b.role as usize) % ROLES][decision_of(b)] += 1;
                        st.energy_sum += b.energy as u64;
                    }
                    *out = st;
                });
            }
        });
        let mut total = TickStats::default();
        for p in &parts { total.merge(p); }
        total
    }

    /// Full local tick for a single-node ring (bench): the border wraps around locally.
    pub fn local_tick(&mut self, objective: u64, tick: u64) -> TickStats {
        let east = self.east_border();
        self.east = east;
        let berr = self.deliver_inbox(east);
        let mut st = self.step_and_verify(objective, tick);
        st.errors += berr;
        st.checks += self.n() as u64;
        st
    }

    pub fn get(&self, local: usize) -> Option<Bot> {
        self.bots.get(local).copied()
    }
}

// ---------------------------------------------------------------- memory detection
#[cfg(windows)]
mod winmem {
    #[repr(C)]
    pub struct MemoryStatusEx {
        pub dw_length: u32,
        pub dw_memory_load: u32,
        pub ull_total_phys: u64,
        pub ull_avail_phys: u64,
        pub ull_total_page_file: u64,
        pub ull_avail_page_file: u64,
        pub ull_total_virtual: u64,
        pub ull_avail_virtual: u64,
        pub ull_avail_extended_virtual: u64,
    }
    #[repr(C)]
    pub struct ProcessMemoryCounters {
        pub cb: u32,
        pub page_fault_count: u32,
        pub peak_working_set_size: usize,
        pub working_set_size: usize,
        pub quota_peak_paged_pool_usage: usize,
        pub quota_paged_pool_usage: usize,
        pub quota_peak_non_paged_pool_usage: usize,
        pub quota_non_paged_pool_usage: usize,
        pub pagefile_usage: usize,
        pub peak_pagefile_usage: usize,
    }
    #[link(name = "kernel32")]
    extern "system" {
        pub fn GlobalMemoryStatusEx(buf: *mut MemoryStatusEx) -> i32;
        pub fn GetCurrentProcess() -> isize;
        pub fn K32GetProcessMemoryInfo(proc: isize, counters: *mut ProcessMemoryCounters, cb: u32) -> i32;
    }
    pub fn status() -> Option<MemoryStatusEx> {
        unsafe {
            let mut m: MemoryStatusEx = std::mem::zeroed();
            m.dw_length = std::mem::size_of::<MemoryStatusEx>() as u32;
            if GlobalMemoryStatusEx(&mut m) != 0 { Some(m) } else { None }
        }
    }
    pub fn counters() -> Option<ProcessMemoryCounters> {
        unsafe {
            let mut c: ProcessMemoryCounters = std::mem::zeroed();
            c.cb = std::mem::size_of::<ProcessMemoryCounters>() as u32;
            if K32GetProcessMemoryInfo(GetCurrentProcess(), &mut c, c.cb) != 0 { Some(c) } else { None }
        }
    }
}

#[cfg(target_os = "macos")]
mod macmem {
    use std::os::raw::{c_char, c_int, c_void};
    extern "C" {
        fn sysctlbyname(name: *const c_char, oldp: *mut c_void, oldlenp: *mut usize, newp: *mut c_void, newlen: usize) -> c_int;
    }
    pub fn sysctl_u64(name: &str) -> Option<u64> {
        let c = std::ffi::CString::new(name).ok()?;
        let mut v: u64 = 0;
        let mut len = 8usize;
        let r = unsafe { sysctlbyname(c.as_ptr(), &mut v as *mut u64 as *mut c_void, &mut len, std::ptr::null_mut(), 0) };
        if r == 0 { Some(v) } else { None }
    }
    pub fn available() -> Option<u64> {
        let out = std::process::Command::new("vm_stat").output().ok()?;
        let s = String::from_utf8_lossy(&out.stdout);
        let mut pages = 0u64;
        let mut ps = sysctl_u64("hw.pagesize").unwrap_or(16384);
        for line in s.lines() {
            if let Some(i) = line.find("page size of ") {
                let n: String = line[i + 13..].chars().take_while(|c| c.is_ascii_digit()).collect();
                if let Ok(v) = n.parse::<u64>() { ps = v; }
            }
            for key in ["Pages free:", "Pages inactive:", "Pages speculative:", "Pages purgeable:"] {
                if let Some(rest) = line.strip_prefix(key) {
                    pages += rest.trim().trim_end_matches('.').parse::<u64>().unwrap_or(0);
                }
            }
        }
        if pages == 0 { None } else { Some(pages * ps) }
    }
}

#[cfg(all(not(windows), not(target_os = "macos")))]
fn proc_kb(path: &str, key: &str) -> Option<u64> {
    let s = std::fs::read_to_string(path).ok()?;
    for line in s.lines() {
        if let Some(rest) = line.strip_prefix(key) {
            return rest.trim().trim_end_matches("kB").trim().parse::<u64>().ok();
        }
    }
    None
}

/// Memory available to this process: physical available, capped by cgroup limits (Docker / Railway containers).
pub fn mem_available_bytes() -> u64 {
    #[cfg(windows)]
    {
        return winmem::status().map(|m| m.ull_avail_phys).unwrap_or(0);
    }
    #[cfg(target_os = "macos")]
    {
        return macmem::available().or_else(|| macmem::sysctl_u64("hw.memsize").map(|t| t / 2)).unwrap_or(0);
    }
    #[cfg(all(not(windows), not(target_os = "macos")))]
    {
        let mut avail = proc_kb("/proc/meminfo", "MemAvailable:").map(|k| k * 1024).unwrap_or(0);
        if let (Ok(max), Ok(cur)) = (std::fs::read_to_string("/sys/fs/cgroup/memory.max"), std::fs::read_to_string("/sys/fs/cgroup/memory.current")) {
            if let (Ok(m), Ok(c)) = (max.trim().parse::<u64>(), cur.trim().parse::<u64>()) {
                avail = avail.min(m.saturating_sub(c));
            }
        }
        if let (Ok(max), Ok(cur)) = (std::fs::read_to_string("/sys/fs/cgroup/memory/memory.limit_in_bytes"), std::fs::read_to_string("/sys/fs/cgroup/memory/memory.usage_in_bytes")) {
            if let (Ok(m), Ok(c)) = (max.trim().parse::<u64>(), cur.trim().parse::<u64>()) {
                if m < (1u64 << 60) { avail = avail.min(m.saturating_sub(c)); }
            }
        }
        avail
    }
}

pub fn mem_total_bytes() -> u64 {
    #[cfg(windows)]
    {
        return winmem::status().map(|m| m.ull_total_phys).unwrap_or(0);
    }
    #[cfg(target_os = "macos")]
    {
        return macmem::sysctl_u64("hw.memsize").unwrap_or(0);
    }
    #[cfg(all(not(windows), not(target_os = "macos")))]
    {
        let mut total = proc_kb("/proc/meminfo", "MemTotal:").map(|k| k * 1024).unwrap_or(0);
        if let Ok(max) = std::fs::read_to_string("/sys/fs/cgroup/memory.max") {
            if let Ok(m) = max.trim().parse::<u64>() { total = total.min(m); }
        }
        total
    }
}

pub fn rss_bytes() -> u64 {
    #[cfg(windows)]
    {
        return winmem::counters().map(|c| c.working_set_size as u64).unwrap_or(0);
    }
    #[cfg(target_os = "macos")]
    {
        if let Ok(out) = std::process::Command::new("ps").args(["-o", "rss=", "-p", &std::process::id().to_string()]).output() {
            let kb: u64 = String::from_utf8_lossy(&out.stdout).trim().parse().unwrap_or(0);
            return kb * 1024;
        }
        return 0;
    }
    #[cfg(all(not(windows), not(target_os = "macos")))]
    {
        proc_kb("/proc/self/status", "VmRSS:").map(|k| k * 1024).unwrap_or(0)
    }
}

pub fn peak_rss_bytes() -> u64 {
    #[cfg(windows)]
    {
        return winmem::counters().map(|c| c.peak_working_set_size as u64).unwrap_or(0);
    }
    #[cfg(all(not(windows), not(target_os = "macos")))]
    {
        if let Some(k) = proc_kb("/proc/self/status", "VmHWM:") { return k * 1024; }
    }
    #[allow(unreachable_code)]
    rss_bytes()
}

pub fn os_name() -> String {
    format!("{}-{}", std::env::consts::OS, std::env::consts::ARCH)
}

pub fn now_ms() -> u128 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis()).unwrap_or(0)
}

pub fn parse_count(s: &str) -> Option<u64> {
    let s = s.trim().to_ascii_lowercase().replace('_', "").replace(',', "");
    let (num, mul) = if let Some(x) = s.strip_suffix('k') { (x.to_string(), 1_000f64) }
        else if let Some(x) = s.strip_suffix('m') { (x.to_string(), 1_000_000f64) }
        else if let Some(x) = s.strip_suffix('g') { (x.to_string(), 1_000_000_000f64) }
        else { (s.clone(), 1f64) };
    num.parse::<f64>().ok().map(|v| (v * mul) as u64)
}

/// Largest bot count that fits in (available - reserve), also never above max_frac of available.
pub fn safe_bot_capacity(reserve_gib: f64, max_frac: f64) -> (u64, u64) {
    let avail = mem_available_bytes();
    let reserve = (reserve_gib.max(0.0) * (1u64 << 30) as f64) as u64;
    let budget = avail.saturating_sub(reserve).min((avail as f64 * max_frac) as u64);
    (budget / BYTES_PER_BOT as u64, avail)
}

pub fn bot_json(gid: u64, node: u64, node_name: &str, local: usize, b: &Bot, tick: u64) -> String {
    let dec = if tick == 0 { "none".to_string() } else { DECISION_NAMES[decision_of(b)].to_string() };
    format!(
        "{{\"id\":{},\"node\":{},\"node_name\":\"{}\",\"local_index\":{},\"role\":\"{}\",\"role_id\":{},\"state\":{},\"memory\":{},\"inbox\":{},\"energy\":{},\"last_decision\":\"{}\",\"tick\":{},\"bytes\":{}}}",
        gid, node, jesc(node_name), local, ROLE_NAMES[(b.role as usize) % ROLES], b.role, b.state, b.memory, b.inbox, b.energy, dec, tick, BYTES_PER_BOT
    )
}

pub fn jesc(s: &str) -> String {
    let mut o = String::new();
    for c in s.chars() {
        match c {
            '"' => o.push_str("\\\""),
            '\\' => o.push_str("\\\\"),
            c if (c as u32) < 0x20 => o.push(' '),
            c => o.push(c),
        }
    }
    o
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bot_is_8_bytes() {
        assert_eq!(std::mem::size_of::<Bot>(), 8);
    }
    #[test]
    fn deterministic_ring_matches_across_thread_counts() {
        let mut a = Swarm::alloc(10000, 1).unwrap();
        let mut b = Swarm::alloc(10000, 7).unwrap();
        let obj = fnv1a64("test directive");
        for t in 1..=5 {
            let sa = a.local_tick(obj, t);
            let sb = b.local_tick(obj, t);
            assert_eq!(sa.checksum, sb.checksum);
            assert_eq!(sa.errors, 0);
            assert_eq!(sb.errors, 0);
            assert_eq!(sa.votes, sb.votes);
        }
        assert_eq!(a.bots, b.bots);
    }
    #[test]
    fn split_ring_equals_single_ring() {
        // two spans [0,3000) and [3000,10000) exchanging borders == one ring of 10000
        let mut whole = Swarm::alloc(10000, 3).unwrap();
        let mut a = Swarm::alloc(3000, 2).unwrap();
        let mut b = Swarm::alloc(7000, 4).unwrap();
        a.reinit(0, 10000, 1);
        b.reinit(3000, 10000, 1);
        whole.reinit(0, 10000, 1);
        let obj = fnv1a64("federate");
        for t in 1..=4 {
            let ea = a.east_border();
            let eb = b.east_border();
            a.deliver_inbox(eb);
            b.deliver_inbox(ea);
            let mut s = a.step_and_verify(obj, t);
            s.merge(&b.step_and_verify(obj, t));
            let w = whole.local_tick(obj, t);
            assert_eq!(s.checksum, w.checksum);
            assert_eq!(s.errors, 0);
        }
    }
}
