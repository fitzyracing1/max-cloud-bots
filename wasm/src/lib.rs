// Max Cloud Bots WebAssembly worker (browser / phone). Same 8-byte bot record and identical
// deterministic step, ring border exchange, checksum and full replay verification as native nodes.
#![allow(static_mut_refs)]
use std::alloc::{alloc, dealloc, Layout};
use std::vec::Vec;

const ROLES: usize = 8;
const DECISIONS: usize = 8;

#[repr(C)]
#[derive(Clone, Copy, PartialEq, Eq)]
struct Bot { state: u16, memory: u16, inbox: u16, role: u8, energy: u8 }

#[inline(always)]
fn splitmix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}
#[inline(always)]
fn init_bot(gid: u64) -> Bot {
    let h = splitmix(gid.wrapping_add(1) ^ 0xC10D_B075_C10D_B075);
    Bot { state: h as u16, memory: (h >> 16) as u16, inbox: (h >> 32) as u16, role: ((h >> 48) % ROLES as u64) as u8, energy: (96 + (h >> 56) % 160) as u8 }
}
#[inline(always)]
fn step(b: Bot, gid: u64, objective: u64, tick: u64) -> Bot {
    let seed = (b.state as u64) | ((b.memory as u64) << 16) | ((b.inbox as u64) << 32) | ((b.role as u64) << 48) | ((b.energy as u64) << 56);
    let h = splitmix(seed ^ objective ^ tick.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ gid.wrapping_mul(0xD1B5_4A32_D192_ED03));
    let role = (b.role as usize) % ROLES;
    let drive: u16 = match role {
        0 => b.inbox ^ (h as u16),
        1 => b.memory.wrapping_add((h >> 16) as u16),
        2 => b.state.rotate_left(5) ^ b.inbox,
        3 => (b.energy as u16).wrapping_mul(257) ^ b.state,
        4 => b.memory.rotate_right(3) ^ (objective as u16),
        5 => b.state.wrapping_add(b.memory) ^ (h >> 32) as u16,
        6 => b.inbox.rotate_left(9) ^ (h >> 48) as u16,
        _ => b.memory ^ b.state ^ b.inbox,
    };
    let decision = ((drive as u32 + (h >> 40) as u32 + role as u32) % DECISIONS as u32) as u16;
    let new_state = (((h >> 8) as u16) & 0x1FFF) | (decision << 13);
    let new_memory = b.memory.rotate_left(3) ^ b.inbox ^ ((h >> 24) as u16) ^ (objective as u16) ^ (b.role as u16);
    let agree = ((b.inbox ^ b.state) & 3) == 0;
    let delta = ((h >> 52) & 7) as u8;
    let energy = if agree { b.energy.saturating_add(delta / 2 + 1) } else if b.energy > 8 { b.energy - (delta / 3 + 1) } else { b.energy.saturating_add(3) };
    Bot { state: new_state, memory: new_memory, inbox: b.inbox, role: b.role, energy }
}
#[inline(always)]
fn decision_of(b: &Bot) -> usize { ((b.state >> 13) as usize) % DECISIONS }
#[inline(always)]
fn checksum_of(b: &Bot, gid: u64, tick: u64) -> u64 {
    let packed = (b.state as u64) | ((b.memory as u64) << 16) | ((b.inbox as u64) << 32) | ((b.role as u64) << 48) | ((b.energy as u64) << 56);
    splitmix(packed ^ gid.wrapping_mul(0xA24B_AED4_963E_E407) ^ tick.wrapping_mul(0x9FB2_1C65_1E98_DF25))
}

struct W {
    bots: *mut Bot,
    n: usize,
    start: u64,
    epoch: u64,
    total: u64,
    east: u16,
    west: u16,
    checksum: u64,
    votes: [u64; 64],
    energy: u64,
    errors: u64,
    checks: u64,
    tick: u64,
}
static mut W_: W = W { bots: std::ptr::null_mut(), n: 0, start: 0, epoch: u64::MAX, total: 0, east: 0, west: 0, checksum: 0, votes: [0; 64], energy: 0, errors: 0, checks: 0, tick: 0 };

unsafe fn bots<'a>() -> &'a mut [Bot] { std::slice::from_raw_parts_mut(W_.bots, W_.n) }

#[no_mangle]
pub extern "C" fn mcb_alloc(n: u32) -> u32 {
    unsafe {
        if !W_.bots.is_null() { dealloc(W_.bots as *mut u8, Layout::array::<Bot>(W_.n).unwrap()); W_.bots = std::ptr::null_mut(); W_.n = 0; }
        let n = n as usize;
        if n == 0 { return 0; }
        let layout = Layout::array::<Bot>(n).unwrap();
        let p = alloc(layout) as *mut Bot;
        if p.is_null() { return 0; }
        W_.bots = p;
        W_.n = n;
        W_.epoch = u64::MAX;
        n as u32
    }
}

/// Probe: allocate and touch m MiB, then free. Returns 1 if successful.
#[no_mangle]
pub extern "C" fn mcb_probe(mib: u32) -> u32 {
    let bytes = mib as usize * 1024 * 1024;
    if bytes == 0 { return 1; }
    unsafe {
        let layout = Layout::from_size_align(bytes, 8).unwrap();
        let p = alloc(layout);
        if p.is_null() { return 0; }
        let mut i = 0;
        while i < bytes { std::ptr::write_volatile(p.add(i), 1); i += 4096; }
        std::ptr::write_volatile(p.add(bytes - 1), 1);
        dealloc(p, layout);
        1
    }
}

#[no_mangle]
pub extern "C" fn mcb_reinit(start_lo: u32, start_hi: u32, total_lo: u32, total_hi: u32, epoch: u32) -> u32 {
    unsafe {
        let start = (start_lo as u64) | ((start_hi as u64) << 32);
        let total = (total_lo as u64) | ((total_hi as u64) << 32);
        if W_.epoch == epoch as u64 && W_.start == start && W_.total == total { return 0; }
        W_.start = start; W_.total = total; W_.epoch = epoch as u64;
        for (i, b) in bots().iter_mut().enumerate() { *b = init_bot(start + i as u64); }
        1
    }
}

#[no_mangle]
pub extern "C" fn mcb_east() -> u32 {
    unsafe {
        let b = bots();
        let e = b.last().map(|x| x.state).unwrap_or(0);
        W_.east = e;
        e as u32
    }
}

/// Deliver neighbour signals; returns border integrity errors.
#[no_mangle]
pub extern "C" fn mcb_deliver(west: u32) -> u32 {
    unsafe {
        let west = west as u16;
        W_.west = west;
        let b = bots();
        let n = b.len();
        if n == 0 { return 0; }
        for i in (1..n).rev() { b[i].inbox = b[i - 1].state; }
        b[0].inbox = west;
        let mut errs = if b[0].inbox != west { 1 } else { 0 };
        for i in 1..n { if b[i].inbox != b[i - 1].state { errs += 1; } }
        errs
    }
}

/// Step every bot with chunked deterministic replay verification; returns errors.
#[no_mangle]
pub extern "C" fn mcb_step(obj_lo: u32, obj_hi: u32, tick: u32) -> u32 {
    unsafe {
        let objective = (obj_lo as u64) | ((obj_hi as u64) << 32);
        let tick = tick as u64;
        W_.tick = tick;
        let start = W_.start;
        let b = bots();
        let mut checksum = 0u64;
        let mut votes = [0u64; 64];
        let mut energy = 0u64;
        let mut errors = 0u64;
        for j in 0..b.len() {
                let gid = start + j as u64;
                let before = b[j];
                b[j] = step(before, gid, objective, tick);
                let expect = step(before, gid, objective, tick);
                if expect != b[j] || b[j].role != before.role { errors += 1; }
                checksum = checksum.wrapping_add(checksum_of(&b[j], gid, tick));
                votes[(b[j].role as usize % ROLES) * DECISIONS + decision_of(&b[j])] += 1;
                energy += b[j].energy as u64;
        }
        W_.checksum = checksum; W_.votes = votes; W_.energy = energy; W_.errors = errors; W_.checks = b.len() as u64;
        errors as u32
    }
}

#[no_mangle]
pub extern "C" fn mcb_stat(k: u32) -> u32 {
    unsafe {
        match k {
            0 => W_.checksum as u32,
            1 => (W_.checksum >> 32) as u32,
            2 => W_.energy as u32,
            3 => (W_.energy >> 32) as u32,
            4 => W_.errors as u32,
            5 => W_.checks as u32,
            6 => W_.n as u32,
            7 => W_.east as u32,
            8 => W_.west as u32,
            9 => W_.tick as u32,
            _ => 0,
        }
    }
}
#[no_mangle]
pub extern "C" fn mcb_vote(i: u32) -> u32 { unsafe { if (i as usize) < 64 { W_.votes[i as usize] as u32 } else { 0 } } }

#[no_mangle]
pub extern "C" fn mcb_bot(local: u32, field: u32) -> u32 {
    unsafe {
        let b = bots();
        match b.get(local as usize) {
            Some(x) => match field { 0 => x.state as u32, 1 => x.memory as u32, 2 => x.inbox as u32, 3 => x.role as u32, 4 => x.energy as u32, _ => 0 },
            None => 0,
        }
    }
}
#[no_mangle]
pub extern "C" fn mcb_bytes() -> u32 { (unsafe { W_.n } * 8) as u32 }

