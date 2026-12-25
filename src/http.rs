// Minimal std-only HTTP/1.1 server helpers and client (HTTP native, HTTPS via system curl/openssl when present).
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::process::{Command, Stdio};
use std::time::Duration;

pub struct Req {
    pub method: String,
    pub path: String,
    pub query: HashMap<String, String>,
    pub body: Vec<u8>,
}

pub fn url_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'%' if i + 2 < b.len() => {
                let h = u8::from_str_radix(&s[i + 1..i + 3], 16).unwrap_or(b'?');
                out.push(h);
                i += 3;
            }
            b'+' => { out.push(b' '); i += 1; }
            c => { out.push(c); i += 1; }
        }
    }
    String::from_utf8_lossy(&out).to_string()
}

pub fn parse_query(q: &str) -> HashMap<String, String> {
    let mut m = HashMap::new();
    for kv in q.split('&') {
        if kv.is_empty() { continue; }
        let mut it = kv.splitn(2, '=');
        let k = it.next().unwrap_or("");
        let v = it.next().unwrap_or("");
        m.insert(url_decode(k), url_decode(v));
    }
    m
}

pub fn read_request(stream: &mut TcpStream) -> Option<Req> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 16384];
    let header_end;
    loop {
        let n = stream.read(&mut tmp).ok()?;
        if n == 0 { return None; }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n") { header_end = p; break; }
        if buf.len() > 1 << 20 { return None; }
    }
    let head = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let mut lines = head.split("\r\n");
    let rl = lines.next()?;
    let mut parts = rl.split_whitespace();
    let method = parts.next()?.to_string();
    let target = parts.next()?.to_string();
    let mut clen = 0usize;
    for l in lines {
        let ll = l.to_ascii_lowercase();
        if let Some(v) = ll.strip_prefix("content-length:") {
            clen = v.trim().parse().unwrap_or(0);
        }
    }
    if clen > 64 << 20 { return None; }
    let mut body = buf[header_end + 4..].to_vec();
    while body.len() < clen {
        let n = stream.read(&mut tmp).ok()?;
        if n == 0 { break; }
        body.extend_from_slice(&tmp[..n]);
    }
    body.truncate(clen);
    let (path, query) = match target.split_once('?') {
        Some((p, q)) => (p.to_string(), parse_query(q)),
        None => (target.clone(), HashMap::new()),
    };
    Some(Req { method, path, query, body })
}

pub fn respond(stream: &mut TcpStream, code: u16, ctype: &str, body: &[u8]) {
    let reason = match code { 200 => "OK", 202 => "Accepted", 204 => "No Content", 400 => "Bad Request", 404 => "Not Found", 409 => "Conflict", 503 => "Service Unavailable", _ => "OK" };
    let head = format!("HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nAccess-Control-Allow-Origin: *\r\nAccess-Control-Allow-Headers: *\r\nAccess-Control-Allow-Methods: GET, POST, OPTIONS\r\nConnection: close\r\n\r\n", code, reason, ctype, body.len());
    let _ = stream.write_all(head.as_bytes());
    let _ = stream.write_all(body);
    let _ = stream.flush();
}
pub fn json(stream: &mut TcpStream, code: u16, body: String) {
    respond(stream, code, "application/json", body.as_bytes());
}

// minimal JSON field extraction for flat objects
pub fn jfield(body: &str, key: &str) -> Option<String> {
    let pat = format!("\"{}\"", key);
    let mut start = 0;
    while let Some(p) = body[start..].find(&pat) {
        let at = start + p + pat.len();
        let rest = body[at..].trim_start();
        if let Some(r) = rest.strip_prefix(':') {
            let r = r.trim_start();
            if let Some(s) = r.strip_prefix('"') {
                let mut out = String::new();
                let mut esc = false;
                for c in s.chars() {
                    if esc { out.push(c); esc = false; }
                    else if c == '\\' { esc = true; }
                    else if c == '"' { break; }
                    else { out.push(c); }
                }
                return Some(out);
            }
            let end = r.find(|c: char| c == ',' || c == '}' || c == ']').unwrap_or(r.len());
            return Some(r[..end].trim().to_string());
        }
        start = at;
    }
    None
}
pub fn jnum<T: std::str::FromStr>(body: &str, key: &str) -> Option<T> {
    jfield(body, key).and_then(|v| v.parse().ok())
}
pub fn jarray_u64(body: &str, key: &str) -> Option<Vec<u64>> {
    let pat = format!("\"{}\"", key);
    let p = body.find(&pat)?;
    let rest = &body[p + pat.len()..];
    let a = rest.find('[')?;
    let b = rest[a..].find(']')? + a;
    Some(rest[a + 1..b].split(',').filter_map(|x| x.trim().parse::<u64>().ok()).collect())
}

// ---------------------------------------------------------------- client
#[derive(Clone)]
pub struct Url {
    pub https: bool,
    pub host: String,
    pub port: u16,
    pub prefix: String, // path prefix if coordinator is mounted under a path
    pub raw: String,
}

pub fn parse_url(u: &str) -> Url {
    let raw = u.trim().trim_end_matches('/').to_string();
    let https = raw.starts_with("https://");
    let s = raw.trim_start_matches("https://").trim_start_matches("http://");
    let (hostport, prefix) = match s.find('/') {
        Some(i) => (&s[..i], s[i..].trim_end_matches('/').to_string()),
        None => (s, String::new()),
    };
    let (host, port) = match hostport.rsplit_once(':') {
        Some((h, p)) if !h.contains(']') || h.ends_with(']') => (h.to_string(), p.parse().unwrap_or(if https { 443 } else { 80 })),
        _ => (hostport.to_string(), if https { 443 } else { 80 }),
    };
    Url { https, host, port, prefix, raw }
}

fn decode_chunked(b: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        let Some(nl) = b[i..].windows(2).position(|w| w == b"\r\n") else { break };
        let size_str = String::from_utf8_lossy(&b[i..i + nl]).to_string();
        let size = usize::from_str_radix(size_str.trim().split(';').next().unwrap_or("0"), 16).unwrap_or(0);
        i += nl + 2;
        if size == 0 { break; }
        if i + size > b.len() { out.extend_from_slice(&b[i..]); break; }
        out.extend_from_slice(&b[i..i + size]);
        i += size + 2;
    }
    out
}

fn plain_request(url: &Url, method: &str, path: &str, body: &[u8], ctype: &str, timeout: Duration) -> Result<(u16, Vec<u8>), String> {
    let mut stream = TcpStream::connect((url.host.as_str(), url.port)).map_err(|e| format!("connect {}:{}: {}", url.host, url.port, e))?;
    stream.set_read_timeout(Some(timeout)).ok();
    stream.set_write_timeout(Some(timeout)).ok();
    let head = format!("{} {}{} HTTP/1.1\r\nHost: {}:{}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", method, url.prefix, path, url.host, url.port, ctype, body.len());
    stream.write_all(head.as_bytes()).map_err(|e| e.to_string())?;
    stream.write_all(body).map_err(|e| e.to_string())?;
    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).map_err(|e| e.to_string())?;
    let hend = resp.windows(4).position(|w| w == b"\r\n\r\n").ok_or("bad response")?;
    let headtxt = String::from_utf8_lossy(&resp[..hend]).to_string();
    let status: u16 = headtxt.split_whitespace().nth(1).and_then(|s| s.parse().ok()).unwrap_or(0);
    let b = &resp[hend + 4..];
    let body = if headtxt.to_ascii_lowercase().contains("transfer-encoding: chunked") { decode_chunked(b) } else { b.to_vec() };
    Ok((status, body))
}

fn curl_request(url: &Url, method: &str, path: &str, body: &[u8], ctype: &str, timeout: Duration) -> Result<(u16, Vec<u8>), String> {
    let full = format!("{}{}{}", url.raw, url.prefix_dup(), path);
    let mut child = Command::new("curl")
        .args(["-sS", "--max-time", &timeout.as_secs().max(1).to_string(), "-X", method, "-H", &format!("Content-Type: {}", ctype),
               "--data-binary", "@-", "-o", "-", "-w", "\n__MCB_STATUS__%{http_code}", &full])
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped())
        .spawn().map_err(|e| format!("https needs curl on PATH: {}", e))?;
    if let Some(mut si) = child.stdin.take() { let _ = si.write_all(body); }
    let out = child.wait_with_output().map_err(|e| e.to_string())?;
    let s = out.stdout;
    let marker = b"\n__MCB_STATUS__";
    let pos = s.windows(marker.len()).rposition(|w| w == marker).ok_or_else(|| format!("curl failed: {}", String::from_utf8_lossy(&out.stderr)))?;
    let status: u16 = String::from_utf8_lossy(&s[pos + marker.len()..]).trim().parse().unwrap_or(0);
    if status == 0 { return Err(format!("curl failed: {}", String::from_utf8_lossy(&out.stderr))); }
    Ok((status, s[..pos].to_vec()))
}

impl Url {
    fn prefix_dup(&self) -> &str { &self.prefix }
}

pub fn http_request(url: &Url, method: &str, path: &str, body: &[u8], ctype: &str) -> Result<(u16, Vec<u8>), String> {
    let timeout = Duration::from_secs(120);
    if url.https { curl_request(url, method, path, body, ctype, timeout) } else { plain_request(url, method, path, body, ctype, timeout) }
}
