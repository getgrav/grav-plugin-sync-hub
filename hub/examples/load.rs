//! Load test: many subscribers, a steady publish rate, delivery latency.
//!
//!   cargo run --release --example load -- \
//!     --addr 127.0.0.1:3002 --publisher-secret P --subscriber-secret S \
//!     --subscribers 5000 --topics 1 --rate 100 --seconds 30 [--pid <hub pid>]
//!
//! Each publish carries the sender's clock in microseconds; every
//! subscriber records now minus that on arrival (same machine, same clock).
//! With --pid the hub's RSS and CPU time are sampled through `ps`.
//! Raise the open file limit first (`ulimit -n 65536`) for both processes.

use grav_sync_hub::hub::unix_secs;
use grav_sync_hub::token::{Claims, sign};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

const BUCKET_US: u64 = 50;
const BUCKETS: usize = 200_000; // 50 µs steps up to 10 s

struct Args {
    addr: SocketAddr,
    publisher: String,
    subscriber: String,
    subscribers: usize,
    topics: usize,
    rate: u64,
    seconds: u64,
    pid: Option<u32>,
}

fn args() -> Args {
    let mut a = Args {
        addr: "127.0.0.1:3002".parse().unwrap(),
        publisher: String::new(),
        subscriber: String::new(),
        subscribers: 5000,
        topics: 1,
        rate: 100,
        seconds: 30,
        pid: None,
    };
    let mut it = std::env::args().skip(1);
    while let Some(k) = it.next() {
        let v = it.next().unwrap_or_default();
        match k.as_str() {
            "--addr" => a.addr = v.parse().expect("--addr host:port"),
            "--publisher-secret" => a.publisher = v,
            "--subscriber-secret" => a.subscriber = v,
            "--subscribers" => a.subscribers = v.parse().unwrap(),
            "--topics" => a.topics = v.parse().unwrap(),
            "--rate" => a.rate = v.parse().unwrap(),
            "--seconds" => a.seconds = v.parse().unwrap(),
            "--pid" => a.pid = Some(v.parse().unwrap()),
            other => panic!("unknown option {other}"),
        }
    }
    assert!(!a.publisher.is_empty() && !a.subscriber.is_empty(), "secrets are required");
    a
}

fn now_us() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_micros() as u64
}

struct Totals {
    hist: Vec<AtomicU64>,
    received: AtomicU64,
    resets: AtomicU64,
    connected: AtomicU64,
    failed: AtomicU64,
}

/// Holds `permit` until the stream is open, so only so many connects are in flight.
async fn subscribe(addr: SocketAddr, topic: String, token: String, totals: Arc<Totals>, permit: OwnedSemaphorePermit) {
    let mut permit = Some(permit);
    let stream = TcpStream::connect(addr).await;
    let Ok(mut stream) = stream else {
        totals.failed.fetch_add(1, Ordering::Relaxed);
        return;
    };
    let req = format!("GET /events?topic={topic}&token={token} HTTP/1.0\r\nHost: load\r\n\r\n");
    if stream.write_all(req.as_bytes()).await.is_err() {
        totals.failed.fetch_add(1, Ordering::Relaxed);
        return;
    }
    let mut buf = Vec::with_capacity(4096);
    let mut chunk = vec![0u8; 4096];
    let mut headers_done = false;
    loop {
        let n = match stream.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(n) => n,
        };
        buf.extend_from_slice(&chunk[..n]);
        if !headers_done {
            let Some(p) = find(&buf, b"\r\n\r\n") else { continue };
            if !buf.starts_with(b"HTTP/1.0 200") && !buf.starts_with(b"HTTP/1.1 200") {
                totals.failed.fetch_add(1, Ordering::Relaxed);
                return;
            }
            buf.drain(..p + 4);
            headers_done = true;
            totals.connected.fetch_add(1, Ordering::Relaxed);
            permit.take();
        }
        while let Some(end) = find(&buf, b"\n\n") {
            let frame = &buf[..end];
            if frame.starts_with(b"event: reset") {
                totals.resets.fetch_add(1, Ordering::Relaxed);
            } else if let Some(p) = find(frame, b"\"sent\":") {
                let digits: Vec<u8> = frame[p + 7..].iter().take_while(|c| c.is_ascii_digit()).copied().collect();
                if let Ok(sent) = std::str::from_utf8(&digits).unwrap_or("").parse::<u64>() {
                    let lat = now_us().saturating_sub(sent);
                    let b = ((lat / BUCKET_US) as usize).min(BUCKETS - 1);
                    totals.hist[b].fetch_add(1, Ordering::Relaxed);
                    totals.received.fetch_add(1, Ordering::Relaxed);
                }
            }
            buf.drain(..end + 2);
        }
    }
}

fn find(h: &[u8], n: &[u8]) -> Option<usize> {
    h.windows(n.len()).position(|w| w == n)
}

async fn publish(addr: SocketAddr, secret: &str, topic: &str, seq: u64) -> bool {
    let Ok(mut s) = TcpStream::connect(addr).await else { return false };
    let body = format!(r#"{{"topic":"{topic}","event":"load","data":{{"seq":{seq},"sent":{}}}}}"#, now_us());
    let req = format!(
        "POST /publish HTTP/1.0\r\nHost: load\r\nAuthorization: Bearer {secret}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    if s.write_all(req.as_bytes()).await.is_err() {
        return false;
    }
    let mut out = Vec::new();
    let _ = s.read_to_end(&mut out).await;
    out.starts_with(b"HTTP/1.0 200") || out.starts_with(b"HTTP/1.1 200")
}

fn ps(pid: u32) -> Option<(u64, f64)> {
    // rss in KiB, cputime as [[dd-]hh:]mm:ss
    let out = std::process::Command::new("ps").args(["-o", "rss=,time=", "-p", &pid.to_string()]).output().ok()?;
    let text = String::from_utf8_lossy(&out.stdout);
    let mut parts = text.split_whitespace();
    let rss = parts.next()?.parse().ok()?;
    let time = parts.next()?;
    let mut secs = 0.0;
    for (i, p) in time.rsplit(':').enumerate() {
        let v: f64 = p.split('-').next_back()?.parse().ok()?;
        secs += v * [1.0, 60.0, 3600.0][i.min(2)];
    }
    Some((rss, secs))
}

fn percentile(hist: &[u64], total: u64, p: f64) -> f64 {
    let target = (total as f64 * p).ceil() as u64;
    let mut seen = 0;
    for (i, c) in hist.iter().enumerate() {
        seen += c;
        if seen >= target {
            return (i as u64 * BUCKET_US + BUCKET_US / 2) as f64 / 1000.0;
        }
    }
    f64::NAN
}

#[tokio::main]
async fn main() {
    let a = args();
    let totals = Arc::new(Totals {
        hist: (0..BUCKETS).map(|_| AtomicU64::new(0)).collect(),
        received: AtomicU64::new(0),
        resets: AtomicU64::new(0),
        connected: AtomicU64::new(0),
        failed: AtomicU64::new(0),
    });
    let topics: Vec<String> = (0..a.topics).map(|i| format!("load:topic-{i}")).collect();
    let base = a.pid.and_then(ps);

    // Connect in waves so the listen backlog never overflows.
    println!("connecting {} subscribers over {} topic(s)...", a.subscribers, a.topics);
    let started = Instant::now();
    let gate = Arc::new(Semaphore::new(100));
    for i in 0..a.subscribers {
        let topic = topics[i % a.topics].clone();
        let token = sign(
            a.subscriber.as_bytes(),
            &Claims { v: 1, t: vec![topic.clone()], exp: unix_secs() + 3600, sub: None, name: None, p: None, jti: None },
        );
        let permit = gate.clone().acquire_owned().await.unwrap();
        let (totals, addr) = (totals.clone(), a.addr);
        let topic_q = topic.replace(':', "%3A");
        tokio::spawn(subscribe(addr, topic_q, token, totals, permit));
    }
    while totals.connected.load(Ordering::Relaxed) + totals.failed.load(Ordering::Relaxed) < a.subscribers as u64 {
        tokio::time::sleep(Duration::from_millis(50)).await;
        if started.elapsed() > Duration::from_secs(120) {
            break;
        }
    }
    let connected = totals.connected.load(Ordering::Relaxed);
    println!(
        "connected {connected} ({} failed) in {:.1}s",
        totals.failed.load(Ordering::Relaxed),
        started.elapsed().as_secs_f64()
    );
    let idle = a.pid.and_then(ps);
    tokio::time::sleep(Duration::from_secs(1)).await;

    // Publish at a steady rate, round-robin over the topics.
    let total = a.rate * a.seconds;
    let interval = Duration::from_micros(1_000_000 / a.rate.max(1));
    let mut tick = tokio::time::interval(interval);
    let mut peak_rss = idle.map(|x| x.0).unwrap_or(0);
    let cpu_start = a.pid.and_then(ps).map(|x| x.1);
    let pub_started = Instant::now();
    let mut ok = 0u64;
    let mut handles = Vec::new();
    for seq in 0..total {
        tick.tick().await;
        let topic = topics[(seq as usize) % a.topics].clone();
        let (addr, secret) = (a.addr, a.publisher.clone());
        handles.push(tokio::spawn(async move { publish(addr, &secret, &topic, seq).await }));
        if seq % a.rate == 0 {
            if let Some((rss, _)) = a.pid.and_then(ps) {
                peak_rss = peak_rss.max(rss);
            }
        }
    }
    for h in handles {
        if h.await.unwrap_or(false) {
            ok += 1;
        }
    }
    let pub_elapsed = pub_started.elapsed().as_secs_f64();
    let cpu_end = a.pid.and_then(ps);
    // Let the last deliveries land.
    let expected = ok * (connected / a.topics as u64).max(1);
    let wait = Instant::now();
    while totals.received.load(Ordering::Relaxed) < expected && wait.elapsed() < Duration::from_secs(10) {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    if let Some((rss, _)) = a.pid.and_then(ps) {
        peak_rss = peak_rss.max(rss);
    }

    let hist: Vec<u64> = totals.hist.iter().map(|c| c.load(Ordering::Relaxed)).collect();
    let received = totals.received.load(Ordering::Relaxed);
    println!("published {ok}/{total} in {pub_elapsed:.1}s ({:.0}/s)", ok as f64 / pub_elapsed);
    println!(
        "delivered {received}/{expected} ({:.3}%), resets {}",
        received as f64 * 100.0 / expected.max(1) as f64,
        totals.resets.load(Ordering::Relaxed)
    );
    println!(
        "latency ms: p50 {:.2}  p90 {:.2}  p99 {:.2}  p99.9 {:.2}  max bucket {:.2}",
        percentile(&hist, received, 0.50),
        percentile(&hist, received, 0.90),
        percentile(&hist, received, 0.99),
        percentile(&hist, received, 0.999),
        percentile(&hist, received, 1.0),
    );
    if let (Some(b), Some(i), Some(cs), Some(ce)) = (base, idle, cpu_start, cpu_end) {
        println!(
            "hub RSS: {:.1} MiB before, {:.1} MiB connected idle, {:.1} MiB peak; CPU {:.1}% of one core while publishing ({:.1}s over {pub_elapsed:.1}s)",
            b.0 as f64 / 1024.0,
            i.0 as f64 / 1024.0,
            peak_rss as f64 / 1024.0,
            (ce.1 - cs) * 100.0 / pub_elapsed,
            ce.1 - cs
        );
    }
    std::process::exit(0);
}
