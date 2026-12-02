//! Starts the hub on a random port and drives it over raw HTTP/1.0, which
//! keeps the event stream unchunked and the test client tiny.

use grav_sync_hub::config::Config;
use grav_sync_hub::hub::unix_secs;
use grav_sync_hub::token::{Claims, sign};
use serde_json::{Value, json};
use std::net::SocketAddr;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

const PUB: &str = "publisher-secret-for-integration";
const SUB: &str = "subscriber-secret-for-integration";
static NEXT_JTI: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

async fn start(tweak: impl FnOnce(&mut Config)) -> (SocketAddr, grav_sync_hub::Running) {
    let mut cfg = Config::for_secrets(PUB, SUB);
    tweak(&mut cfg);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    (addr, grav_sync_hub::start(&cfg, listener))
}

fn token(topics: &[&str], ttl: u64, sub: Option<&str>, name: Option<&str>, presence: bool) -> String {
    sign(
        SUB.as_bytes(),
        &Claims {
            v: 1,
            t: topics.iter().map(|s| s.to_string()).collect(),
            exp: unix_secs() + ttl,
            sub: sub.map(str::to_string),
            name: name.map(str::to_string),
            p: presence.then_some(true),
            jti: Some(format!("t{}", NEXT_JTI.fetch_add(1, std::sync::atomic::Ordering::Relaxed))),
        },
    )
}

fn enc(s: &str) -> String {
    form_urlencoded::byte_serialize(s.as_bytes()).collect()
}

/// One request, whole response: (status, body).
async fn http(addr: SocketAddr, method: &str, path: &str, headers: &[(&str, &str)], body: &str) -> (u16, String) {
    let mut s = TcpStream::connect(addr).await.unwrap();
    let mut req = format!("{method} {path} HTTP/1.0\r\nHost: test\r\nContent-Length: {}\r\n", body.len());
    for (k, v) in headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");
    req.push_str(body);
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out = Vec::new();
    timeout(Duration::from_secs(5), s.read_to_end(&mut out)).await.unwrap().unwrap();
    let text = String::from_utf8_lossy(&out).to_string();
    let status = text[9..12].parse().unwrap();
    let body = text.split_once("\r\n\r\n").map(|(_, b)| b.to_string()).unwrap_or_default();
    (status, body)
}

async fn publish(addr: SocketAddr, body: Value) -> (u16, Value) {
    let auth = format!("Bearer {PUB}");
    let (status, body) =
        http(addr, "POST", "/publish", &[("Authorization", &auth), ("Content-Type", "application/json")], &body.to_string())
            .await;
    (status, serde_json::from_str(&body).unwrap_or(Value::Null))
}

#[derive(Debug, Default, Clone)]
struct Frame {
    id: Option<String>,
    event: Option<String>,
    data: String,
}

impl Frame {
    fn json(&self) -> Value {
        serde_json::from_str(&self.data).unwrap()
    }
}

struct Sse {
    stream: TcpStream,
    buf: String,
    status: u16,
}

impl Sse {
    async fn open(addr: SocketAddr, query: &str, last_event_id: Option<&str>) -> Sse {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let mut req = format!("GET /events?{query} HTTP/1.0\r\nHost: test\r\nAccept: text/event-stream\r\n");
        if let Some(id) = last_event_id {
            req.push_str(&format!("Last-Event-ID: {id}\r\n"));
        }
        req.push_str("\r\n");
        stream.write_all(req.as_bytes()).await.unwrap();
        let mut sse = Sse { stream, buf: String::new(), status: 0 };
        while !sse.buf.contains("\r\n\r\n") {
            if !sse.fill().await {
                break;
            }
        }
        sse.status = sse.buf.get(9..12).and_then(|s| s.parse().ok()).unwrap_or(0);
        if let Some((_, rest)) = sse.buf.split_once("\r\n\r\n") {
            sse.buf = rest.to_string();
        }
        sse
    }

    async fn fill(&mut self) -> bool {
        let mut chunk = [0u8; 8192];
        match timeout(Duration::from_secs(5), self.stream.read(&mut chunk)).await {
            Ok(Ok(0)) | Err(_) | Ok(Err(_)) => false,
            Ok(Ok(n)) => {
                self.buf.push_str(&String::from_utf8_lossy(&chunk[..n]));
                true
            }
        }
    }

    /// Next frame that carries data (comments and retry-only blocks are skipped).
    async fn next(&mut self) -> Option<Frame> {
        loop {
            while let Some(end) = self.buf.find("\n\n") {
                let block = self.buf[..end].to_string();
                self.buf = self.buf[end + 2..].to_string();
                let mut f = Frame::default();
                let mut has_data = false;
                for line in block.lines() {
                    if let Some(v) = line.strip_prefix("id: ") {
                        f.id = Some(v.to_string());
                    } else if let Some(v) = line.strip_prefix("event: ") {
                        f.event = Some(v.to_string());
                    } else if let Some(v) = line.strip_prefix("data: ") {
                        f.data.push_str(v);
                        has_data = true;
                    }
                }
                if has_data {
                    return Some(f);
                }
            }
            if !self.fill().await {
                return None;
            }
        }
    }
}

#[tokio::test]
async fn publish_reaches_subscribers_with_scope() {
    let (addr, hub) = start(|_| {}).await;
    let t = token(&["comments-pro:blog/post", "comments-pro:blog/post:typing"], 600, None, None, false);
    let q = format!("topic={}&topic={}&token={t}", enc("comments-pro:blog/post"), enc("comments-pro:blog/post:typing"));
    let mut sse = Sse::open(addr, &q, None).await;
    assert_eq!(sse.status, 200);

    let (status, body) =
        publish(addr, json!({"topic": "comments-pro:blog/post", "event": "comment.created", "data": {"id": "c1"}})).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["ok"], true);
    // Another topic: must not arrive.
    publish(addr, json!({"topic": "comments-pro:other", "event": "x", "data": 1})).await;
    let (_, b2) = publish(addr, json!({"topic": "comments-pro:blog/post:typing", "data": {"action": "start"}})).await;

    let f = sse.next().await.unwrap();
    assert_eq!(f.id.as_deref(), Some(body["id"].to_string().as_str()));
    let d = f.json();
    assert_eq!(d["topic"], "comments-pro:blog/post");
    assert_eq!(d["event"], "comment.created");
    assert_eq!(d["data"]["id"], "c1");
    let f = sse.next().await.unwrap();
    assert_eq!(f.json()["topic"], "comments-pro:blog/post:typing");
    assert_eq!(f.json()["event"], "message");
    assert_eq!(f.id.unwrap(), b2["id"].to_string());
    hub.stop().await;
}

#[tokio::test]
async fn last_event_id_replays_and_resets() {
    let (addr, hub) = start(|c| c.replay_size = 3).await;
    let t = token(&["a", "b"], 600, None, None, false);
    let q = format!("topic=a&topic=b&token={t}");
    let mut sse = Sse::open(addr, &q, None).await;
    let mut ids = Vec::new();
    for (i, topic) in ["a", "b", "a"].iter().enumerate() {
        let (_, b) = publish(addr, json!({"topic": topic, "event": "n", "data": i})).await;
        ids.push(b["id"].as_u64().unwrap());
    }
    let first = sse.next().await.unwrap();
    assert_eq!(first.id.unwrap(), ids[0].to_string());
    drop(sse);

    // Reconnect from the first id (header): the other two replay in order.
    let mut sse = Sse::open(addr, &q, Some(&ids[0].to_string())).await;
    assert_eq!(sse.next().await.unwrap().id.unwrap(), ids[1].to_string());
    assert_eq!(sse.next().await.unwrap().id.unwrap(), ids[2].to_string());
    // Then live events follow.
    let (_, b) = publish(addr, json!({"topic": "b", "event": "n", "data": 9})).await;
    assert_eq!(sse.next().await.unwrap().id.unwrap(), b["id"].to_string());
    drop(sse);

    // Same through the query parameter.
    let mut sse = Sse::open(addr, &format!("{q}&lastEventId={}", ids[2]), None).await;
    assert_eq!(sse.next().await.unwrap().id.unwrap(), b["id"].to_string());
    drop(sse);

    // Push the first events out of topic a's buffer (size 3): reset first, then what's left.
    for i in 0..3 {
        publish(addr, json!({"topic": "a", "event": "n", "data": 10 + i})).await;
    }
    let mut sse = Sse::open(addr, &q, Some(&ids[0].to_string())).await;
    let f = sse.next().await.unwrap();
    assert_eq!(f.event.as_deref(), Some("reset"));
    assert!(sse.next().await.unwrap().id.is_some());

    // An id from another hub run resets too.
    let mut sse = Sse::open(addr, &q, Some("1")).await;
    assert_eq!(sse.next().await.unwrap().event.as_deref(), Some("reset"));
    hub.stop().await;
}

#[tokio::test]
async fn tokens_are_checked() {
    let (addr, hub) = start(|_| {}).await;
    let for_a = token(&["a"], 600, None, None, false);
    // Topic B with a token for A.
    assert_eq!(Sse::open(addr, &format!("topic=b&token={for_a}"), None).await.status, 403);
    // A and B with a token for A only.
    assert_eq!(Sse::open(addr, &format!("topic=a&topic=b&token={for_a}"), None).await.status, 403);
    // Tampered: payload swapped, signature kept.
    let for_b = token(&["b"], 600, None, None, false);
    let forged = format!("{}.{}", for_b.split_once('.').unwrap().0, for_a.split_once('.').unwrap().1);
    assert_eq!(Sse::open(addr, &format!("topic=b&token={forged}"), None).await.status, 401);
    // Signed with the publisher secret instead.
    let wrong = sign(PUB.as_bytes(), &Claims { v: 1, t: vec!["a".into()], exp: unix_secs() + 60, sub: None, name: None, p: None, jti: None });
    assert_eq!(Sse::open(addr, &format!("topic=a&token={wrong}"), None).await.status, 401);
    // Expired.
    let old = sign(SUB.as_bytes(), &Claims { v: 1, t: vec!["a".into()], exp: unix_secs() - 1, sub: None, name: None, p: None, jti: None });
    assert_eq!(Sse::open(addr, &format!("topic=a&token={old}"), None).await.status, 401);
    // No token, no topic.
    assert_eq!(Sse::open(addr, "topic=a", None).await.status, 401);
    assert_eq!(Sse::open(addr, &format!("token={for_a}"), None).await.status, 400);
    // Valid.
    assert_eq!(Sse::open(addr, &format!("topic=a&token={for_a}"), None).await.status, 200);
    hub.stop().await;
}

#[tokio::test]
async fn stream_ends_with_auth_expired() {
    let (addr, hub) = start(|_| {}).await;
    let t = token(&["a"], 2, None, None, false);
    let mut sse = Sse::open(addr, &format!("topic=a&token={t}"), None).await;
    assert_eq!(sse.status, 200);
    let f = timeout(Duration::from_secs(4), sse.next()).await.unwrap().unwrap();
    assert_eq!(f.event.as_deref(), Some("auth-expired"));
    assert!(sse.next().await.is_none(), "stream closes after auth-expired");
    hub.stop().await;
}

#[tokio::test]
async fn publish_auth_and_validation() {
    let (addr, hub) = start(|c| c.max_body = 1024).await;
    let body = json!({"topic": "a", "event": "x", "data": 1}).to_string();
    assert_eq!(http(addr, "POST", "/publish", &[], &body).await.0, 401);
    assert_eq!(http(addr, "POST", "/publish", &[("Authorization", "Bearer nope")], &body).await.0, 401);
    let sub_auth = format!("Bearer {SUB}");
    assert_eq!(http(addr, "POST", "/publish", &[("Authorization", &sub_auth)], &body).await.0, 401);
    assert_eq!(publish(addr, json!({"topic": "", "data": 1})).await.0, 400);
    assert_eq!(publish(addr, json!({"topic": "a", "data": 1, "private": true})).await.0, 400);
    assert_eq!(publish(addr, json!({"topic": "a", "event": "x\ndata: forged"})).await.0, 400);
    assert_eq!(publish(addr, json!({"messages": []})).await.0, 400);
    assert_eq!(publish(addr, json!({"topic": "a", "data": "x".repeat(2048)})).await.0, 413);
    let (status, b) = publish(addr, json!({"messages": [{"topic": "a", "data": 1}, {"topic": "b", "event": "y", "data": 2}]})).await;
    assert_eq!(status, 200);
    let ids = b["ids"].as_array().unwrap();
    assert_eq!(ids.len(), 2);
    assert!(ids[1].as_u64() > ids[0].as_u64());

    assert_eq!(http(addr, "GET", "/stats", &[], "").await.0, 401);
    let auth = format!("Bearer {PUB}");
    let (status, stats) = http(addr, "GET", "/stats", &[("Authorization", &auth)], "").await;
    assert_eq!(status, 200);
    let stats: Value = serde_json::from_str(&stats).unwrap();
    assert_eq!(stats["buffered_events"], 2);
    assert_eq!(stats["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(http(addr, "GET", "/healthz", &[], "").await, (200, "ok".to_string()));
    hub.stop().await;
}

#[tokio::test]
async fn presence_set_expire_leave_with_token_identity() {
    let (addr, hub) = start(|c| {
        c.presence_ttl = 1;
        c.presence_rate = 5;
    })
    .await;
    let topic = "comments-pro:blog/post:typing";
    let watcher = token(&[topic], 600, Some("bob"), Some("Bob"), false);
    let mut sse = Sse::open(addr, &format!("topic={}&token={watcher}", enc(topic)), None).await;

    let andy = token(&[topic], 600, Some("andy"), Some("Andy Miller"), true);
    let post = |body: Value| async move { http(addr, "POST", "/presence", &[("Content-Type", "text/plain")], &body.to_string()).await };

    // A token without presence rights can't post.
    assert_eq!(post(json!({"token": watcher, "topic": topic, "client_id": "w1", "state": {"typing": true}})).await.0, 403);
    // Identity in the body is refused outright.
    assert_eq!(
        post(json!({"token": andy, "topic": topic, "client_id": "c1", "state": {}, "identity": {"sub": "root"}})).await.0,
        400
    );
    // A token for another topic can't post here.
    let elsewhere = token(&["comments-pro:other:typing"], 600, Some("andy"), None, true);
    assert_eq!(post(json!({"token": elsewhere, "topic": topic, "client_id": "c1", "state": {}})).await.0, 403);

    let (status, _) = post(json!({"token": andy, "topic": topic, "client_id": "c1", "state": {"typing": true, "parent_id": "p9"}})).await;
    assert_eq!(status, 200);
    let f = sse.next().await.unwrap();
    assert_eq!(f.event.as_deref(), Some("presence"));
    assert!(f.id.is_none(), "presence frames carry no id");
    let d = f.json();
    assert_eq!(d["identity"], json!({"sub": "andy", "name": "Andy Miller"}));
    assert_eq!(d["state"]["parent_id"], "p9");

    // Someone else can't reuse the client id.
    let eve = token(&[topic], 600, Some("eve"), Some("Andy Miller"), true);
    assert_eq!(post(json!({"token": eve, "topic": topic, "client_id": "c1", "leave": true})).await.0, 403);

    // Snapshot.
    let (status, snap) = http(addr, "GET", &format!("/presence?topic={}&token={watcher}", enc(topic)), &[], "").await;
    assert_eq!(status, 200);
    let snap: Value = serde_json::from_str(&snap).unwrap();
    assert_eq!(snap["entries"][0]["client_id"], "c1");
    assert_eq!(snap["entries"][0]["identity"]["sub"], "andy");

    // Leave.
    assert_eq!(post(json!({"token": andy, "topic": topic, "client_id": "c1", "leave": true})).await.0, 200);
    let d = sse.next().await.unwrap().json();
    assert_eq!(d["left"], true);
    assert_eq!(d["client_id"], "c1");

    // Expire: a 1 s TTL, swept within about a second after that.
    assert_eq!(post(json!({"token": andy, "topic": topic, "client_id": "c2", "state": {"typing": true}})).await.0, 200);
    assert!(sse.next().await.unwrap().json()["state"]["typing"] == true);
    let started = std::time::Instant::now();
    let d = sse.next().await.unwrap().json();
    assert_eq!(d["left"], true);
    assert_eq!(d["client_id"], "c2");
    assert!(started.elapsed() < Duration::from_secs(4));

    // Rate limit: the sixth post inside a second is refused, whatever
    // client id each one names: the limit is the token holder's.
    let mut codes = Vec::new();
    for i in 0..6 {
        codes.push(post(json!({"token": andy, "topic": topic, "client_id": format!("r{i}"), "state": {"typing": true}})).await.0);
    }
    assert_eq!(codes.iter().filter(|c| **c == 429).count(), 1, "{codes:?}");
    hub.stop().await;
}

#[tokio::test]
async fn one_guest_token_cannot_fill_presence() {
    let (addr, hub) = start(|c| {
        c.presence_per_holder = 4;
        c.presence_rate = 1_000;
    })
    .await;
    let topic = "comments-pro:blog/post:typing";
    let post = |body: Value| async move { http(addr, "POST", "/presence", &[], &body.to_string()).await.0 };
    // A guest token (no sub, its own jti) posting fresh client ids.
    let guest = token(&[topic], 600, None, Some("Guest"), true);
    let mut codes = Vec::new();
    for i in 0..10 {
        codes.push(post(json!({"token": guest, "topic": topic, "client_id": format!("g{i}"), "state": {}, "ttl": 300})).await);
    }
    assert_eq!(codes, [200, 200, 200, 200, 429, 429, 429, 429, 429, 429]);
    // Another guest token has its own allowance.
    let other = token(&[topic], 600, None, Some("Guest"), true);
    assert_eq!(post(json!({"token": other, "topic": topic, "client_id": "h0", "state": {}})).await, 200);
    let auth = format!("Bearer {PUB}");
    let stats: Value = serde_json::from_str(&http(addr, "GET", "/stats", &[("Authorization", &auth)], "").await.1).unwrap();
    assert_eq!(stats["presence_entries"], 5);
    hub.stop().await;
}

#[tokio::test]
async fn presence_snapshot_carries_revisions() {
    let (addr, hub) = start(|_| {}).await;
    let topic = "t:typing";
    let andy = token(&[topic], 600, Some("andy"), Some("Andy"), true);
    let mut sse = Sse::open(addr, &format!("topic={}&token={andy}", enc(topic)), None).await;
    let body = json!({"token": andy, "topic": topic, "client_id": "c1", "state": {"typing": true}}).to_string();
    assert_eq!(http(addr, "POST", "/presence", &[], &body).await.0, 200);
    let live = sse.next().await.unwrap().json();
    let (_, snap) = http(addr, "GET", &format!("/presence?topic={}&token={andy}", enc(topic)), &[], "").await;
    let snap: Value = serde_json::from_str(&snap).unwrap();
    assert!(snap["rev"].as_u64().unwrap() >= live["rev"].as_u64().unwrap());
    assert_eq!(snap["entries"][0]["rev"], live["rev"]);
    let body = json!({"token": andy, "topic": topic, "client_id": "c1", "leave": true}).to_string();
    assert_eq!(http(addr, "POST", "/presence", &[], &body).await.0, 200);
    let left = sse.next().await.unwrap().json();
    assert!(left["rev"].as_u64().unwrap() > snap["rev"].as_u64().unwrap());
    hub.stop().await;
}

#[tokio::test]
async fn shutdown_ends_streams_that_have_events_waiting() {
    let (addr, hub) = start(|_| {}).await;
    let t = token(&["a"], 600, None, None, false);
    // A client that isn't reading while big events pile up behind it.
    let mut sse = Sse::open(addr, &format!("topic=a&token={t}"), None).await;
    let big = "x".repeat(200_000);
    for _ in 0..300 {
        publish(addr, json!({"topic": "a", "data": big})).await;
    }
    let stopping = tokio::spawn(hub.stop_within(Duration::from_secs(5)));
    // Once it reads again, the stream ends instead of waiting for room in its queue.
    let mut n = 0usize;
    while sse.fill().await {
        n += 1;
        sse.buf.clear();
    }
    assert!(n > 0);
    assert!(stopping.await.unwrap(), "stopped within the grace period");
}

#[tokio::test]
async fn too_many_topics_and_connections() {
    let (addr, hub) = start(|c| {
        c.max_topics = 2;
        c.max_connections = 1;
    })
    .await;
    let t = token(&["a", "b", "c"], 600, None, None, false);
    assert_eq!(Sse::open(addr, &format!("topic=a&topic=b&topic=c&token={t}"), None).await.status, 400);
    let first = Sse::open(addr, &format!("topic=a&token={t}"), None).await;
    assert_eq!(first.status, 200);
    assert_eq!(Sse::open(addr, &format!("topic=b&token={t}"), None).await.status, 503);
    drop(first);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(Sse::open(addr, &format!("topic=b&token={t}"), None).await.status, 200);
    hub.stop().await;
}

#[tokio::test]
async fn keepalive_and_retry() {
    let (addr, hub) = start(|c| {
        c.keepalive = 1;
        c.retry_ms = 1234;
    })
    .await;
    let t = token(&["a"], 600, None, None, false);
    let mut sse = Sse::open(addr, &format!("topic=a&token={t}"), None).await;
    while !sse.buf.contains(": keepalive") {
        assert!(sse.fill().await, "stream ended before a keepalive");
    }
    assert!(sse.buf.starts_with("retry: 1234\n"), "{}", sse.buf);
    hub.stop().await;
}

#[cfg(unix)]
#[tokio::test]
async fn unix_socket_publishing() {
    use grav_sync_hub::hub::Hub;
    use grav_sync_hub::server::{AppState, socket_router};
    let cfg = Config::for_secrets(PUB, SUB);
    let hub = Hub::new(&cfg);
    let state = AppState::new(&cfg, hub.clone());
    let dir = std::env::temp_dir().join(format!("grav-sync-hub-test-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("hub.sock");
    let _ = std::fs::remove_file(&path);
    let listener = tokio::net::UnixListener::bind(&path).unwrap();
    tokio::spawn(axum::serve(listener, socket_router(state, &cfg)).into_future());

    let mut s = tokio::net::UnixStream::connect(&path).await.unwrap();
    let body = json!({"topic": "a", "event": "x", "data": 1}).to_string();
    let req = format!(
        "POST /publish HTTP/1.0\r\nHost: hub\r\nAuthorization: Bearer {PUB}\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).await.unwrap();
    assert!(out.starts_with("HTTP/1.0 200"), "{out}");
    assert_eq!(hub.stats().buffered_events, 1);

    // The socket serves no browser routes.
    let mut s = tokio::net::UnixStream::connect(&path).await.unwrap();
    s.write_all(b"GET /events?topic=a HTTP/1.0\r\nHost: hub\r\n\r\n").await.unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).await.unwrap();
    assert!(out.starts_with("HTTP/1.0 404"), "{out}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// The real binary, for startup and shutdown behaviour.
mod binary {
    use super::*;
    use std::process::{Command, Stdio};

    fn hub_cmd(listen: &str) -> Command {
        let mut c = Command::new(env!("CARGO_BIN_EXE_grav-sync-hub"));
        c.args(["--publisher-secret", PUB, "--subscriber-secret", SUB, "--listen", listen, "--log-level", "error"])
            .env_clear()
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        c
    }

    fn wait_exit(child: &mut std::process::Child, within: Duration) -> Option<std::process::ExitStatus> {
        let start = std::time::Instant::now();
        while start.elapsed() < within {
            if let Some(status) = child.try_wait().unwrap() {
                return Some(status);
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        None
    }

    #[test]
    fn a_taken_port_exits_non_zero_at_once() {
        let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = taken.local_addr().unwrap().to_string();
        let mut child = hub_cmd(&addr).spawn().unwrap();
        let status = wait_exit(&mut child, Duration::from_secs(5));
        if status.is_none() {
            let _ = child.kill();
        }
        let status = status.expect("hub kept running without a listener");
        assert!(!status.success());
        let mut err = String::new();
        std::io::Read::read_to_string(child.stderr.as_mut().unwrap(), &mut err).unwrap();
        assert!(err.contains("cannot listen"), "{err}");
    }

    #[cfg(feature = "tls")]
    #[test]
    fn a_missing_certificate_exits_non_zero_at_once() {
        let mut child = hub_cmd("127.0.0.1:0")
            .args(["--tls-cert", "/nonexistent/cert.pem", "--tls-key", "/nonexistent/key.pem"])
            .spawn()
            .unwrap();
        let status = wait_exit(&mut child, Duration::from_secs(5));
        if status.is_none() {
            let _ = child.kill();
        }
        assert!(!status.expect("hub kept running without TLS").success());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn sigterm_exits_within_the_grace_period_despite_a_stuck_client() {
        let port = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().port()
        };
        let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
        let mut child = hub_cmd(&addr.to_string()).args(["--shutdown-grace", "2"]).spawn().unwrap();
        let mut up = false;
        for _ in 0..100 {
            if TcpStream::connect(addr).await.is_ok() {
                up = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(up, "hub did not start");
        // A client that never reads, with megabytes queued behind it.
        let t = token(&["a"], 600, None, None, false);
        let _stuck = Sse::open(addr, &format!("topic=a&token={t}"), None).await;
        let big = "x".repeat(200_000);
        for _ in 0..300 {
            publish(addr, json!({"topic": "a", "data": big})).await;
        }
        let started = std::time::Instant::now();
        assert!(Command::new("kill").args(["-TERM", &child.id().to_string()]).status().unwrap().success());
        let status = wait_exit(&mut child, Duration::from_secs(8));
        if status.is_none() {
            let _ = child.kill();
        }
        let status = status.expect("hub did not exit after SIGTERM");
        assert!(status.success(), "{status:?}");
        assert!(started.elapsed() < Duration::from_secs(5), "took {:?}", started.elapsed());
    }
}
