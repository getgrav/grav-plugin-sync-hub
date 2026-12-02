//! Topics, replay buffers and presence, all in memory.
//!
//! Every published event gets a hub-wide id from one counter. The counter
//! starts at the boot time in milliseconds times 1000, so ids from a
//! previous run of the hub are always lower than anything this run hands
//! out; a client that comes back with one of them gets `reset`.
//!
//! Each open stream has its own bounded queue, and each topic keeps the
//! queues of the streams listening to it plus a ring buffer for replay. A
//! publish assigns the id, buffers the event and pushes it into every
//! listener's queue while holding the topic's lock, so a stream that
//! snapshots the buffer and registers under the same lock sees every event
//! exactly once, in order. Listeners never share a lock with each other: one
//! shared channel per topic made 5,000 listeners queue on its mutex.
//!
//! `floor` is the highest id that may be missing from a topic's buffer
//! (evicted, or published before the topic was last created). A client
//! resuming from an id below the floor of any of its topics gets `reset`.

use crate::config::Config;
use bytes::Bytes;
use serde::Serialize;
use serde_json::Value;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use std::sync::atomic::AtomicBool;
use tokio::sync::mpsc;

/// Capacity of each stream's queue. A stream this far behind is told to
/// `reset` instead of slowing publishers down.
const QUEUE_CAPACITY: usize = 256;
/// Presence posts allowed per client id per second.
const PRESENCE_RATE: u32 = 5;
/// Largest presence state, serialized.
pub const MAX_PRESENCE_STATE: usize = 2048;

pub fn unix_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

pub fn unix_secs() -> u64 {
    unix_ms() / 1000
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    // A panic while holding a lock leaves plain data behind; keep serving.
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// One frame on the wire, serialized once and shared by every subscriber.
#[derive(Debug)]
pub struct Event {
    /// None for presence frames, which are never replayed.
    pub id: Option<u64>,
    pub frame: Bytes,
    pub at: Instant,
    /// Sent by `close_streams()`: the stream that receives it ends.
    pub close: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Identity {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sub: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

#[derive(Debug, Clone)]
struct PresenceEntry {
    identity: Identity,
    state: Value,
    expires: Instant,
}

#[derive(Debug, Serialize)]
pub struct PresenceSnapshotEntry {
    pub client_id: String,
    pub identity: Identity,
    pub state: Value,
    pub expires_in: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PresenceError {
    /// The client id is held by someone with a different identity.
    NotOwner,
}

/// A stream's queue as a topic sees it.
struct Listener {
    tx: mpsc::Sender<Arc<Event>>,
    lagged: Arc<AtomicBool>,
}

struct TopicInner {
    buffer: VecDeque<Arc<Event>>,
    floor: u64,
    presence: HashMap<String, PresenceEntry>,
    listeners: HashMap<u64, Listener>,
    last_active: Instant,
}

impl TopicInner {
    /// Hand an event to every listener. A full queue marks its stream as
    /// lagged (it sends `reset` once it catches up); a closed one is dropped.
    fn fan_out(&mut self, ev: &Arc<Event>) {
        let mut gone = Vec::new();
        for (id, l) in &self.listeners {
            match l.tx.try_send(ev.clone()) {
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(_)) => l.lagged.store(true, Ordering::Release),
                Err(mpsc::error::TrySendError::Closed(_)) => gone.push(*id),
            }
        }
        for id in gone {
            self.listeners.remove(&id);
        }
    }
}

pub struct Topic {
    name: Arc<str>,
    inner: Mutex<TopicInner>,
    subscribers: AtomicUsize,
}

impl Topic {
    fn prune(&self, inner: &mut TopicInner, max_age: Duration, now: Instant) {
        while let Some(front) = inner.buffer.front() {
            if now.duration_since(front.at) <= max_age {
                break;
            }
            inner.floor = inner.floor.max(front.id.unwrap_or(0));
            inner.buffer.pop_front();
        }
    }
}

pub struct Subscription {
    pub replay: Vec<Arc<Event>>,
    pub reset: bool,
    /// Live events for every subscribed topic.
    pub rx: mpsc::Receiver<Arc<Event>>,
    /// Set when the queue overflowed and events were dropped.
    pub lagged: Arc<AtomicBool>,
    pub guard: SubscriberGuard,
}

/// Keeps a topic alive while someone listens to it, and takes the stream's
/// queue off its topics when the stream ends.
pub struct SubscriberGuard {
    id: u64,
    topics: Vec<Arc<Topic>>,
}

impl Drop for SubscriberGuard {
    fn drop(&mut self) {
        let now = Instant::now();
        for t in &self.topics {
            let mut inner = lock(&t.inner);
            inner.listeners.remove(&self.id);
            inner.last_active = now;
            drop(inner);
            t.subscribers.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

/// Counts an open event stream.
pub struct ConnectionGuard {
    hub: Arc<Hub>,
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        self.hub.connections.fetch_sub(1, Ordering::AcqRel);
    }
}

#[derive(Debug, Serialize)]
pub struct Stats {
    pub version: &'static str,
    pub uptime_seconds: u64,
    pub connections: usize,
    pub topics: usize,
    pub subscriptions: usize,
    pub buffered_events: usize,
    pub presence_entries: usize,
    pub last_id: u64,
}

pub struct Hub {
    pub replay_size: usize,
    pub replay_max_age: Duration,
    pub presence_ttl: Duration,
    pub max_connections: usize,
    seq: AtomicU64,
    next_stream: AtomicU64,
    topics: Mutex<HashMap<Arc<str>, Arc<Topic>>>,
    connections: AtomicUsize,
    rate: Mutex<HashMap<String, (Instant, u32)>>,
    started: Instant,
}

impl Hub {
    pub fn new(cfg: &Config) -> Arc<Hub> {
        Arc::new(Hub {
            replay_size: cfg.replay_size,
            replay_max_age: cfg.replay_max_age(),
            presence_ttl: cfg.presence_ttl(),
            max_connections: cfg.max_connections,
            seq: AtomicU64::new(unix_ms().saturating_mul(1000)),
            next_stream: AtomicU64::new(1),
            topics: Mutex::new(HashMap::new()),
            connections: AtomicUsize::new(0),
            rate: Mutex::new(HashMap::new()),
            started: Instant::now(),
        })
    }

    pub fn last_id(&self) -> u64 {
        self.seq.load(Ordering::Acquire)
    }

    /// Get or create a topic. `subscribe` bumps the subscriber count while
    /// the map is locked, so the sweeper can't drop a topic someone is
    /// about to listen to.
    fn topic(&self, name: &str, subscribe: bool) -> Arc<Topic> {
        let mut topics = lock(&self.topics);
        let t = match topics.get(name) {
            Some(t) => t.clone(),
            None => {
                let name: Arc<str> = Arc::from(name);
                let t = Arc::new(Topic {
                    name: name.clone(),
                    inner: Mutex::new(TopicInner {
                        buffer: VecDeque::new(),
                        floor: self.last_id(),
                        presence: HashMap::new(),
                        listeners: HashMap::new(),
                        last_active: Instant::now(),
                    }),
                    subscribers: AtomicUsize::new(0),
                });
                topics.insert(name, t.clone());
                t
            }
        };
        if subscribe {
            t.subscribers.fetch_add(1, Ordering::AcqRel);
        }
        t
    }

    /// Take a connection slot, or None when the hub is full.
    pub fn connect(self: &Arc<Self>) -> Option<ConnectionGuard> {
        let n = self.connections.fetch_add(1, Ordering::AcqRel);
        let guard = ConnectionGuard { hub: self.clone() };
        if n >= self.max_connections {
            return None; // guard drops and gives the slot back
        }
        Some(guard)
    }

    /// Publish one event and return its id.
    pub fn publish(&self, topic: &str, event: &str, data: &Value) -> u64 {
        let ts = unix_ms();
        // Serialized before taking the lock; only the id is added under it.
        let body = serde_json::json!({ "topic": topic, "event": event, "data": data, "ts": ts }).to_string();
        let t = self.topic(topic, false);
        let now = Instant::now();
        let mut inner = lock(&t.inner);
        let id = self.seq.fetch_add(1, Ordering::AcqRel) + 1;
        let mut frame = String::with_capacity(body.len() + 32);
        frame.push_str("id: ");
        frame.push_str(&id.to_string());
        frame.push_str("\ndata: ");
        frame.push_str(&body);
        frame.push_str("\n\n");
        let ev = Arc::new(Event { id: Some(id), frame: Bytes::from(frame), at: now, close: false });
        inner.buffer.push_back(ev.clone());
        while inner.buffer.len() > self.replay_size {
            if let Some(old) = inner.buffer.pop_front() {
                inner.floor = inner.floor.max(old.id.unwrap_or(0));
            }
        }
        t.prune(&mut inner, self.replay_max_age, now);
        inner.last_active = now;
        inner.fan_out(&ev);
        id
    }

    /// Subscribe to topics, replaying everything after `last_id` when given.
    pub fn subscribe(&self, topics: &[String], last_id: Option<u64>) -> Subscription {
        let now = Instant::now();
        let mut replay = Vec::new();
        let mut reset = false;
        let (tx, rx) = mpsc::channel(QUEUE_CAPACITY);
        let lagged = Arc::new(AtomicBool::new(false));
        let stream_id = self.next_stream.fetch_add(1, Ordering::Relaxed);
        let mut held = Vec::with_capacity(topics.len());
        let current = self.last_id();
        if let Some(last) = last_id {
            // An id this hub hasn't handed out yet came from another run.
            if last > current {
                reset = true;
            }
        }
        for name in topics {
            let t = self.topic(name, true);
            {
                let mut inner = lock(&t.inner);
                t.prune(&mut inner, self.replay_max_age, now);
                inner.last_active = now;
                inner.listeners.insert(stream_id, Listener { tx: tx.clone(), lagged: lagged.clone() });
                if let Some(last) = last_id {
                    if last < inner.floor {
                        reset = true;
                    }
                    replay.extend(inner.buffer.iter().filter(|e| e.id.unwrap_or(0) > last).cloned());
                }
            }
            held.push(t);
        }
        replay.sort_by_key(|e| e.id);
        Subscription { replay, reset, rx, lagged, guard: SubscriberGuard { id: stream_id, topics: held } }
    }

    /// One presence post per client id may come through every 1/PRESENCE_RATE s on average.
    pub fn check_rate(&self, client_id: &str) -> bool {
        let now = Instant::now();
        let mut rate = lock(&self.rate);
        let entry = rate.entry(client_id.to_string()).or_insert((now, 0));
        if now.duration_since(entry.0) >= Duration::from_secs(1) {
            *entry = (now, 0);
        }
        entry.1 += 1;
        entry.1 <= PRESENCE_RATE
    }

    fn presence_frame(topic: &str, client_id: &str, identity: &Identity, state: Option<&Value>) -> Arc<Event> {
        let body = match state {
            Some(state) => serde_json::json!({ "topic": topic, "client_id": client_id, "identity": identity, "state": state }),
            None => serde_json::json!({ "topic": topic, "client_id": client_id, "identity": identity, "left": true }),
        };
        let frame = format!("event: presence\ndata: {body}\n\n");
        Arc::new(Event { id: None, frame: Bytes::from(frame), at: Instant::now(), close: false })
    }

    /// Set a client's presence state. Fans out only when something changed,
    /// so a heartbeat that repeats the same state just extends the expiry.
    pub fn set_presence(
        &self,
        topic: &str,
        client_id: &str,
        identity: Identity,
        state: Value,
        ttl: Duration,
    ) -> Result<(), PresenceError> {
        let t = self.topic(topic, false);
        let mut inner = lock(&t.inner);
        let now = Instant::now();
        let changed = match inner.presence.get(client_id) {
            Some(e) if e.identity.sub != identity.sub => return Err(PresenceError::NotOwner),
            Some(e) => e.state != state || e.identity != identity || e.expires <= now,
            None => true,
        };
        let frame = changed.then(|| Self::presence_frame(topic, client_id, &identity, Some(&state)));
        inner.presence.insert(client_id.to_string(), PresenceEntry { identity, state, expires: now + ttl });
        inner.last_active = now;
        if let Some(frame) = frame {
            inner.fan_out(&frame);
        }
        Ok(())
    }

    pub fn leave_presence(&self, topic: &str, client_id: &str, identity: &Identity) -> Result<(), PresenceError> {
        let t = self.topic(topic, false);
        let mut inner = lock(&t.inner);
        match inner.presence.get(client_id) {
            None => return Ok(()),
            Some(e) if e.identity.sub != identity.sub => return Err(PresenceError::NotOwner),
            Some(_) => {}
        }
        if let Some(e) = inner.presence.remove(client_id) {
            inner.last_active = Instant::now();
            let frame = Self::presence_frame(topic, client_id, &e.identity, None);
            inner.fan_out(&frame);
        }
        Ok(())
    }

    pub fn presence_snapshot(&self, topic: &str) -> Vec<PresenceSnapshotEntry> {
        let t = match lock(&self.topics).get(topic) {
            Some(t) => t.clone(),
            None => return Vec::new(),
        };
        let inner = lock(&t.inner);
        let now = Instant::now();
        let mut out: Vec<_> = inner
            .presence
            .iter()
            .filter(|(_, e)| e.expires > now)
            .map(|(id, e)| PresenceSnapshotEntry {
                client_id: id.clone(),
                identity: e.identity.clone(),
                state: e.state.clone(),
                expires_in: e.expires.duration_since(now).as_secs(),
            })
            .collect();
        out.sort_by(|a, b| a.client_id.cmp(&b.client_id));
        out
    }

    /// Expire presence (sending `left`), age out replay buffers, and with
    /// `collect` set drop topics nobody uses any more.
    pub fn sweep(&self, collect: bool) {
        let now = Instant::now();
        let topics: Vec<Arc<Topic>> = lock(&self.topics).values().cloned().collect();
        for t in &topics {
            let mut inner = lock(&t.inner);
            let expired: Vec<(String, Identity)> = inner
                .presence
                .iter()
                .filter(|(_, e)| e.expires <= now)
                .map(|(id, e)| (id.clone(), e.identity.clone()))
                .collect();
            for (id, identity) in expired {
                inner.presence.remove(&id);
                let frame = Self::presence_frame(&t.name, &id, &identity, None);
                inner.fan_out(&frame);
            }
            t.prune(&mut inner, self.replay_max_age, now);
        }
        if collect {
            let mut map = lock(&self.topics);
            map.retain(|_, t| {
                if t.subscribers.load(Ordering::Acquire) > 0 {
                    return true;
                }
                let inner = lock(&t.inner);
                !(inner.buffer.is_empty()
                    && inner.presence.is_empty()
                    && now.duration_since(inner.last_active) >= self.replay_max_age)
            });
            drop(map);
            lock(&self.rate).retain(|_, (start, _)| now.duration_since(*start) < Duration::from_secs(5));
        }
    }

    /// End every open event stream (on shutdown). Goes through the topics'
    /// own channels, so streams need no extra shutdown signal of their own.
    pub fn close_streams(&self) {
        let topics: Vec<Arc<Topic>> = lock(&self.topics).values().cloned().collect();
        let close = Arc::new(Event { id: None, frame: Bytes::new(), at: Instant::now(), close: true });
        for t in topics {
            lock(&t.inner).fan_out(&close);
        }
    }

    pub fn stats(&self) -> Stats {
        let topics: Vec<Arc<Topic>> = lock(&self.topics).values().cloned().collect();
        let (mut buffered, mut presence, mut subs) = (0, 0, 0);
        for t in &topics {
            let inner = lock(&t.inner);
            buffered += inner.buffer.len();
            presence += inner.presence.len();
            subs += t.subscribers.load(Ordering::Relaxed);
        }
        Stats {
            version: env!("CARGO_PKG_VERSION"),
            uptime_seconds: self.started.elapsed().as_secs(),
            connections: self.connections.load(Ordering::Relaxed),
            topics: topics.len(),
            subscriptions: subs,
            buffered_events: buffered,
            presence_entries: presence,
            last_id: self.last_id(),
        }
    }

    pub fn topic_count(&self) -> usize {
        lock(&self.topics).len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn hub_with(replay: usize, max_age: u64, ttl: u64) -> Arc<Hub> {
        let mut cfg = Config::for_secrets("publisher-secret-123", "subscriber-secret-456");
        cfg.replay_size = replay;
        cfg.replay_max_age = max_age;
        cfg.presence_ttl = ttl;
        Hub::new(&cfg)
    }

    fn frame(e: &Event) -> String {
        String::from_utf8(e.frame.to_vec()).unwrap()
    }

    fn ids(sub: &Subscription) -> Vec<u64> {
        sub.replay.iter().map(|e| e.id.unwrap()).collect()
    }

    #[test]
    fn ids_increase_and_start_after_boot_time() {
        let hub = hub_with(10, 600, 30);
        let before = unix_ms() * 1000;
        let a = hub.publish("a", "x", &json!(1));
        let b = hub.publish("b", "x", &json!(2));
        assert!(a >= before.saturating_sub(10_000_000));
        assert!(b > a);
    }

    #[test]
    fn frame_format() {
        let hub = hub_with(10, 600, 30);
        let id = hub.publish("comments-pro:blog/post", "comment.created", &json!({"id": "c1"}));
        let sub = hub.subscribe(&["comments-pro:blog/post".into()], Some(id - 1));
        let f = frame(&sub.replay[0]);
        assert!(f.starts_with(&format!("id: {id}\ndata: {{")), "{f}");
        assert!(f.ends_with("\n\n"));
        let data: Value = serde_json::from_str(f.lines().nth(1).unwrap().strip_prefix("data: ").unwrap()).unwrap();
        assert_eq!(data["topic"], "comments-pro:blog/post");
        assert_eq!(data["event"], "comment.created");
        assert_eq!(data["data"]["id"], "c1");
        assert!(data["ts"].as_u64().unwrap() > 0);
    }

    #[test]
    fn replay_is_ordered_across_topics_and_scoped() {
        let hub = hub_with(10, 600, 30);
        let start = hub.last_id();
        let _sub = hub.subscribe(&["a".into(), "b".into()], None); // creates both topics
        let a1 = hub.publish("a", "x", &json!(1));
        let b1 = hub.publish("b", "x", &json!(2));
        let c1 = hub.publish("c", "x", &json!(3));
        let a2 = hub.publish("a", "x", &json!(4));
        let sub = hub.subscribe(&["b".into(), "a".into()], Some(start));
        assert!(!sub.reset);
        assert_eq!(ids(&sub), vec![a1, b1, a2]);
        assert!(!ids(&sub).contains(&c1));
        let sub = hub.subscribe(&["a".into(), "b".into()], Some(b1));
        assert_eq!(ids(&sub), vec![a2]);
    }

    #[test]
    fn reset_when_resuming_before_the_buffer() {
        let hub = hub_with(3, 600, 30);
        let _keep = hub.subscribe(&["a".into()], None);
        let first = hub.publish("a", "x", &json!(0));
        let ids_published: Vec<u64> = (1..=5).map(|i| hub.publish("a", "x", &json!(i))).collect();
        // The buffer holds the last three; resuming from the first id lost events.
        let sub = hub.subscribe(&["a".into()], Some(first));
        assert!(sub.reset);
        assert_eq!(ids(&sub), ids_published[2..].to_vec());
        // Resuming from the oldest buffered event's predecessor is fine.
        let sub = hub.subscribe(&["a".into()], Some(ids_published[1]));
        assert!(!sub.reset);
        assert_eq!(ids(&sub), ids_published[2..].to_vec());
    }

    #[test]
    fn reset_for_ids_from_another_run() {
        let hub = hub_with(10, 600, 30);
        hub.publish("a", "x", &json!(1));
        // From the future: another hub process handed it out.
        assert!(hub.subscribe(&["a".into()], Some(hub.last_id() + 100)).reset);
        // From the past: older than the topic itself.
        let other = hub_with(10, 600, 30);
        assert!(other.subscribe(&["a".into()], Some(1)).reset);
    }

    #[test]
    fn reset_when_events_aged_out() {
        let hub = hub_with(10, 0, 30);
        let _keep = hub.subscribe(&["a".into()], None);
        let id = hub.publish("a", "x", &json!(1));
        let id2 = hub.publish("a", "x", &json!(2));
        std::thread::sleep(Duration::from_millis(5));
        let sub = hub.subscribe(&["a".into()], Some(id));
        assert!(sub.reset);
        assert!(sub.replay.is_empty());
        assert!(id2 > id);
    }

    #[test]
    fn live_delivery_after_snapshot_has_no_gap_or_duplicate() {
        let hub = hub_with(10, 600, 30);
        let a1 = hub.publish("a", "x", &json!(1));
        let mut sub = hub.subscribe(&["a".into()], Some(a1 - 1));
        let a2 = hub.publish("a", "x", &json!(2));
        assert_eq!(ids(&sub), vec![a1]);
        let live = sub.rx.try_recv().unwrap();
        assert_eq!(live.id, Some(a2));
        assert!(sub.rx.try_recv().is_err());
    }

    #[test]
    fn a_full_queue_marks_the_stream_lagged_without_blocking() {
        let hub = hub_with(10, 600, 30);
        let mut sub = hub.subscribe(&["a".into()], None);
        for i in 0..QUEUE_CAPACITY + 5 {
            hub.publish("a", "x", &json!(i));
        }
        assert!(sub.lagged.load(Ordering::Acquire));
        let mut n = 0;
        while sub.rx.try_recv().is_ok() {
            n += 1;
        }
        assert_eq!(n, QUEUE_CAPACITY);
    }

    #[test]
    fn a_closed_stream_leaves_its_topics() {
        let hub = hub_with(10, 600, 30);
        let sub = hub.subscribe(&["a".into(), "b".into()], None);
        assert_eq!(hub.stats().subscriptions, 2);
        drop(sub);
        assert_eq!(hub.stats().subscriptions, 0);
        hub.publish("a", "x", &json!(1));
    }

    #[test]
    fn presence_identity_and_ownership() {
        let hub = hub_with(10, 600, 30);
        let mut sub = hub.subscribe(&["t".into()], None);
        let andy = Identity { sub: Some("andy".into()), name: Some("Andy".into()) };
        let eve = Identity { sub: Some("eve".into()), name: Some("Andy".into()) };
        hub.set_presence("t", "c1", andy.clone(), json!({"typing": true}), Duration::from_secs(30)).unwrap();
        let f = frame(&sub.rx.try_recv().unwrap());
        assert!(f.starts_with("event: presence\n"));
        let data: Value = serde_json::from_str(f.lines().nth(1).unwrap().strip_prefix("data: ").unwrap()).unwrap();
        assert_eq!(data["identity"], json!({"sub": "andy", "name": "Andy"}));
        assert_eq!(data["state"], json!({"typing": true}));
        // Same state again: no new frame.
        hub.set_presence("t", "c1", andy.clone(), json!({"typing": true}), Duration::from_secs(30)).unwrap();
        assert!(sub.rx.try_recv().is_err());
        // Someone else can't take over or remove the entry.
        assert_eq!(
            hub.set_presence("t", "c1", eve.clone(), json!({"typing": false}), Duration::from_secs(30)),
            Err(PresenceError::NotOwner)
        );
        assert_eq!(hub.leave_presence("t", "c1", &eve), Err(PresenceError::NotOwner));
        let snap = hub.presence_snapshot("t");
        assert_eq!(snap.len(), 1);
        assert_eq!(snap[0].identity, andy);
        hub.leave_presence("t", "c1", &andy).unwrap();
        let f = frame(&sub.rx.try_recv().unwrap());
        assert!(f.contains(r#""left":true"#));
        assert!(hub.presence_snapshot("t").is_empty());
    }

    #[test]
    fn presence_expires_with_left() {
        let hub = hub_with(10, 600, 30);
        let mut sub = hub.subscribe(&["t".into()], None);
        let who = Identity { sub: None, name: Some("Guest".into()) };
        hub.set_presence("t", "c1", who, json!({"typing": true}), Duration::from_millis(1)).unwrap();
        let _ = sub.rx.try_recv().unwrap();
        std::thread::sleep(Duration::from_millis(5));
        hub.sweep(false);
        let f = frame(&sub.rx.try_recv().unwrap());
        assert!(f.contains(r#""left":true"#) && f.contains(r#""client_id":"c1""#), "{f}");
        assert!(hub.presence_snapshot("t").is_empty());
    }

    #[test]
    fn presence_events_have_no_id_and_are_not_replayed() {
        let hub = hub_with(10, 600, 30);
        let start = hub.last_id();
        let who = Identity { sub: Some("a".into()), name: None };
        hub.set_presence("t", "c1", who, json!({}), Duration::from_secs(30)).unwrap();
        assert!(hub.subscribe(&["t".into()], Some(start)).replay.is_empty());
    }

    #[test]
    fn rate_limit() {
        let hub = hub_with(10, 600, 30);
        for _ in 0..PRESENCE_RATE {
            assert!(hub.check_rate("c1"));
        }
        assert!(!hub.check_rate("c1"));
        assert!(hub.check_rate("c2"));
    }

    #[test]
    fn topics_are_collected_when_unused() {
        let hub = hub_with(10, 0, 30);
        {
            let _sub = hub.subscribe(&["a".into()], None);
            hub.sweep(true);
            assert_eq!(hub.topic_count(), 1, "kept while subscribed");
        }
        hub.publish("b", "x", &json!(1));
        std::thread::sleep(Duration::from_millis(5));
        hub.sweep(true);
        assert_eq!(hub.topic_count(), 0);
    }

    #[test]
    fn connection_limit() {
        let mut cfg = Config::for_secrets("publisher-secret-123", "subscriber-secret-456");
        cfg.max_connections = 2;
        let hub = Hub::new(&cfg);
        let a = hub.connect().unwrap();
        let _b = hub.connect().unwrap();
        assert!(hub.connect().is_none());
        drop(a);
        assert!(hub.connect().is_some());
    }
}
