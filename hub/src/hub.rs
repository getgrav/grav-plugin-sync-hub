//! Topics, replay buffers and presence, all in memory.
//!
//! Every published event gets a hub-wide id from one counter. The counter
//! starts at the boot time in milliseconds times 1000, so ids from a
//! previous run of the hub are always lower than anything this run hands
//! out; a client that comes back with one of them gets `reset`.
//!
//! Each open stream has its own bounded queue, and each topic keeps the
//! queues of the streams listening to it plus a ring buffer for replay.
//!
//! Ordering: one hub-wide sequencer lock is held while a publish takes its
//! id, buffers the event and pushes it into every listener's queue, and
//! while a new stream takes its replay snapshot and registers its queue on
//! all of its topics. So every queue receives events in id order, a
//! snapshot holds exactly the ids up to some point and the queue exactly
//! the ids after it, and a stream never delivers an id lower than one it
//! has already delivered, across all of its topics. Listeners still never
//! share a lock with each other: one shared channel per topic made 5,000
//! listeners queue on its mutex.
//!
//! `floor` is the highest id that may be missing from a topic's buffer
//! (evicted, or published before the topic was last created). A client
//! resuming from an id below the floor of any of its topics gets `reset`.
//!
//! Topics are looked up through `TopicRef` handles, counted while the map is
//! locked; the collector only drops topics nobody holds, so a publish or
//! presence change can never land in a topic that was just collected.
//!
//! Presence changes carry a revision from a second hub-wide counter, taken
//! under the topic's lock, so within a topic revisions follow the order of
//! the frames, and a snapshot's revision tells a client which live changes
//! it already includes.

use crate::config::Config;
use bytes::Bytes;
use serde::Serialize;
use serde_json::Value;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{mpsc, watch};

/// Capacity of each stream's queue. A stream this far behind is told to
/// `reset` instead of slowing publishers down.
pub const QUEUE_CAPACITY: usize = 256;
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
    /// Who the entry counts against (see `Hub::set_presence`).
    holder: Arc<str>,
    state: Value,
    expires: Instant,
    rev: u64,
}

#[derive(Debug, Serialize)]
pub struct PresenceSnapshotEntry {
    pub client_id: String,
    pub identity: Identity,
    pub state: Value,
    pub expires_in: u64,
    /// Revision of the entry's last change.
    pub rev: u64,
}

#[derive(Debug, Serialize)]
pub struct PresenceSnapshot {
    /// Every change to this topic up to this revision is in the snapshot.
    pub rev: u64,
    pub entries: Vec<PresenceSnapshotEntry>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PresenceError {
    /// The client id is held by someone with a different identity.
    NotOwner,
    /// A per-holder, per-topic or hub-wide entry limit is reached.
    TooMany,
}

/// Presence limits. Every one is at least 1.
#[derive(Debug, Clone, Copy)]
pub struct PresenceLimits {
    /// Posts per holder per second.
    pub rate: u32,
    /// Entries one holder may keep, over all topics.
    pub per_holder: usize,
    /// Entries one topic may keep.
    pub per_topic: usize,
    /// Entries the whole hub may keep.
    pub total: usize,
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
    /// lagged (it drops its backlog and sends `reset`); a closed one is dropped.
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
    /// Open `TopicRef` handles. Changed only while the topic map is locked.
    refs: AtomicUsize,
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

/// A topic in use. While one exists the collector leaves the topic in the map.
pub struct TopicRef {
    topic: Arc<Topic>,
    hub_topics: Arc<Mutex<HashMap<Arc<str>, Arc<Topic>>>>,
}

impl std::ops::Deref for TopicRef {
    type Target = Topic;
    fn deref(&self) -> &Topic {
        &self.topic
    }
}

impl Drop for TopicRef {
    fn drop(&mut self) {
        // Under the map lock, like the increment, so the collector sees a
        // consistent count.
        let _map = lock(&self.hub_topics);
        self.topic.refs.fetch_sub(1, Ordering::AcqRel);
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

/// Keeps a stream's topics alive, and takes its queue off them when the stream ends.
pub struct SubscriberGuard {
    id: u64,
    topics: Vec<TopicRef>,
}

impl Drop for SubscriberGuard {
    fn drop(&mut self) {
        let now = Instant::now();
        for t in &self.topics {
            let mut inner = lock(&t.inner);
            inner.listeners.remove(&self.id);
            inner.last_active = now;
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
    pub presence_holders: usize,
    pub last_id: u64,
}

/// Presence bookkeeping for one holder.
#[derive(Default)]
struct Holder {
    window: Option<Instant>,
    posts: u32,
    entries: usize,
}

#[derive(Default)]
struct Holders {
    map: HashMap<Arc<str>, Holder>,
    total: usize,
}

impl Holders {
    fn release(&mut self, holder: &str) {
        if let Some(h) = self.map.get_mut(holder) {
            h.entries = h.entries.saturating_sub(1);
        }
        self.total = self.total.saturating_sub(1);
    }
}

pub struct Hub {
    pub replay_size: usize,
    pub replay_max_age: Duration,
    pub presence_ttl: Duration,
    pub max_connections: usize,
    pub presence_limits: PresenceLimits,
    /// Last id handed out. Written only under `sequencer`.
    seq: AtomicU64,
    /// Held while ids are assigned and fanned out, and while streams register.
    sequencer: Mutex<()>,
    presence_rev: AtomicU64,
    next_stream: AtomicU64,
    topics: Arc<Mutex<HashMap<Arc<str>, Arc<Topic>>>>,
    connections: AtomicUsize,
    holders: Mutex<Holders>,
    shutdown: watch::Sender<bool>,
    started: Instant,
}

impl Hub {
    pub fn new(cfg: &Config) -> Arc<Hub> {
        let boot = unix_ms().saturating_mul(1000);
        Arc::new(Hub {
            replay_size: cfg.replay_size,
            replay_max_age: cfg.replay_max_age(),
            presence_ttl: cfg.presence_ttl(),
            max_connections: cfg.max_connections,
            presence_limits: cfg.presence_limits(),
            seq: AtomicU64::new(boot),
            sequencer: Mutex::new(()),
            presence_rev: AtomicU64::new(boot),
            next_stream: AtomicU64::new(1),
            topics: Arc::new(Mutex::new(HashMap::new())),
            connections: AtomicUsize::new(0),
            holders: Mutex::new(Holders::default()),
            shutdown: watch::channel(false).0,
            started: Instant::now(),
        })
    }

    pub fn last_id(&self) -> u64 {
        self.seq.load(Ordering::Acquire)
    }

    /// Get or create a topic, held until the handle drops.
    pub(crate) fn topic(&self, name: &str) -> TopicRef {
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
                    refs: AtomicUsize::new(0),
                });
                topics.insert(name, t.clone());
                t
            }
        };
        t.refs.fetch_add(1, Ordering::AcqRel);
        TopicRef { topic: t, hub_topics: self.topics.clone() }
    }

    /// Take a connection slot, or None when the hub is full or shutting down.
    pub fn connect(self: &Arc<Self>) -> Option<ConnectionGuard> {
        let n = self.connections.fetch_add(1, Ordering::AcqRel);
        let guard = ConnectionGuard { hub: self.clone() };
        if n >= self.max_connections || self.is_shutting_down() {
            return None; // guard drops and gives the slot back
        }
        Some(guard)
    }

    /// Publish one event and return its id.
    pub fn publish(&self, topic: &str, event: &str, data: &Value) -> u64 {
        let ts = unix_ms();
        // Serialized before taking any lock; only the id is added under it.
        let body = serde_json::json!({ "topic": topic, "event": event, "data": data, "ts": ts }).to_string();
        let t = self.topic(topic);
        let _order = lock(&self.sequencer);
        let id = self.seq.load(Ordering::Acquire) + 1;
        let mut frame = String::with_capacity(body.len() + 32);
        frame.push_str("id: ");
        frame.push_str(&id.to_string());
        frame.push_str("\ndata: ");
        frame.push_str(&body);
        frame.push_str("\n\n");
        let now = Instant::now();
        let ev = Arc::new(Event { id: Some(id), frame: Bytes::from(frame), at: now });
        let mut inner = lock(&t.inner);
        self.seq.store(id, Ordering::Release);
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
        let (tx, rx) = mpsc::channel(QUEUE_CAPACITY);
        let lagged = Arc::new(AtomicBool::new(false));
        let stream_id = self.next_stream.fetch_add(1, Ordering::Relaxed);
        let held: Vec<TopicRef> = topics.iter().map(|name| self.topic(name)).collect();
        let mut replay = Vec::new();
        let mut reset = false;
        {
            // No publish can run between the snapshots of the topics and the
            // registration of the queue: everything up to `current` is in
            // the snapshot (or reported missing by a reset), everything
            // after it goes to the queue, in order.
            let _order = lock(&self.sequencer);
            let now = Instant::now();
            let current = self.last_id();
            // An id this hub hasn't handed out yet came from another run.
            if last_id.is_some_and(|last| last > current) {
                reset = true;
            }
            for t in &held {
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
        }
        replay.sort_by_key(|e| e.id);
        Subscription { replay, reset, rx, lagged, guard: SubscriberGuard { id: stream_id, topics: held } }
    }

    /// Count a presence post against its holder; false when over the rate.
    pub fn check_rate(&self, holder: &str) -> bool {
        let now = Instant::now();
        let mut holders = lock(&self.holders);
        let h = holders.map.entry(Arc::from(holder)).or_default();
        if h.window.is_none_or(|w| now.duration_since(w) >= Duration::from_secs(1)) {
            h.window = Some(now);
            h.posts = 0;
        }
        h.posts += 1;
        h.posts <= self.presence_limits.rate
    }

    fn presence_frame(topic: &str, client_id: &str, identity: &Identity, state: Option<&Value>, rev: u64) -> Arc<Event> {
        let body = match state {
            Some(state) => serde_json::json!({ "topic": topic, "client_id": client_id, "identity": identity, "state": state, "rev": rev }),
            None => serde_json::json!({ "topic": topic, "client_id": client_id, "identity": identity, "left": true, "rev": rev }),
        };
        let frame = format!("event: presence\ndata: {body}\n\n");
        Arc::new(Event { id: None, frame: Bytes::from(frame), at: Instant::now() })
    }

    fn next_presence_rev(&self) -> u64 {
        self.presence_rev.fetch_add(1, Ordering::AcqRel) + 1
    }

    /// Set a client's presence state. Fans out only when something changed,
    /// so a heartbeat that repeats the same state just extends the expiry.
    ///
    /// `holder` is who the entry counts against: the token's `sub`, or for
    /// guests the token's own id. It is never taken from the request body.
    pub fn set_presence(
        &self,
        topic: &str,
        client_id: &str,
        identity: Identity,
        holder: &str,
        state: Value,
        ttl: Duration,
    ) -> Result<(), PresenceError> {
        let limits = self.presence_limits;
        let t = self.topic(topic);
        let mut inner = lock(&t.inner);
        let now = Instant::now();
        let existing = inner.presence.get(client_id);
        if existing.is_some_and(|e| e.identity.sub != identity.sub) {
            return Err(PresenceError::NotOwner);
        }
        let old_holder = existing.map(|e| e.holder.clone());
        let changed = match existing {
            Some(e) => e.state != state || e.identity != identity || e.expires <= now,
            None => true,
        };
        let rev = existing.map(|e| e.rev).unwrap_or(0);
        if existing.is_none() && inner.presence.len() >= limits.per_topic {
            return Err(PresenceError::TooMany);
        }
        let holder: Arc<str> = match &old_holder {
            Some(old) if &**old == holder => old.clone(),
            _ => {
                // A new entry, or one a guest carries over to a fresh token:
                // the new holder takes it on, within its limits.
                let mut holders = lock(&self.holders);
                let fresh = old_holder.is_none();
                let at_total = fresh && holders.total >= limits.total;
                let key: Arc<str> = Arc::from(holder);
                let h = holders.map.entry(key.clone()).or_default();
                if at_total || h.entries >= limits.per_holder {
                    return Err(PresenceError::TooMany);
                }
                h.entries += 1;
                holders.total += 1;
                if let Some(old) = &old_holder {
                    holders.release(old);
                }
                key
            }
        };
        let rev = if changed { self.next_presence_rev() } else { rev };
        let frame = changed.then(|| Self::presence_frame(topic, client_id, &identity, Some(&state), rev));
        inner.presence.insert(client_id.to_string(), PresenceEntry { identity, holder, state, expires: now + ttl, rev });
        inner.last_active = now;
        if let Some(frame) = frame {
            inner.fan_out(&frame);
        }
        Ok(())
    }

    pub fn leave_presence(&self, topic: &str, client_id: &str, identity: &Identity) -> Result<(), PresenceError> {
        let Some(t) = self.existing_topic(topic) else { return Ok(()) };
        let mut inner = lock(&t.inner);
        match inner.presence.get(client_id) {
            None => return Ok(()),
            Some(e) if e.identity.sub != identity.sub => return Err(PresenceError::NotOwner),
            Some(_) => {}
        }
        if let Some(e) = inner.presence.remove(client_id) {
            lock(&self.holders).release(&e.holder);
            inner.last_active = Instant::now();
            let frame = Self::presence_frame(topic, client_id, &e.identity, None, self.next_presence_rev());
            inner.fan_out(&frame);
        }
        Ok(())
    }

    /// A handle on a topic that already exists.
    fn existing_topic(&self, name: &str) -> Option<TopicRef> {
        let topics = lock(&self.topics);
        let t = topics.get(name)?.clone();
        t.refs.fetch_add(1, Ordering::AcqRel);
        Some(TopicRef { topic: t, hub_topics: self.topics.clone() })
    }

    pub fn presence_snapshot(&self, topic: &str) -> PresenceSnapshot {
        let Some(t) = self.existing_topic(topic) else {
            return PresenceSnapshot { rev: self.presence_rev.load(Ordering::Acquire), entries: Vec::new() };
        };
        let inner = lock(&t.inner);
        // Read under the topic's lock: every change to this topic so far has
        // a revision at or below it, every later one a revision above it.
        let rev = self.presence_rev.load(Ordering::Acquire);
        let now = Instant::now();
        let mut entries: Vec<_> = inner
            .presence
            .iter()
            .filter(|(_, e)| e.expires > now)
            .map(|(id, e)| PresenceSnapshotEntry {
                client_id: id.clone(),
                identity: e.identity.clone(),
                state: e.state.clone(),
                expires_in: e.expires.duration_since(now).as_secs(),
                rev: e.rev,
            })
            .collect();
        entries.sort_by(|a, b| a.client_id.cmp(&b.client_id));
        PresenceSnapshot { rev, entries }
    }

    /// Expire presence (sending `left`), age out replay buffers, and with
    /// `collect` set drop topics nobody uses any more.
    pub fn sweep(&self, collect: bool) {
        let now = Instant::now();
        let topics: Vec<Arc<Topic>> = lock(&self.topics).values().cloned().collect();
        for t in &topics {
            let mut inner = lock(&t.inner);
            let expired: Vec<String> =
                inner.presence.iter().filter(|(_, e)| e.expires <= now).map(|(id, _)| id.clone()).collect();
            for id in expired {
                if let Some(e) = inner.presence.remove(&id) {
                    lock(&self.holders).release(&e.holder);
                    let frame = Self::presence_frame(&t.name, &id, &e.identity, None, self.next_presence_rev());
                    inner.fan_out(&frame);
                }
            }
            t.prune(&mut inner, self.replay_max_age, now);
        }
        if collect {
            let mut map = lock(&self.topics);
            map.retain(|_, t| {
                // Handles are counted under this same lock, so nobody can
                // pick this topic up between the check and the removal.
                if t.refs.load(Ordering::Acquire) > 0 {
                    return true;
                }
                let inner = lock(&t.inner);
                !(inner.buffer.is_empty()
                    && inner.presence.is_empty()
                    && inner.listeners.is_empty()
                    && now.duration_since(inner.last_active) >= self.replay_max_age)
            });
            drop(map);
            lock(&self.holders)
                .map
                .retain(|_, h| h.entries > 0 || h.window.is_some_and(|w| now.duration_since(w) < Duration::from_secs(5)));
        }
    }

    /// End every open event stream (on shutdown), whether or not its queue
    /// has room: each stream watches this signal on its own.
    pub fn close_streams(&self) {
        self.shutdown.send_replace(true);
    }

    pub fn is_shutting_down(&self) -> bool {
        *self.shutdown.borrow()
    }

    /// A receiver that sees `true` once `close_streams()` runs.
    pub fn shutdown_signal(&self) -> watch::Receiver<bool> {
        self.shutdown.subscribe()
    }

    pub fn stats(&self) -> Stats {
        let topics: Vec<Arc<Topic>> = lock(&self.topics).values().cloned().collect();
        let (mut buffered, mut presence, mut subs) = (0, 0, 0);
        for t in &topics {
            let inner = lock(&t.inner);
            buffered += inner.buffer.len();
            presence += inner.presence.len();
            subs += inner.listeners.len();
        }
        Stats {
            version: env!("CARGO_PKG_VERSION"),
            uptime_seconds: self.started.elapsed().as_secs(),
            connections: self.connections.load(Ordering::Relaxed),
            topics: topics.len(),
            subscriptions: subs,
            buffered_events: buffered,
            presence_entries: presence,
            presence_holders: lock(&self.holders).map.values().filter(|h| h.entries > 0).count(),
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
        hub.set_presence("t", "c1", andy.clone(), "sub:andy", json!({"typing": true}), Duration::from_secs(30)).unwrap();
        let f = frame(&sub.rx.try_recv().unwrap());
        assert!(f.starts_with("event: presence\n"));
        let data: Value = serde_json::from_str(f.lines().nth(1).unwrap().strip_prefix("data: ").unwrap()).unwrap();
        assert_eq!(data["identity"], json!({"sub": "andy", "name": "Andy"}));
        assert_eq!(data["state"], json!({"typing": true}));
        // Same state again: no new frame.
        hub.set_presence("t", "c1", andy.clone(), "sub:andy", json!({"typing": true}), Duration::from_secs(30)).unwrap();
        assert!(sub.rx.try_recv().is_err());
        // Someone else can't take over or remove the entry.
        assert_eq!(
            hub.set_presence("t", "c1", eve.clone(), "sub:eve", json!({"typing": false}), Duration::from_secs(30)),
            Err(PresenceError::NotOwner)
        );
        assert_eq!(hub.leave_presence("t", "c1", &eve), Err(PresenceError::NotOwner));
        let snap = hub.presence_snapshot("t").entries;
        assert_eq!(snap.len(), 1);
        assert_eq!(snap[0].identity, andy);
        hub.leave_presence("t", "c1", &andy).unwrap();
        let f = frame(&sub.rx.try_recv().unwrap());
        assert!(f.contains(r#""left":true"#));
        assert!(hub.presence_snapshot("t").entries.is_empty());
    }

    #[test]
    fn presence_expires_with_left() {
        let hub = hub_with(10, 600, 30);
        let mut sub = hub.subscribe(&["t".into()], None);
        let who = Identity { sub: None, name: Some("Guest".into()) };
        hub.set_presence("t", "c1", who, "jti:g1", json!({"typing": true}), Duration::from_millis(1)).unwrap();
        let _ = sub.rx.try_recv().unwrap();
        std::thread::sleep(Duration::from_millis(5));
        hub.sweep(false);
        let f = frame(&sub.rx.try_recv().unwrap());
        assert!(f.contains(r#""left":true"#) && f.contains(r#""client_id":"c1""#), "{f}");
        assert!(hub.presence_snapshot("t").entries.is_empty());
    }

    #[test]
    fn presence_events_have_no_id_and_are_not_replayed() {
        let hub = hub_with(10, 600, 30);
        let start = hub.last_id();
        let who = Identity { sub: Some("a".into()), name: None };
        hub.set_presence("t", "c1", who, "sub:a", json!({}), Duration::from_secs(30)).unwrap();
        assert!(hub.subscribe(&["t".into()], Some(start)).replay.is_empty());
    }

    #[test]
    fn rate_limit() {
        let hub = hub_with(10, 600, 30);
        for _ in 0..hub.presence_limits.rate {
            assert!(hub.check_rate("sub:andy"));
        }
        assert!(!hub.check_rate("sub:andy"));
        assert!(hub.check_rate("jti:guest"));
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

    fn limits_hub(per_holder: usize, per_topic: usize, total: usize) -> Arc<Hub> {
        let mut cfg = Config::for_secrets("publisher-secret-123", "subscriber-secret-456");
        cfg.presence_per_holder = per_holder;
        cfg.presence_per_topic = per_topic;
        cfg.presence_max = total;
        Hub::new(&cfg)
    }

    fn guest() -> Identity {
        Identity { sub: None, name: None }
    }

    const TTL: Duration = Duration::from_secs(30);

    #[test]
    fn presence_entries_are_capped_per_holder_topic_and_hub() {
        // One holder (one guest token) posting many client ids.
        let hub = limits_hub(3, 100, 100);
        for i in 0..3 {
            hub.set_presence("t", &format!("c{i}"), guest(), "jti:one", json!({}), TTL).unwrap();
        }
        assert_eq!(hub.set_presence("t", "c3", guest(), "jti:one", json!({}), TTL), Err(PresenceError::TooMany));
        // Over all topics, not per topic.
        assert_eq!(hub.set_presence("u", "c3", guest(), "jti:one", json!({}), TTL), Err(PresenceError::TooMany));
        // Updating an entry it already has is fine.
        hub.set_presence("t", "c0", guest(), "jti:one", json!({"typing": true}), TTL).unwrap();
        // Another holder has its own allowance.
        hub.set_presence("t", "d0", guest(), "jti:two", json!({}), TTL).unwrap();
        // Leaving gives the slot back.
        hub.leave_presence("t", "c1", &guest()).unwrap();
        hub.set_presence("t", "c3", guest(), "jti:one", json!({}), TTL).unwrap();

        let hub = limits_hub(100, 2, 100);
        hub.set_presence("t", "a", guest(), "jti:a", json!({}), TTL).unwrap();
        hub.set_presence("t", "b", guest(), "jti:b", json!({}), TTL).unwrap();
        assert_eq!(hub.set_presence("t", "c", guest(), "jti:c", json!({}), TTL), Err(PresenceError::TooMany));
        hub.set_presence("u", "c", guest(), "jti:c", json!({}), TTL).unwrap();

        let hub = limits_hub(100, 100, 3);
        for (i, topic) in ["t", "u", "v"].iter().enumerate() {
            hub.set_presence(topic, "a", guest(), &format!("jti:{i}"), json!({}), TTL).unwrap();
        }
        assert_eq!(hub.set_presence("w", "a", guest(), "jti:9", json!({}), TTL), Err(PresenceError::TooMany));
        assert_eq!(hub.stats().presence_entries, 3);
    }

    #[test]
    fn expired_presence_gives_its_slot_back() {
        let hub = limits_hub(1, 100, 100);
        hub.set_presence("t", "a", guest(), "jti:one", json!({}), Duration::from_millis(1)).unwrap();
        std::thread::sleep(Duration::from_millis(5));
        hub.sweep(true);
        hub.set_presence("t", "b", guest(), "jti:one", json!({}), TTL).unwrap();
        assert_eq!(hub.stats().presence_holders, 1);
    }

    #[test]
    fn a_guest_entry_moves_to_a_fresh_token() {
        let hub = limits_hub(1, 100, 100);
        hub.set_presence("t", "a", guest(), "jti:old", json!({}), TTL).unwrap();
        // Same client after its token was renewed: the entry moves over.
        hub.set_presence("t", "a", guest(), "jti:new", json!({"typing": true}), TTL).unwrap();
        // The old token's slot is free again, the new one's is used.
        hub.set_presence("t", "b", guest(), "jti:old", json!({}), TTL).unwrap();
        assert_eq!(hub.set_presence("t", "c", guest(), "jti:new", json!({}), TTL), Err(PresenceError::TooMany));
        assert_eq!(hub.stats().presence_entries, 2);
    }

    #[test]
    fn presence_revisions_order_snapshots_and_live_changes() {
        let hub = hub_with(10, 600, 30);
        let mut sub = hub.subscribe(&["t".into()], None);
        let who = Identity { sub: Some("a".into()), name: None };
        hub.set_presence("t", "c1", who.clone(), "sub:a", json!({"typing": true}), TTL).unwrap();
        let snap = hub.presence_snapshot("t");
        let set: Value = serde_json::from_str(frame(&sub.rx.try_recv().unwrap()).lines().nth(1).unwrap().strip_prefix("data: ").unwrap()).unwrap();
        let set_rev = set["rev"].as_u64().unwrap();
        // The snapshot includes the change: its revision is at or above it.
        assert_eq!(snap.entries[0].rev, set_rev);
        assert!(snap.rev >= set_rev);
        // A heartbeat with the same state keeps the revision.
        hub.set_presence("t", "c1", who.clone(), "sub:a", json!({"typing": true}), TTL).unwrap();
        assert_eq!(hub.presence_snapshot("t").entries[0].rev, set_rev);
        // Leaving comes after the snapshot: a client holding the older
        // snapshot can tell the `left` is newer and keep the peer gone.
        hub.leave_presence("t", "c1", &who).unwrap();
        let left: Value = serde_json::from_str(frame(&sub.rx.try_recv().unwrap()).lines().nth(1).unwrap().strip_prefix("data: ").unwrap()).unwrap();
        assert_eq!(left["left"], true);
        assert!(left["rev"].as_u64().unwrap() > snap.rev);
        // A later snapshot is at or above the departure and no longer lists it.
        let after = hub.presence_snapshot("t");
        assert!(after.rev >= left["rev"].as_u64().unwrap());
        assert!(after.entries.is_empty());
    }

    #[test]
    fn a_held_topic_is_never_collected() {
        let hub = hub_with(10, 0, 30);
        let held = hub.topic("x");
        std::thread::sleep(Duration::from_millis(5));
        hub.sweep(true);
        assert_eq!(hub.topic_count(), 1, "an in-flight handle keeps the topic");
        drop(held);
        hub.sweep(true);
        assert_eq!(hub.topic_count(), 0);
    }

    #[test]
    fn presence_racing_the_collector_stays_in_the_topic() {
        // With a zero max age the collector drops any idle topic at once. A
        // presence post on a new topic must still land in the topic later
        // readers find, never in a copy the collector just detached.
        let hub = hub_with(10, 0, 30);
        let stop = Arc::new(AtomicBool::new(false));
        let sweeper = {
            let (hub, stop) = (hub.clone(), stop.clone());
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    hub.sweep(true);
                }
            })
        };
        for round in 0..5_000 {
            let topic = format!("t{round}");
            hub.set_presence(&topic, "c", guest(), &format!("jti:{round}"), json!({}), TTL).unwrap();
            assert_eq!(hub.presence_snapshot(&topic).entries.len(), 1, "round {round}");
        }
        stop.store(true, Ordering::Relaxed);
        sweeper.join().unwrap();
    }

    #[test]
    fn streams_never_see_ids_out_of_order_across_topics() {
        // Publishers on three topics race subscribers on two of them that
        // resume from a fixed point. Each subscriber's replay followed by
        // its queue must be strictly increasing and hold every id published
        // on its topics after the resume point: nothing out of order, no gaps.
        let hub = hub_with(10_000, 600, 30);
        let topics = ["a", "b", "c"];
        // The topics exist before the resume point, so nothing is missing
        // from their buffers and no subscriber should need a reset.
        let _keep = hub.subscribe(&["a".into(), "b".into(), "c".into()], None);
        let start = hub.last_id();
        let published = Arc::new(Mutex::new(Vec::<(u64, &str)>::new()));
        let mut threads = Vec::new();
        for p in 0..4 {
            let (hub, published) = (hub.clone(), published.clone());
            threads.push(std::thread::spawn(move || {
                for i in 0..50 {
                    let topic = topics[(p + i) % 3];
                    let id = hub.publish(topic, "x", &json!(i));
                    lock(&published).push((id, topic));
                }
            }));
        }
        let mut subs = Vec::new();
        for _ in 0..20 {
            subs.push(hub.subscribe(&["a".into(), "b".into()], Some(start)));
            std::thread::yield_now();
        }
        for t in threads {
            t.join().unwrap();
        }
        let mut expected: Vec<u64> =
            lock(&published).iter().filter(|(_, t)| *t == "a" || *t == "b").map(|(id, _)| *id).collect();
        expected.sort_unstable();
        for mut sub in subs {
            assert!(!sub.reset);
            assert!(!sub.lagged.load(Ordering::Acquire));
            let mut seen: Vec<u64> = sub.replay.iter().map(|e| e.id.unwrap()).collect();
            while let Ok(e) = sub.rx.try_recv() {
                seen.push(e.id.unwrap());
            }
            assert!(seen.windows(2).all(|w| w[0] < w[1]), "out of order: {seen:?}");
            assert_eq!(seen, expected);
        }
    }

    #[test]
    fn close_streams_raises_the_shutdown_signal() {
        let hub = hub_with(10, 600, 30);
        let rx = hub.shutdown_signal();
        assert!(!*rx.borrow());
        assert!(hub.connect().is_some());
        hub.close_streams();
        assert!(*rx.borrow());
        assert!(hub.connect().is_none(), "no new streams while shutting down");
    }
}
