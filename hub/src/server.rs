//! HTTP routes.
//!
//! Public (browsers):  GET /events, POST /presence, GET /presence, GET /healthz
//! Private (PHP):      POST /publish, GET /stats (Bearer publisher secret)
//!
//! The TCP listener serves both sets; the optional Unix socket serves only
//! the private routes plus /healthz.

use crate::config::Config;
use crate::hub::{ConnectionGuard, Hub, Identity, MAX_PRESENCE_STATE, PresenceError, SubscriberGuard, Subscription, unix_secs};
use crate::token::{self, Claims, TokenError};
use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, RawQuery, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use futures_util::Stream;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::VecDeque;
use std::convert::Infallible;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use subtle::ConstantTimeEq;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::{mpsc, watch};
use tokio::time::{Instant as TokioInstant, Interval, Sleep};
use tower_http::cors::{AllowOrigin, CorsLayer};

const MAX_TOPIC_LEN: usize = 512;
const MAX_EVENT_LEN: usize = 128;
const MAX_CLIENT_ID_LEN: usize = 64;
const MAX_BATCH: usize = 500;

pub struct AppState {
    pub hub: Arc<Hub>,
    publisher_secret: Vec<u8>,
    subscriber_secret: Vec<u8>,
    max_topics: usize,
    keepalive: Duration,
    retry_ms: u64,
}

pub type Shared = Arc<AppState>;

impl AppState {
    pub fn new(cfg: &Config, hub: Arc<Hub>) -> Shared {
        Arc::new(AppState {
            hub,
            publisher_secret: cfg.publisher_secret.as_bytes().to_vec(),
            subscriber_secret: cfg.subscriber_secret.as_bytes().to_vec(),
            max_topics: cfg.max_topics,
            keepalive: cfg.keepalive(),
            retry_ms: cfg.retry_ms,
        })
    }

    fn publisher_ok(&self, headers: &HeaderMap) -> bool {
        let Some(value) = headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()) else {
            return false;
        };
        let Some(given) = value.strip_prefix("Bearer ") else { return false };
        given.as_bytes().ct_eq(&self.publisher_secret).into()
    }

    fn verify(&self, token: &str) -> Result<Claims, TokenError> {
        token::verify(&self.subscriber_secret, token, unix_secs())
    }
}

fn error(status: StatusCode, msg: &str) -> Response {
    (status, axum::Json(json!({ "error": msg }))).into_response()
}

fn token_error(e: TokenError) -> Response {
    error(StatusCode::UNAUTHORIZED, e.message())
}

/// Routes browsers use. CORS applies only to these.
pub fn public_router(state: Shared, cfg: &Config) -> Router {
    let mut router = Router::new()
        .route("/events", get(events))
        .route("/presence", post(presence_post).get(presence_get))
        .with_state(state);
    if !cfg.allowed_origins.is_empty() {
        let origins = if cfg.allowed_origins.iter().any(|o| o.trim() == "*") {
            AllowOrigin::any()
        } else {
            AllowOrigin::list(cfg.allowed_origins.iter().filter_map(|o| HeaderValue::from_str(o.trim()).ok()))
        };
        router = router.layer(
            CorsLayer::new()
                .allow_origin(origins)
                .allow_methods([Method::GET, Method::POST])
                .allow_headers([header::CONTENT_TYPE, HeaderName::from_static("last-event-id")])
                .max_age(Duration::from_secs(600)),
        );
    }
    router
}

/// Routes PHP uses.
pub fn private_router(state: Shared) -> Router {
    Router::new()
        .route("/publish", post(publish))
        .route("/stats", get(stats))
        .route("/healthz", get(healthz))
        .with_state(state)
}

/// Everything, for the TCP listener.
pub fn router(state: Shared, cfg: &Config) -> Router {
    public_router(state.clone(), cfg)
        .merge(private_router(state))
        .layer(DefaultBodyLimit::max(cfg.max_body))
}

/// Private routes only, for the Unix socket.
pub fn socket_router(state: Shared, cfg: &Config) -> Router {
    private_router(state).layer(DefaultBodyLimit::max(cfg.max_body))
}

async fn healthz() -> &'static str {
    "ok"
}

async fn stats(State(st): State<Shared>, headers: HeaderMap) -> Response {
    if !st.publisher_ok(&headers) {
        return error(StatusCode::UNAUTHORIZED, "publisher secret required");
    }
    axum::Json(st.hub.stats()).into_response()
}

// ---------------------------------------------------------------- publish

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PublishMessage {
    topic: String,
    #[serde(default)]
    event: Option<String>,
    #[serde(default)]
    data: Value,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PublishBatch {
    messages: Vec<PublishMessage>,
}

fn valid_topic(t: &str) -> bool {
    !t.is_empty() && t.len() <= MAX_TOPIC_LEN && !t.chars().any(char::is_control)
}

fn valid_event(e: &str) -> bool {
    !e.is_empty() && e.len() <= MAX_EVENT_LEN && !e.chars().any(char::is_control)
}

fn check_message(m: &PublishMessage) -> Result<(), &'static str> {
    if !valid_topic(&m.topic) {
        return Err("topic must be 1 to 512 characters with no control characters");
    }
    if let Some(e) = &m.event {
        if !valid_event(e) {
            return Err("event must be 1 to 128 characters with no control characters");
        }
    }
    Ok(())
}

async fn publish(State(st): State<Shared>, headers: HeaderMap, body: Bytes) -> Response {
    if !st.publisher_ok(&headers) {
        return error(StatusCode::UNAUTHORIZED, "publisher secret required");
    }
    let value: Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(_) => return error(StatusCode::BAD_REQUEST, "body must be JSON"),
    };
    let is_batch = value.get("messages").is_some();
    let messages = if is_batch {
        match serde_json::from_value::<PublishBatch>(value) {
            Ok(b) => b.messages,
            Err(e) => return error(StatusCode::BAD_REQUEST, &e.to_string()),
        }
    } else {
        match serde_json::from_value::<PublishMessage>(value) {
            Ok(m) => vec![m],
            Err(e) => return error(StatusCode::BAD_REQUEST, &e.to_string()),
        }
    };
    if messages.is_empty() || messages.len() > MAX_BATCH {
        return error(StatusCode::BAD_REQUEST, "messages must hold 1 to 500 entries");
    }
    for m in &messages {
        if let Err(e) = check_message(m) {
            return error(StatusCode::BAD_REQUEST, e);
        }
    }
    let ids: Vec<u64> = messages
        .iter()
        .map(|m| st.hub.publish(&m.topic, m.event.as_deref().unwrap_or("message"), &m.data))
        .collect();
    let last = *ids.last().unwrap_or(&0);
    if is_batch {
        axum::Json(json!({ "ok": true, "id": last, "ids": ids })).into_response()
    } else {
        axum::Json(json!({ "ok": true, "id": last })).into_response()
    }
}

// ---------------------------------------------------------------- events

struct EventsQuery {
    topics: Vec<String>,
    token: Option<String>,
    last_event_id: Option<String>,
}

fn parse_events_query(raw: Option<&str>) -> EventsQuery {
    let mut q = EventsQuery { topics: Vec::new(), token: None, last_event_id: None };
    for (k, v) in form_urlencoded::parse(raw.unwrap_or("").as_bytes()) {
        match k.as_ref() {
            "topic" | "topic[]" => {
                if !q.topics.iter().any(|t| *t == v) {
                    q.topics.push(v.into_owned());
                }
            }
            "token" => q.token = Some(v.into_owned()),
            "lastEventId" | "last_event_id" => q.last_event_id = Some(v.into_owned()),
            _ => {}
        }
    }
    q
}

/// Most frames written in one go when several are waiting.
const MAX_BATCH_FRAMES: usize = 64;

type Signal = Pin<Box<dyn Future<Output = ()> + Send>>;

/// One subscriber's event stream. Polled by hyper whenever it can write.
///
/// Every poll first looks at shutdown, then the token's expiry, then the
/// lag flag, and only then hands out data: a busy stream can't outlive its
/// token or postpone a reset by always having something queued. Data is the
/// replay first, then everything waiting in the queue as one chunk.
pub(crate) struct EventStream {
    preamble: Option<Bytes>,
    replay: VecDeque<Bytes>,
    rx: mpsc::Receiver<Arc<crate::hub::Event>>,
    lagged: Arc<AtomicBool>,
    keepalive: Interval,
    expires_at: TokioInstant,
    /// Wakes the stream at `expires_at` when nothing else does.
    expiry: Pin<Box<Sleep>>,
    shutdown: Signal,
    done: bool,
    _subscription: SubscriberGuard,
    _connection: ConnectionGuard,
}

impl EventStream {
    pub(crate) fn new(
        sub: Subscription,
        connection: ConnectionGuard,
        retry_ms: u64,
        keepalive: Duration,
        expires_at: TokioInstant,
        mut shutdown: watch::Receiver<bool>,
    ) -> EventStream {
        let mut replay = VecDeque::with_capacity(sub.replay.len() + 1);
        if sub.reset {
            replay.push_back(Bytes::from_static(RESET_FRAME));
        }
        replay.extend(sub.replay.iter().map(|e| e.frame.clone()));
        let now = TokioInstant::now();
        EventStream {
            preamble: Some(Bytes::from(format!("retry: {retry_ms}\n: ok\n\n"))),
            replay,
            rx: sub.rx,
            lagged: sub.lagged,
            keepalive: tokio::time::interval_at(now + keepalive, keepalive),
            expires_at,
            expiry: Box::pin(tokio::time::sleep_until(expires_at)),
            shutdown: Box::pin(async move {
                // Also ends when the hub (the sender) is gone.
                let _ = shutdown.wait_for(|closing| *closing).await;
            }),
            done: false,
            _subscription: sub.guard,
            _connection: connection,
        }
    }

    /// Throw away everything older than now: the client refetches after `reset`.
    fn drop_backlog(&mut self) {
        self.replay.clear();
        while self.rx.try_recv().is_ok() {}
    }
}

impl Stream for EventStream {
    type Item = Result<Bytes, Infallible>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        if this.done {
            return Poll::Ready(None);
        }
        if this.shutdown.as_mut().poll(cx).is_ready() {
            this.done = true;
            return Poll::Ready(None);
        }
        // The clock decides; the timer only wakes an idle stream (it rounds
        // to the next millisecond, so on its own it can be a poll late).
        if this.expiry.as_mut().poll(cx).is_ready() || TokioInstant::now() >= this.expires_at {
            // Nothing more goes out on this token, queued or not. Tell the
            // client before closing, so it fetches a new token instead of
            // reconnecting with the old one.
            this.done = true;
            this.drop_backlog();
            return Poll::Ready(Some(Ok(Bytes::from_static(AUTH_EXPIRED_FRAME))));
        }
        if let Some(b) = this.preamble.take() {
            return Poll::Ready(Some(Ok(b)));
        }
        // The queue overflowed: events were dropped, so what is still queued
        // can't be delivered as if nothing happened. Drop it and reset.
        if this.lagged.swap(false, Ordering::AcqRel) {
            this.drop_backlog();
            return Poll::Ready(Some(Ok(Bytes::from_static(RESET_FRAME))));
        }
        if let Some(b) = this.replay.pop_front() {
            return Poll::Ready(Some(Ok(b)));
        }

        let mut first: Option<Bytes> = None;
        let mut batch: Option<Vec<u8>> = None;
        let mut n = 0;
        while n < MAX_BATCH_FRAMES {
            match this.rx.poll_recv(cx) {
                Poll::Ready(Some(ev)) => {
                    let b = ev.frame.clone();
                    n += 1;
                    match (&mut first, &mut batch) {
                        (None, _) => first = Some(b),
                        (Some(f), None) => {
                            let mut v = Vec::with_capacity(f.len() + b.len());
                            v.extend_from_slice(f);
                            v.extend_from_slice(&b);
                            batch = Some(v);
                        }
                        (Some(_), Some(v)) => v.extend_from_slice(&b),
                    }
                }
                Poll::Ready(None) => {
                    this.done = true;
                    break;
                }
                Poll::Pending => break,
            }
        }
        // An event dropped while this batch was read is older than the
        // newest one in it: sending the batch would move the client's
        // Last-Event-ID past the gap. Reset instead.
        if this.lagged.swap(false, Ordering::AcqRel) {
            this.drop_backlog();
            return Poll::Ready(Some(Ok(Bytes::from_static(RESET_FRAME))));
        }
        if let Some(v) = batch {
            return Poll::Ready(Some(Ok(Bytes::from(v))));
        }
        if let Some(b) = first {
            return Poll::Ready(Some(Ok(b)));
        }
        if this.done {
            return Poll::Ready(None);
        }
        if this.keepalive.poll_tick(cx).is_ready() {
            return Poll::Ready(Some(Ok(Bytes::from_static(KEEPALIVE_FRAME))));
        }
        Poll::Pending
    }
}

const RESET_FRAME: &[u8] = b"event: reset\ndata: {}\n\n";
const AUTH_EXPIRED_FRAME: &[u8] = b"event: auth-expired\ndata: {}\n\n";
const KEEPALIVE_FRAME: &[u8] = b": keepalive\n\n";

async fn events(State(st): State<Shared>, headers: HeaderMap, RawQuery(raw): RawQuery) -> Response {
    let q = parse_events_query(raw.as_deref());
    if q.topics.is_empty() {
        return error(StatusCode::BAD_REQUEST, "at least one topic is required");
    }
    if q.topics.len() > st.max_topics {
        return error(StatusCode::BAD_REQUEST, "too many topics");
    }
    if q.topics.iter().any(|t| !valid_topic(t)) {
        return error(StatusCode::BAD_REQUEST, "invalid topic");
    }
    let Some(token) = q.token.as_deref() else {
        return error(StatusCode::UNAUTHORIZED, "token required");
    };
    let claims = match st.verify(token) {
        Ok(c) => c,
        Err(e) => return token_error(e),
    };
    if let Some(t) = q.topics.iter().find(|t| !claims.allows(t)) {
        tracing::debug!(topic = %t, "token does not allow topic");
        return error(StatusCode::FORBIDDEN, "token does not allow every requested topic");
    }
    let Some(connection) = st.hub.connect() else {
        let msg = if st.hub.is_shutting_down() { "shutting down" } else { "too many connections" };
        return error(StatusCode::SERVICE_UNAVAILABLE, msg);
    };

    // The header (sent by the browser on its own reconnects) wins over the
    // query parameter (sent by clients that open a fresh EventSource).
    let last_raw = headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
        .or(q.last_event_id);
    let last_id = match last_raw.as_deref().map(str::trim) {
        None | Some("") => None,
        Some(s) => Some(s.parse::<u64>().unwrap_or(0)),
    };

    let sub = st.hub.subscribe(&q.topics, last_id);
    let expires_at = TokioInstant::now() + Duration::from_secs(claims.exp.saturating_sub(unix_secs()));
    let body =
        EventStream::new(sub, connection, st.retry_ms, st.keepalive, expires_at, st.hub.shutdown_signal());

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/event-stream")
        .header(header::CACHE_CONTROL, "no-cache, no-transform")
        .header("x-accel-buffering", "no")
        .body(Body::from_stream(body))
        .unwrap_or_else(|_| error(StatusCode::INTERNAL_SERVER_ERROR, "response"))
}

// ---------------------------------------------------------------- presence

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PresenceBody {
    token: String,
    topic: String,
    client_id: String,
    #[serde(default)]
    state: Option<Value>,
    #[serde(default)]
    leave: bool,
    /// Seconds; clamped to 5..=300. Defaults to the hub's presence TTL.
    #[serde(default)]
    ttl: Option<u64>,
}

fn valid_client_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= MAX_CLIENT_ID_LEN
        && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.' || b == b':')
}

/// Accepts any content type: browsers post `text/plain` (and `sendBeacon`
/// blobs) so the request needs no CORS preflight.
async fn presence_post(State(st): State<Shared>, body: Bytes) -> Response {
    let b: PresenceBody = match serde_json::from_slice(&body) {
        Ok(b) => b,
        Err(e) => return error(StatusCode::BAD_REQUEST, &e.to_string()),
    };
    let claims = match st.verify(&b.token) {
        Ok(c) => c,
        Err(e) => return token_error(e),
    };
    if !claims.allows(&b.topic) {
        return error(StatusCode::FORBIDDEN, "token does not allow this topic");
    }
    if !claims.presence_allowed() {
        return error(StatusCode::FORBIDDEN, "token does not allow presence");
    }
    if !valid_client_id(&b.client_id) {
        return error(StatusCode::BAD_REQUEST, "client_id must be 1 to 64 letters, digits, - _ . or :");
    }
    // Limits count against the signed-in user, or for a guest the token
    // itself: never the client id, which the caller picks.
    let holder = claims.holder(&b.token);
    if !st.hub.check_rate(&holder) {
        return error(StatusCode::TOO_MANY_REQUESTS, "slow down");
    }
    // Identity comes from the signed token only, never from the body.
    let identity = Identity { sub: claims.sub.clone().filter(|s| !s.is_empty()), name: claims.name.clone() };
    let result = if b.leave {
        st.hub.leave_presence(&b.topic, &b.client_id, &identity)
    } else {
        let state = b.state.unwrap_or_else(|| json!({}));
        if !state.is_object() {
            return error(StatusCode::BAD_REQUEST, "state must be a JSON object");
        }
        if state.to_string().len() > MAX_PRESENCE_STATE {
            return error(StatusCode::PAYLOAD_TOO_LARGE, "state is too large");
        }
        let ttl = b.ttl.map(|s| Duration::from_secs(s.clamp(5, 300))).unwrap_or(st.hub.presence_ttl);
        st.hub.set_presence(&b.topic, &b.client_id, identity, &holder, state, ttl)
    };
    match result {
        Ok(()) => axum::Json(json!({ "ok": true })).into_response(),
        Err(PresenceError::NotOwner) => error(StatusCode::FORBIDDEN, "client_id belongs to someone else"),
        Err(PresenceError::TooMany) => error(StatusCode::TOO_MANY_REQUESTS, "too many presence entries"),
    }
}

async fn presence_get(State(st): State<Shared>, RawQuery(raw): RawQuery) -> Response {
    let q = parse_events_query(raw.as_deref());
    let (Some(topic), Some(token)) = (q.topics.first(), q.token.as_deref()) else {
        return error(StatusCode::BAD_REQUEST, "topic and token are required");
    };
    let claims = match st.verify(token) {
        Ok(c) => c,
        Err(e) => return token_error(e),
    };
    if !claims.allows(topic) {
        return error(StatusCode::FORBIDDEN, "token does not allow this topic");
    }
    let snap = st.hub.presence_snapshot(topic);
    axum::Json(json!({ "topic": topic, "rev": snap.rev, "entries": snap.entries })).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_parsing() {
        let q = parse_events_query(Some("topic=a&topic=b%3Atyping&topic=a&token=x.y&lastEventId=42&other=1"));
        assert_eq!(q.topics, vec!["a", "b:typing"]);
        assert_eq!(q.token.as_deref(), Some("x.y"));
        assert_eq!(q.last_event_id.as_deref(), Some("42"));
    }

    #[test]
    fn topic_and_event_validation() {
        assert!(valid_topic("comments-pro:blog/post:typing"));
        assert!(!valid_topic(""));
        assert!(!valid_topic("a\nb"));
        assert!(!valid_topic(&"x".repeat(MAX_TOPIC_LEN + 1)));
        assert!(valid_event("comment.created"));
        assert!(!valid_event("x\ndata: forged"));
        assert!(valid_client_id("c-1_a.b:2"));
        assert!(!valid_client_id("bad id"));
        assert!(!valid_client_id(""));
    }

    #[test]
    fn publisher_auth_is_exact() {
        let cfg = Config::for_secrets("publisher-secret-123", "subscriber-secret-456");
        let st = AppState::new(&cfg, Hub::new(&cfg));
        let mut h = HeaderMap::new();
        assert!(!st.publisher_ok(&h));
        h.insert(header::AUTHORIZATION, HeaderValue::from_static("Bearer publisher-secret-123"));
        assert!(st.publisher_ok(&h));
        h.insert(header::AUTHORIZATION, HeaderValue::from_static("Bearer publisher-secret-12"));
        assert!(!st.publisher_ok(&h));
        h.insert(header::AUTHORIZATION, HeaderValue::from_static("Bearer subscriber-secret-456"));
        assert!(!st.publisher_ok(&h));
        h.insert(header::AUTHORIZATION, HeaderValue::from_static("publisher-secret-123"));
        assert!(!st.publisher_ok(&h));
    }

    use crate::hub::QUEUE_CAPACITY;
    use futures_util::StreamExt;

    fn test_hub() -> Arc<Hub> {
        Hub::new(&Config::for_secrets("publisher-secret-123", "subscriber-secret-456"))
    }

    fn stream(hub: &Arc<Hub>, sub: Subscription, expires_in: Duration) -> EventStream {
        let conn = hub.connect().unwrap();
        EventStream::new(sub, conn, 1000, Duration::from_secs(60), TokioInstant::now() + expires_in, hub.shutdown_signal())
    }

    async fn next(s: &mut EventStream) -> Option<Vec<u8>> {
        tokio::time::timeout(Duration::from_secs(2), s.next()).await.unwrap().map(|r| r.unwrap().to_vec())
    }

    #[tokio::test]
    async fn an_expired_token_gets_nothing_more_even_with_data_waiting() {
        let hub = test_hub();
        let start = hub.last_id();
        for i in 0..3 {
            hub.publish("a", "x", &json!(i));
        }
        let sub = hub.subscribe(&["a".into()], Some(start));
        assert_eq!(sub.replay.len(), 3);
        for i in 0..10 {
            hub.publish("a", "x", &json!(i));
        }
        // Replay and live events are both waiting when the token runs out.
        let mut s = stream(&hub, sub, Duration::ZERO);
        assert_eq!(next(&mut s).await.unwrap(), AUTH_EXPIRED_FRAME);
        assert!(next(&mut s).await.is_none());
    }

    #[tokio::test]
    async fn a_busy_stream_still_expires() {
        let hub = test_hub();
        let sub = hub.subscribe(&["a".into()], None);
        let mut s = stream(&hub, sub, Duration::from_millis(300));
        let _ = next(&mut s).await; // retry preamble
        let started = std::time::Instant::now();
        loop {
            // Keep the queue from ever being empty.
            for i in 0..5 {
                hub.publish("a", "x", &json!(i));
            }
            let frame = next(&mut s).await.unwrap();
            if frame == AUTH_EXPIRED_FRAME {
                break;
            }
            assert!(started.elapsed() < Duration::from_secs(2), "still delivering after expiry");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(next(&mut s).await.is_none());
    }

    #[tokio::test]
    async fn an_overflowed_queue_resets_before_delivering_more() {
        let hub = test_hub();
        let sub = hub.subscribe(&["a".into()], None);
        for i in 0..QUEUE_CAPACITY + 10 {
            hub.publish("a", "x", &json!(i));
        }
        let mut s = stream(&hub, sub, Duration::from_secs(60));
        assert!(next(&mut s).await.unwrap().starts_with(b"retry: "));
        // Reset straight away; the obsolete backlog is gone.
        assert_eq!(next(&mut s).await.unwrap(), RESET_FRAME);
        let id = hub.publish("a", "x", &json!("after"));
        let frame = String::from_utf8(next(&mut s).await.unwrap()).unwrap();
        assert!(frame.starts_with(&format!("id: {id}\n")), "{frame}");
        assert_eq!(frame.matches("id: ").count(), 1, "only the new event: {frame}");
    }

    #[tokio::test]
    async fn an_overflow_during_traffic_resets_before_later_ids() {
        // Keep the queue busy, overflow it, keep publishing: the next thing
        // the stream sends after the overflow is a reset, never later ids.
        let hub = test_hub();
        let sub = hub.subscribe(&["a".into()], None);
        let mut s = stream(&hub, sub, Duration::from_secs(60));
        let _ = next(&mut s).await; // retry preamble
        hub.publish("a", "x", &json!(0));
        assert!(next(&mut s).await.unwrap().starts_with(b"id: "));
        for i in 0..QUEUE_CAPACITY * 2 {
            hub.publish("a", "x", &json!(i));
        }
        assert_eq!(next(&mut s).await.unwrap(), RESET_FRAME);
    }

    #[tokio::test]
    async fn shutdown_ends_a_stream_whose_queue_is_full() {
        let hub = test_hub();
        let sub = hub.subscribe(&["a".into()], None);
        let lagged = sub.lagged.clone();
        for i in 0..QUEUE_CAPACITY + 10 {
            hub.publish("a", "x", &json!(i));
        }
        assert!(lagged.load(Ordering::Acquire), "queue is full");
        let mut s = stream(&hub, sub, Duration::from_secs(60));
        hub.close_streams();
        assert!(next(&mut s).await.is_none());
    }
}

