//! HTTP routes.
//!
//! Public (browsers):  GET /events, POST /presence, GET /presence, GET /healthz
//! Private (PHP):      POST /publish, GET /stats (Bearer publisher secret)
//!
//! The TCP listener serves both sets; the optional Unix socket serves only
//! the private routes plus /healthz.

use crate::config::Config;
use crate::hub::{ConnectionGuard, Hub, Identity, MAX_PRESENCE_STATE, PresenceError, SubscriberGuard, unix_secs};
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
use tokio::time::{Instant as TokioInstant, Interval, Sleep};
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::mpsc;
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

/// One subscriber's event stream. Polled by hyper whenever it can write.
///
/// The stream's queue is read first and everything already waiting is
/// written as one chunk; the expiry and keepalive timers are only looked at
/// when nothing is waiting. Shutdown arrives as a close event in the same
/// queue, so a delivery costs one wake-up and no shared locks.
struct EventStream {
    pending: VecDeque<Bytes>,
    rx: mpsc::Receiver<Arc<crate::hub::Event>>,
    lagged: Arc<AtomicBool>,
    keepalive: Interval,
    expiry: Pin<Box<Sleep>>,
    done: bool,
    _subscription: SubscriberGuard,
    _connection: ConnectionGuard,
}

impl Stream for EventStream {
    type Item = Result<Bytes, Infallible>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = &mut *self;
        if let Some(b) = this.pending.pop_front() {
            return Poll::Ready(Some(Ok(b)));
        }
        if this.done {
            return Poll::Ready(None);
        }

        let mut first: Option<Bytes> = None;
        let mut batch: Option<Vec<u8>> = None;
        let mut n = 0;
        while n < MAX_BATCH_FRAMES {
            match this.rx.poll_recv(cx) {
                Poll::Ready(Some(ev)) if !ev.close => {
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
                Poll::Ready(_) => {
                    this.done = true;
                    break;
                }
                Poll::Pending => break,
            }
        }
        // The queue overflowed at some point: events were dropped, so the
        // client has to refetch. Sent once the backlog is written.
        if first.is_none() && !this.done && this.lagged.swap(false, Ordering::AcqRel) {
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
        if this.expiry.as_mut().poll(cx).is_ready() {
            // Tell the client before closing, so it fetches a new token
            // instead of reconnecting with the old one.
            this.done = true;
            return Poll::Ready(Some(Ok(Bytes::from_static(AUTH_EXPIRED_FRAME))));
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
        return error(StatusCode::SERVICE_UNAVAILABLE, "too many connections");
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
    let mut pending = VecDeque::with_capacity(sub.replay.len() + 2);
    pending.push_back(Bytes::from(format!("retry: {}\n: ok\n\n", st.retry_ms)));
    if sub.reset {
        pending.push_back(Bytes::from_static(RESET_FRAME));
    }
    pending.extend(sub.replay.iter().map(|e| e.frame.clone()));


    let now = TokioInstant::now();
    let until_expiry = Duration::from_secs(claims.exp.saturating_sub(unix_secs()));
    let body = EventStream {
        pending,
        rx: sub.rx,
        lagged: sub.lagged,
        keepalive: tokio::time::interval_at(now + st.keepalive, st.keepalive),
        expiry: Box::pin(tokio::time::sleep_until(now + until_expiry)),
        done: false,
        _subscription: sub.guard,
        _connection: connection,
    };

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
    if !st.hub.check_rate(&b.client_id) {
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
        st.hub.set_presence(&b.topic, &b.client_id, identity, state, ttl)
    };
    match result {
        Ok(()) => axum::Json(json!({ "ok": true })).into_response(),
        Err(PresenceError::NotOwner) => error(StatusCode::FORBIDDEN, "client_id belongs to someone else"),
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
    axum::Json(json!({ "topic": topic, "entries": st.hub.presence_snapshot(topic) })).into_response()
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
}
