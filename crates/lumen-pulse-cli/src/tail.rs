//! `GET /api/tail?q=<dsl>`: a Server-Sent Events live tail of ingested spans and logs.
//!
//! Ingestion publishes every record to the [`TailHub`] right after its batch commits to the
//! WAL, so a tail shows exactly what `/api/spans` and `/api/logs` will return, without polling.
//! The hub evaluates each subscriber's [`ParsedQuery`] in memory with the semantics of those
//! endpoints (`ParsedQuery::matches_span`, `matches_log_fields`, and FTS5 phrases tokenized by
//! SQLite itself through [`FtsTokenizer`]); `| limit` does not apply to a stream.
//!
//! Only matching records are retained, as pre-rendered frames shared by every subscriber that
//! wants them, and memory is bounded on every path:
//!
//! - each subscriber queues at most [`SUBSCRIBER_BUFFER`] frames;
//! - all queues together hold at most [`QUEUED_BYTES_BUDGET`] bytes;
//! - a record whose frame exceeds [`MAX_FRAME_BYTES`] is not streamed;
//! - at most [`MAX_SUBSCRIBERS`] streams are open, and a client that has not read anything for
//!   [`STALL_TIMEOUT`] while its queue is full is disconnected.
//!
//! Records a subscriber did not receive are counted and reported in an `event: lagged` frame
//! before its next record; ingestion never waits for a client.
//!
//! Wire format (`text/event-stream`), one JSON object per `data:` line:
//!
//! ```text
//! event: span
//! data: {"traceId":"…","spanId":"…",…}        (the `/api/spans` record shape)
//!
//! event: log
//! data: {"timestampMs":…,"service":"…",…}     (the `/api/logs` record shape)
//!
//! event: lagged
//! data: {"dropped":12}
//! ```

use std::convert::Infallible;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use hyper::body::{Body, Bytes, Frame};
use lumen_pulse_query::{LogPhrases, ParsedQuery};
use lumen_pulse_storage::{FtsTokenizer, LogRecord, SpanRecord, StorageError, us_to_ms};
use serde::Serialize;
use tokio::sync::mpsc::{self, error::TrySendError};
use tokio::time::Instant;

/// Frames queued per subscriber before further records are counted as dropped.
pub const SUBSCRIBER_BUFFER: usize = 1_024;
/// Bytes queued across all subscribers before further records are counted as dropped.
pub const QUEUED_BYTES_BUDGET: usize = 32 << 20;
/// Records whose SSE frame is larger than this are not streamed (counted as dropped).
pub const MAX_FRAME_BYTES: usize = 1 << 20;
/// Concurrent `/api/tail` streams; further requests get `503 Service Unavailable`.
pub const MAX_SUBSCRIBERS: usize = 64;
/// A subscriber whose queue stays full this long (the client stopped reading) is disconnected.
pub const STALL_TIMEOUT: Duration = Duration::from_secs(30);
/// Interval of `: keepalive` comments, which keep proxies from closing idle streams.
pub const KEEPALIVE: Duration = Duration::from_secs(15);
/// Reconnect delay suggested to `EventSource` clients.
const RETRY_MS: u32 = 2_000;

/// Which record kinds a subscriber wants.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TailKind {
    All,
    Spans,
    Logs,
}

impl TailKind {
    pub fn parse(raw: Option<&str>) -> Option<Self> {
        match raw.unwrap_or("") {
            "" | "all" => Some(Self::All),
            "spans" => Some(Self::Spans),
            "logs" => Some(Self::Logs),
            _ => None,
        }
    }
}

/// Why a subscription was refused.
#[derive(Debug, PartialEq, Eq)]
pub enum SubscribeError {
    TooManySubscribers,
    ShuttingDown,
    Tokenizer(String),
}

struct Subscriber {
    id: u64,
    query: ParsedQuery,
    phrases: LogPhrases,
    kind: TailKind,
    frames: mpsc::Sender<Bytes>,
    /// Records not delivered since the last `lagged` frame.
    dropped: AtomicU64,
    /// When the queue was first found full (cleared on every successful enqueue).
    full_since: Mutex<Option<Instant>>,
}

struct Shared {
    subscribers: Mutex<Vec<Arc<Subscriber>>>,
    next_id: AtomicU64,
    queued_bytes: AtomicUsize,
    /// Created on first use: most servers never open a tail.
    tokenizer: Mutex<Option<FtsTokenizer>>,
    shutting_down: AtomicBool,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    // Every critical section here leaves the data consistent, so a panic elsewhere while
    // holding a lock does not invalidate it.
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Shared {
    fn remove(&self, id: u64) {
        lock(&self.subscribers).retain(|s| s.id != id);
    }

    fn tokenize(&self, text: &str) -> Result<Vec<String>, StorageError> {
        let mut slot = lock(&self.tokenizer);
        if slot.is_none() {
            *slot = Some(FtsTokenizer::new()?);
        }
        slot.as_mut()
            .map_or_else(|| Ok(Vec::new()), |t| t.tokenize(text))
    }

    /// Queues `frame` for `sub`, reporting earlier drops first. Never blocks.
    fn deliver(&self, sub: &Subscriber, frame: &Bytes) {
        if frame.len() > MAX_FRAME_BYTES {
            sub.dropped.fetch_add(1, Ordering::AcqRel);
            return;
        }
        let pending = sub.dropped.load(Ordering::Acquire);
        if pending > 0 {
            let lagged = sse_frame("lagged", &serde_json::json!({ "dropped": pending }));
            if !self.enqueue(sub, lagged) {
                sub.dropped.fetch_add(1, Ordering::AcqRel);
                return;
            }
            sub.dropped.fetch_sub(pending, Ordering::AcqRel);
        }
        if !self.enqueue(sub, frame.clone()) {
            sub.dropped.fetch_add(1, Ordering::AcqRel);
        }
    }

    fn enqueue(&self, sub: &Subscriber, frame: Bytes) -> bool {
        let len = frame.len();
        if self.queued_bytes.fetch_add(len, Ordering::AcqRel) + len > QUEUED_BYTES_BUDGET {
            self.queued_bytes.fetch_sub(len, Ordering::AcqRel);
            return false;
        }
        match sub.frames.try_send(frame) {
            Ok(()) => {
                *lock(&sub.full_since) = None;
                true
            }
            Err(TrySendError::Full(_)) => {
                self.queued_bytes.fetch_sub(len, Ordering::AcqRel);
                let now = Instant::now();
                let stalled = *lock(&sub.full_since).get_or_insert(now) + STALL_TIMEOUT <= now;
                if stalled {
                    // Dropping the hub's handle ends the stream once the client drains it.
                    self.remove(sub.id);
                }
                false
            }
            Err(TrySendError::Closed(_)) => {
                self.queued_bytes.fetch_sub(len, Ordering::AcqRel);
                self.remove(sub.id);
                false
            }
        }
    }
}

fn sse_frame(event: &str, payload: &impl Serialize) -> Bytes {
    // serde_json escapes control characters, so the payload never contains a raw newline and
    // fits on one `data:` line.
    let json = serde_json::to_string(payload).unwrap_or_else(|_| "null".to_owned());
    Bytes::from(format!("event: {event}\ndata: {json}\n\n"))
}

/// Fan-out point between ingestion and `/api/tail` subscribers. Cheap to clone.
#[derive(Clone)]
pub struct TailHub {
    shared: Arc<Shared>,
}

impl Default for TailHub {
    fn default() -> Self {
        Self::new()
    }
}

impl TailHub {
    pub fn new() -> Self {
        Self {
            shared: Arc::new(Shared {
                subscribers: Mutex::new(Vec::new()),
                next_id: AtomicU64::new(0),
                queued_bytes: AtomicUsize::new(0),
                tokenizer: Mutex::new(None),
                shutting_down: AtomicBool::new(false),
            }),
        }
    }

    /// Open `/api/tail` streams.
    pub fn subscriber_count(&self) -> usize {
        lock(&self.shared.subscribers).len()
    }

    fn snapshot(&self) -> Vec<Arc<Subscriber>> {
        lock(&self.shared.subscribers).clone()
    }

    /// Publishes committed spans, with durations as storage keeps them (whole microseconds,
    /// negatives clamped to 0). A no-op when nobody listens; each frame is rendered at most once.
    pub fn publish_spans(&self, spans: &[SpanRecord]) {
        let subscribers = self.snapshot();
        if subscribers.is_empty() {
            return;
        }
        for span in spans {
            let duration_us = span.duration_us();
            let mut frame: Option<Bytes> = None;
            for sub in &subscribers {
                if sub.kind == TailKind::Logs
                    || !sub
                        .query
                        .matches_span(&span.service, &span.status, duration_us, &span.name)
                {
                    continue;
                }
                let frame = frame.get_or_insert_with(|| {
                    let mut stored = span.clone();
                    stored.duration_ms = us_to_ms(duration_us);
                    sse_frame("span", &stored)
                });
                self.shared.deliver(sub, frame);
            }
        }
    }

    /// Publishes committed logs, with severities upper-cased as storage does. Bodies are
    /// tokenized (once) only when a subscriber's query has text terms.
    pub fn publish_logs(&self, logs: &[LogRecord]) {
        let subscribers = self.snapshot();
        if subscribers.is_empty() {
            return;
        }
        for log in logs {
            let severity = log.severity.to_uppercase();
            let mut tokens: Option<Vec<String>> = None;
            let mut frame: Option<Bytes> = None;
            for sub in &subscribers {
                if sub.kind == TailKind::Spans
                    || !sub.query.matches_log_fields(&log.service, &severity)
                {
                    continue;
                }
                if !sub.phrases.is_empty() {
                    let tokens = tokens.get_or_insert_with(|| {
                        // A tokenizer failure matches no phrase rather than every phrase.
                        self.shared.tokenize(&log.body).unwrap_or_default()
                    });
                    if !sub.phrases.matches(tokens) {
                        continue;
                    }
                }
                let frame = frame.get_or_insert_with(|| {
                    let mut stored = log.clone();
                    stored.severity.clone_from(&severity);
                    sse_frame("log", &stored)
                });
                self.shared.deliver(sub, frame);
            }
        }
    }

    /// Ends every open stream (their bodies complete after the queued frames) and refuses new
    /// ones.
    pub fn shutdown(&self) {
        self.shared.shutting_down.store(true, Ordering::Release);
        lock(&self.shared.subscribers).clear();
    }

    /// Registers a subscriber. Must be called inside a Tokio runtime (the body's keepalive
    /// timer). Records published after this returns are delivered.
    pub fn subscribe(&self, query: ParsedQuery, kind: TailKind) -> Result<SseBody, SubscribeError> {
        if self.shared.shutting_down.load(Ordering::Acquire) {
            return Err(SubscribeError::ShuttingDown);
        }
        let mut tokenize_error = None;
        let phrases = query.log_phrases(|term| {
            self.shared.tokenize(term).unwrap_or_else(|err| {
                tokenize_error = Some(err.to_string());
                Vec::new()
            })
        });
        if let Some(err) = tokenize_error {
            return Err(SubscribeError::Tokenizer(err));
        }
        let (frames, receiver) = mpsc::channel(SUBSCRIBER_BUFFER);
        let id = self.shared.next_id.fetch_add(1, Ordering::Relaxed);
        {
            let mut subscribers = lock(&self.shared.subscribers);
            if subscribers.len() >= MAX_SUBSCRIBERS {
                return Err(SubscribeError::TooManySubscribers);
            }
            subscribers.push(Arc::new(Subscriber {
                id,
                query,
                phrases,
                kind,
                frames,
                dropped: AtomicU64::new(0),
                full_since: Mutex::new(None),
            }));
        }
        let mut keepalive = tokio::time::interval_at(Instant::now() + KEEPALIVE, KEEPALIVE);
        keepalive.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        Ok(SseBody {
            shared: Arc::clone(&self.shared),
            id,
            frames: receiver,
            // Sent first so headers and a first chunk reach the client immediately
            // (`EventSource` fires `open`).
            preamble: Some(Bytes::from(format!(
                "retry: {RETRY_MS}\n: lumen-pulse live tail\n\n"
            ))),
            keepalive,
        })
    }
}

/// Streaming `text/event-stream` response body of one subscriber. Dropping it (the client
/// disconnected) unregisters the subscriber and releases its queued bytes.
pub struct SseBody {
    shared: Arc<Shared>,
    id: u64,
    frames: mpsc::Receiver<Bytes>,
    preamble: Option<Bytes>,
    keepalive: tokio::time::Interval,
}

impl Body for SseBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        if let Some(preamble) = this.preamble.take() {
            return Poll::Ready(Some(Ok(Frame::data(preamble))));
        }
        match this.frames.poll_recv(cx) {
            Poll::Ready(Some(frame)) => {
                this.shared
                    .queued_bytes
                    .fetch_sub(frame.len(), Ordering::AcqRel);
                this.keepalive.reset();
                return Poll::Ready(Some(Ok(Frame::data(frame))));
            }
            Poll::Ready(None) => return Poll::Ready(None),
            Poll::Pending => {}
        }
        if this.keepalive.poll_tick(cx).is_ready() {
            return Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(
                b": keepalive\n\n",
            )))));
        }
        Poll::Pending
    }
}

impl Drop for SseBody {
    fn drop(&mut self) {
        self.shared.remove(self.id);
        self.frames.close();
        while let Ok(frame) = self.frames.try_recv() {
            self.shared
                .queued_bytes
                .fetch_sub(frame.len(), Ordering::AcqRel);
        }
    }
}

#[cfg(test)]
mod tests {
    use http_body_util::BodyExt;
    use lumen_pulse_query::parse_query;
    use serde_json::json;

    use super::*;

    fn span(service: &str, name: &str, duration_ms: f64) -> SpanRecord {
        SpanRecord {
            trace_id: "t".to_owned(),
            span_id: name.to_owned(),
            parent_span_id: None,
            service: service.to_owned(),
            name: name.to_owned(),
            status: "ok".to_owned(),
            started_at_ms: 1,
            duration_ms,
            attributes: json!({}),
        }
    }

    fn log(service: &str, severity: &str, body: &str) -> LogRecord {
        LogRecord {
            timestamp_ms: 1,
            service: service.to_owned(),
            severity: severity.to_owned(),
            trace_id: None,
            body: body.to_owned(),
            attributes: json!({}),
        }
    }

    fn subscribe(hub: &TailHub, dsl: &str, kind: TailKind) -> SseBody {
        hub.subscribe(parse_query(dsl).expect("parse"), kind)
            .expect("subscribe")
    }

    async fn next_text(body: &mut SseBody) -> String {
        let frame = tokio::time::timeout(Duration::from_secs(2), body.frame())
            .await
            .expect("frame in time")
            .expect("stream open")
            .expect("infallible");
        String::from_utf8(frame.into_data().expect("data").to_vec()).expect("utf8")
    }

    fn data(frame: &str) -> serde_json::Value {
        let line = frame
            .lines()
            .find_map(|l| l.strip_prefix("data: "))
            .expect("data line");
        serde_json::from_str(line).expect("json")
    }

    #[tokio::test]
    async fn streams_only_matching_records_as_sse_frames() {
        let hub = TailHub::new();
        let mut body = subscribe(
            &hub,
            r#"service:checkout "deadline exceeded""#,
            TailKind::All,
        );
        assert!(next_text(&mut body).await.starts_with("retry: 2000\n"));

        hub.publish_spans(&[span("auth", "login", 1.0), span("checkout", "x", 0.4)]);
        hub.publish_logs(&[
            log("checkout", "warn", "upstream Deadline-Exceeded"),
            log("checkout", "warn", "deadline was exceeded"),
        ]);
        // Neither span matches (wrong service; name lacks the term) and neither does the second
        // log (not a contiguous phrase), so the first frame is the matching log.
        let frame = next_text(&mut body).await;
        assert!(frame.starts_with("event: log\ndata: {"), "{frame}");
        assert!(frame.ends_with("}\n\n"));
        assert_eq!(data(&frame)["severity"], "WARN");
        assert_eq!(data(&frame)["body"], "upstream Deadline-Exceeded");

        // Streamed records equal what storage keeps: µs rounding, negatives clamped to 0.
        hub.publish_spans(&[
            span("checkout", "call deadline exceeded handler", 0.4),
            span("checkout", "deadline exceeded rounding", 0.123_456),
            span("checkout", "deadline exceeded negative", -3.0),
        ]);
        for expected in [0.4, 0.123, 0.0] {
            let frame = next_text(&mut body).await;
            assert!(frame.starts_with("event: span\n"), "{frame}");
            assert_eq!(data(&frame)["durationMs"], expected);
        }
        assert_eq!(hub.shared.queued_bytes.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn phrases_use_the_fts5_tokenizer() {
        let hub = TailHub::new();
        let mut body = subscribe(&hub, "dvorak", TailKind::Logs);
        let _ = next_text(&mut body).await;
        hub.publish_logs(&[log("a", "info", "Dvořák"), log("a", "info", "dvorakx")]);
        assert_eq!(data(&next_text(&mut body).await)["body"], "Dvořák");
        hub.publish_logs(&[log("a", "info", "dvorak again")]);
        assert_eq!(data(&next_text(&mut body).await)["body"], "dvorak again");
    }

    #[tokio::test]
    async fn kind_filter_and_subscriber_limit() {
        let hub = TailHub::new();
        let mut logs_only = subscribe(&hub, "", TailKind::Logs);
        let _ = next_text(&mut logs_only).await;
        hub.publish_spans(&[span("a", "s", 1.0)]);
        hub.publish_logs(&[log("a", "info", "hello")]);
        assert!(next_text(&mut logs_only).await.starts_with("event: log\n"));

        let mut held = Vec::new();
        while hub.subscriber_count() < MAX_SUBSCRIBERS {
            held.push(subscribe(&hub, "", TailKind::All));
        }
        assert_eq!(
            hub.subscribe(parse_query("").expect("parse"), TailKind::All)
                .err(),
            Some(SubscribeError::TooManySubscribers)
        );
        // Dropping a body (client disconnect) frees its slot immediately.
        drop(held.pop());
        assert_eq!(hub.subscriber_count(), MAX_SUBSCRIBERS - 1);
        assert!(
            hub.subscribe(parse_query("").expect("parse"), TailKind::All)
                .is_ok()
        );
    }

    #[tokio::test]
    async fn slow_subscribers_never_block_and_are_told_what_they_missed() {
        let hub = TailHub::new();
        let mut body = subscribe(&hub, "", TailKind::All);
        let _ = next_text(&mut body).await;
        let burst: Vec<_> = (0..SUBSCRIBER_BUFFER + 500)
            .map(|i| log("a", "info", &format!("line {i}")))
            .collect();
        hub.publish_logs(&burst);
        for i in 0..SUBSCRIBER_BUFFER {
            assert_eq!(
                data(&next_text(&mut body).await)["body"],
                format!("line {i}")
            );
        }
        // The next delivered record is preceded by the count of the ones that did not fit.
        hub.publish_logs(&[log("a", "info", "after")]);
        let lagged = next_text(&mut body).await;
        assert!(lagged.starts_with("event: lagged\n"), "{lagged}");
        assert_eq!(data(&lagged)["dropped"], 500);
        assert_eq!(data(&next_text(&mut body).await)["body"], "after");
        assert_eq!(hub.shared.queued_bytes.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn queued_bytes_stay_within_the_budget() {
        let hub = TailHub::new();
        let mut body = subscribe(&hub, "", TailKind::Logs);
        let _ = next_text(&mut body).await;
        let big = "x".repeat(MAX_FRAME_BYTES / 2);
        let records: Vec<_> = (0..(QUEUED_BYTES_BUDGET / big.len() + 10))
            .map(|_| log("a", "info", &big))
            .collect();
        hub.publish_logs(&records);
        let queued = hub.shared.queued_bytes.load(Ordering::Acquire);
        assert!(queued <= QUEUED_BYTES_BUDGET, "{queued}");
        assert!(queued > QUEUED_BYTES_BUDGET - MAX_FRAME_BYTES, "{queued}");

        // A single record larger than the frame cap is skipped and reported, not streamed.
        drop(body);
        assert_eq!(
            hub.shared.queued_bytes.load(Ordering::Acquire),
            0,
            "released on drop"
        );
        let mut body = subscribe(&hub, "", TailKind::Logs);
        let _ = next_text(&mut body).await;
        hub.publish_logs(&[
            log("a", "info", &"y".repeat(MAX_FRAME_BYTES)),
            log("a", "info", "small"),
        ]);
        assert_eq!(data(&next_text(&mut body).await)["dropped"], 1);
        assert_eq!(data(&next_text(&mut body).await)["body"], "small");
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_clients_are_disconnected() {
        let hub = TailHub::new();
        let mut body = subscribe(&hub, "", TailKind::Logs);
        let fill: Vec<_> = (0..=SUBSCRIBER_BUFFER)
            .map(|i| log("a", "info", &format!("{i}")))
            .collect();
        hub.publish_logs(&fill);
        assert_eq!(hub.subscriber_count(), 1, "full, but not yet stalled");
        tokio::time::advance(STALL_TIMEOUT).await;
        hub.publish_logs(&[log("a", "info", "still not reading")]);
        assert_eq!(hub.subscriber_count(), 0, "slot freed");
        // The stream ends once the client drains what was queued.
        let _ = next_text(&mut body).await; // preamble
        let mut frames = 0;
        while let Some(frame) = body.frame().await {
            frame.expect("infallible");
            frames += 1;
        }
        assert_eq!(frames, SUBSCRIBER_BUFFER);
    }

    #[tokio::test(start_paused = true)]
    async fn idle_streams_send_keepalives() {
        let hub = TailHub::new();
        let mut body = subscribe(&hub, "", TailKind::All);
        let _ = next_text(&mut body).await;
        tokio::time::advance(KEEPALIVE).await;
        assert_eq!(next_text(&mut body).await, ": keepalive\n\n");
    }

    #[tokio::test]
    async fn shutdown_ends_streams_and_refuses_new_ones() {
        let hub = TailHub::new();
        let mut body = subscribe(&hub, "", TailKind::All);
        let _ = next_text(&mut body).await;
        hub.shutdown();
        let end = tokio::time::timeout(Duration::from_secs(2), body.frame())
            .await
            .expect("ends in time");
        assert!(end.is_none(), "body completes");
        assert_eq!(
            hub.subscribe(parse_query("").expect("parse"), TailKind::All)
                .err(),
            Some(SubscribeError::ShuttingDown)
        );
    }

    #[test]
    fn publishing_without_subscribers_is_free() {
        let hub = TailHub::new();
        hub.publish_logs(&[log("a", "info", "x")]);
        assert!(
            lock(&hub.shared.tokenizer).is_none(),
            "tokenizer never created"
        );
    }
}
