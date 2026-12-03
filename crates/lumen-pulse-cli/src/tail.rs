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
//! Every record frame carries an SSE `id:` that is a [`Cursor`]: the span rowid and log id the
//! stream has reached. Batches are published in commit order ([`TailHub::sequencer`]), so a
//! cursor never passes a committed record that has not been published. `EventSource` sends the
//! last id back as `Last-Event-ID` when it reconnects, and the server replays from storage what
//! matched in between ([`replay_frames`]: at most [`REPLAY_LIMIT`] records per kind and
//! [`REPLAY_BYTES`], the rest reported as `lagged`) before the stream goes live again.
//!
//! Wire format (`text/event-stream`), one JSON object per `data:` line:
//!
//! ```text
//! id: 1042:77
//! event: span
//! data: {"traceId":"…","spanId":"…",…}        (the `/api/spans` record shape)
//!
//! id: 1042:78
//! event: log
//! data: {"timestampMs":…,"service":"…",…}     (the `/api/logs` record shape)
//!
//! event: lagged
//! data: {"dropped":12}
//! ```

use std::cell::RefCell;
use std::collections::VecDeque;
use std::convert::Infallible;
use std::fmt;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

use hyper::body::{Body, Bytes, Frame};
use lumen_pulse_query::{LogPhrases, ParsedQuery};
use lumen_pulse_storage::{FtsTokenizer, LogRecord, Replay, SpanRecord, StorageError, us_to_ms};
use serde::Serialize;
use tokio::sync::mpsc::{self, error::TrySendError};
use tokio::time::Instant;

/// Frames queued per subscriber before further records are counted as dropped.
pub const SUBSCRIBER_BUFFER: usize = 1_024;
/// Bytes queued across all subscribers before further records are counted as dropped.
pub const QUEUED_BYTES_BUDGET: usize = 32 << 20;
/// Records whose SSE frame is larger than this are not streamed (counted as dropped).
pub const MAX_FRAME_BYTES: usize = 1 << 20;
/// Most records of each kind a resumed stream replays (the newest ones).
pub const REPLAY_LIMIT: u32 = 1_000;
/// Most bytes of record frames a resumed stream replays.
pub const REPLAY_BYTES: usize = 8 << 20;

/// How far a live tail has gone: the span rowid and log id of the last records published up to
/// a frame. Sent as the SSE `id:` field, `<span>:<log>`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Cursor {
    pub span: i64,
    pub log: i64,
}

impl Cursor {
    /// Parses a `Last-Event-ID` value; anything else is no cursor.
    pub fn parse(raw: &str) -> Option<Self> {
        let (span, log) = raw.trim().split_once(':')?;
        let cursor = Self {
            span: span.parse().ok()?,
            log: log.parse().ok()?,
        };
        (cursor.span >= 0 && cursor.log >= 0).then_some(cursor)
    }
}

impl fmt::Display for Cursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.span, self.log)
    }
}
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
    shutting_down: AtomicBool,
    /// The cursor of the last record published. Held from a batch's commit until it is
    /// published ([`Sequencer`]), so batches publish in commit order.
    order: Mutex<Cursor>,
}

thread_local! {
    /// One FTS5 tokenizer per thread that publishes or subscribes, created on first use (most
    /// servers never open a tail), so concurrent ingest requests never wait for each other.
    static TOKENIZER: RefCell<Option<FtsTokenizer>> = const { RefCell::new(None) };
}

/// Tokenizes `text` exactly like `logs_fts`, on this thread's tokenizer.
fn tokenize(text: &str) -> Result<Vec<String>, StorageError> {
    TOKENIZER.with_borrow_mut(|slot| {
        if slot.is_none() {
            *slot = Some(FtsTokenizer::new()?);
        }
        slot.as_mut()
            .map_or_else(|| Ok(Vec::new()), |t| t.tokenize(text))
    })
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

fn record_frame(cursor: Cursor, event: &str, payload: &impl Serialize) -> Bytes {
    let json = serde_json::to_string(payload).unwrap_or_else(|_| "null".to_owned());
    Bytes::from(format!("id: {cursor}\nevent: {event}\ndata: {json}\n\n"))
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
        Self::starting_at(Cursor::default())
    }

    /// A hub whose cursor starts at what storage already holds (`PulseStore::max_rowids`).
    pub fn starting_at(cursor: Cursor) -> Self {
        Self {
            shared: Arc::new(Shared {
                subscribers: Mutex::new(Vec::new()),
                next_id: AtomicU64::new(0),
                queued_bytes: AtomicUsize::new(0),
                shutting_down: AtomicBool::new(false),
                order: Mutex::new(cursor),
            }),
        }
    }

    /// Takes the publish order. Ingestion calls this after a commit while it still holds the
    /// store lock, and publishes through the [`Sequencer`] after releasing that lock: batches
    /// publish in commit order (cursors never pass an unpublished record) while the next batch
    /// commits.
    pub fn sequencer(&self) -> Sequencer<'_> {
        Sequencer {
            hub: self,
            cursor: lock(&self.shared.order),
        }
    }

    /// Open `/api/tail` streams.
    pub fn subscriber_count(&self) -> usize {
        lock(&self.shared.subscribers).len()
    }

    fn snapshot(&self) -> Vec<Arc<Subscriber>> {
        lock(&self.shared.subscribers).clone()
    }

    /// Publishes spans with consecutive rowids after the current cursor (tests).
    #[cfg(test)]
    pub fn publish_spans(&self, spans: &[SpanRecord]) {
        let mut sequencer = self.sequencer();
        let first = sequencer.cursor.span + 1;
        let rowids: Vec<i64> = (first..).take(spans.len()).collect();
        sequencer.publish_spans(spans, &rowids);
    }

    /// Publishes logs with consecutive ids after the current cursor (tests).
    #[cfg(test)]
    pub fn publish_logs(&self, logs: &[LogRecord]) {
        let mut sequencer = self.sequencer();
        let first = sequencer.cursor.log + 1;
        let rowids: Vec<i64> = (first..).take(logs.len()).collect();
        sequencer.publish_logs(logs, &rowids);
    }

    /// Ends every open stream (their bodies complete after the queued frames) and refuses new
    /// ones.
    pub fn shutdown(&self) {
        self.shared.shutting_down.store(true, Ordering::Release);
        lock(&self.shared.subscribers).clear();
    }

    /// Registers a subscriber and returns its stream and the cursor it starts at: records
    /// published after that cursor stream live, and what came before can be replayed with
    /// [`SseBody::replay`]. Must be called inside a Tokio runtime (the keepalive timer).
    pub fn subscribe(
        &self,
        query: ParsedQuery,
        kind: TailKind,
    ) -> Result<(SseBody, Cursor), SubscribeError> {
        if self.shared.shutting_down.load(Ordering::Acquire) {
            return Err(SubscribeError::ShuttingDown);
        }
        let mut tokenize_error = None;
        let phrases = query.log_phrases(|term| {
            tokenize(term).unwrap_or_else(|err| {
                tokenize_error = Some(err.to_string());
                Vec::new()
            })
        });
        if let Some(err) = tokenize_error {
            return Err(SubscribeError::Tokenizer(err));
        }
        let (frames, receiver) = mpsc::channel(SUBSCRIBER_BUFFER);
        let id = self.shared.next_id.fetch_add(1, Ordering::Relaxed);
        // Under the publish order: every batch is wholly before the start cursor (replayable)
        // or wholly published to this subscriber.
        let order = lock(&self.shared.order);
        let cursor = *order;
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
        drop(order);
        let mut keepalive = tokio::time::interval_at(Instant::now() + KEEPALIVE, KEEPALIVE);
        keepalive.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let body = SseBody {
            shared: Arc::clone(&self.shared),
            id,
            frames: receiver,
            // Sent first so headers and a first chunk reach the client immediately
            // (`EventSource` fires `open`). Its `id:` lets a stream that has not seen a record
            // yet resume from where it started.
            preamble: VecDeque::from([Bytes::from(format!(
                "retry: {RETRY_MS}\nid: {cursor}\n: lumen-pulse live tail\n\n"
            ))]),
            keepalive,
        };
        Ok((body, cursor))
    }
}

/// The hub's publish order, from [`TailHub::sequencer`]: publishes committed batches.
pub struct Sequencer<'a> {
    hub: &'a TailHub,
    cursor: MutexGuard<'a, Cursor>,
}

impl Sequencer<'_> {
    /// Publishes committed spans with their rowids, durations as storage keeps them (whole
    /// microseconds, negatives clamped to 0). Each frame is rendered at most once.
    pub fn publish_spans(&mut self, spans: &[SpanRecord], rowids: &[i64]) {
        let subscribers = self.hub.snapshot();
        for (span, &rowid) in spans.iter().zip(rowids) {
            self.cursor.span = rowid;
            if subscribers.is_empty() {
                continue;
            }
            let duration_us = span.duration_us();
            let cursor = *self.cursor;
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
                    record_frame(cursor, "span", &stored)
                });
                self.hub.shared.deliver(sub, frame);
            }
        }
    }

    /// Publishes committed logs with their ids, severities upper-cased as storage does. Bodies
    /// are tokenized (once) only when a subscriber's query has text terms.
    pub fn publish_logs(&mut self, logs: &[LogRecord], rowids: &[i64]) {
        let subscribers = self.hub.snapshot();
        for (log, &rowid) in logs.iter().zip(rowids) {
            self.cursor.log = rowid;
            if subscribers.is_empty() {
                continue;
            }
            let severity = log.severity.to_uppercase();
            let cursor = *self.cursor;
            let mut tokens: Option<Vec<String>> = None;
            let mut frame: Option<Bytes> = None;
            for sub in &subscribers {
                if sub.kind == TailKind::Spans
                    || !sub.query.matches_log_fields(&log.service, &severity)
                {
                    continue;
                }
                if !sub.phrases.is_empty() {
                    // A tokenizer failure matches no phrase rather than every phrase.
                    let tokens =
                        tokens.get_or_insert_with(|| tokenize(&log.body).unwrap_or_default());
                    if !sub.phrases.matches(tokens) {
                        continue;
                    }
                }
                let frame = frame.get_or_insert_with(|| {
                    let mut stored = log.clone();
                    stored.severity.clone_from(&severity);
                    record_frame(cursor, "log", &stored)
                });
                self.hub.shared.deliver(sub, frame);
            }
        }
    }
}

/// Where a resumed stream's replay starts: the client's cursor, except that a cursor past the
/// stream's start (from another database, or span rowids that restarted after retention emptied
/// the table) replays that kind from the beginning.
pub fn replay_from(last: Cursor, start: Cursor) -> Cursor {
    Cursor {
        span: if last.span > start.span { 0 } else { last.span },
        log: if last.log > start.log { 0 } else { last.log },
    }
}

/// Frames replaying what a resumed stream missed, oldest first per kind: spans with rowids in
/// `(from.span, upto.span]`, then logs with ids in `(from.log, upto.log]`, as storage selected
/// them (`PulseStore::spans_after` / `logs_after`), ending with an `id:` that moves the client to
/// `upto`, where the live frames continue. Records the storage limit left out, frames past
/// [`REPLAY_BYTES`] (the oldest go first), and frames over [`MAX_FRAME_BYTES`] are reported in
/// one `lagged` frame up front.
pub fn replay_frames(
    from: Cursor,
    upto: Cursor,
    spans: Option<Replay<SpanRecord>>,
    logs: Option<Replay<LogRecord>>,
) -> Vec<Bytes> {
    let mut dropped =
        spans.as_ref().map_or(0, |r| r.skipped) + logs.as_ref().map_or(0, |r| r.skipped);
    let mut frames: Vec<Bytes> = Vec::new();
    for (rowid, span) in spans.map_or_default(|r| r.records) {
        let cursor = Cursor {
            span: rowid,
            log: from.log,
        };
        frames.push(record_frame(cursor, "span", &span));
    }
    for (rowid, log) in logs.map_or_default(|r| r.records) {
        let cursor = Cursor {
            span: upto.span,
            log: rowid,
        };
        frames.push(record_frame(cursor, "log", &log));
    }
    let mut budget = REPLAY_BYTES;
    let mut kept = Vec::with_capacity(frames.len());
    for frame in frames.into_iter().rev() {
        if frame.len() <= MAX_FRAME_BYTES && frame.len() <= budget {
            budget -= frame.len();
            kept.push(frame);
        } else {
            dropped += 1;
        }
    }
    kept.reverse();
    let mut out = Vec::with_capacity(kept.len() + 2);
    if dropped > 0 {
        out.push(sse_frame(
            "lagged",
            &serde_json::json!({ "dropped": dropped }),
        ));
    }
    out.extend(kept);
    out.push(Bytes::from(format!("id: {upto}\n\n")));
    out
}

/// Streaming `text/event-stream` response body of one subscriber. Dropping it (the client
/// disconnected) unregisters the subscriber and releases its queued bytes.
pub struct SseBody {
    shared: Arc<Shared>,
    id: u64,
    frames: mpsc::Receiver<Bytes>,
    /// Sent before the live frames: the preamble, then any replay.
    preamble: VecDeque<Bytes>,
    keepalive: tokio::time::Interval,
}

impl SseBody {
    /// Queues replayed frames ([`replay_frames`]) ahead of the live ones.
    pub fn replay(&mut self, frames: Vec<Bytes>) {
        self.preamble.extend(frames);
    }
}

impl Body for SseBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        if let Some(preamble) = this.preamble.pop_front() {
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
            .0
    }

    /// A frame without its `id:` line, and that id.
    fn split_id(frame: &str) -> (Option<&str>, &str) {
        match frame
            .strip_prefix("id: ")
            .and_then(|rest| rest.split_once('\n'))
        {
            Some((id, rest)) => (Some(id), rest),
            None => (None, frame),
        }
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
        assert_eq!(split_id(&frame).0, Some("2:1"), "{frame}");
        assert!(
            split_id(&frame).1.starts_with("event: log\ndata: {"),
            "{frame}"
        );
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
            assert!(split_id(&frame).1.starts_with("event: span\n"), "{frame}");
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
        assert!(
            split_id(&next_text(&mut logs_only).await)
                .1
                .starts_with("event: log\n")
        );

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
            TOKENIZER.with_borrow(Option::is_none),
            "tokenizer never created"
        );
    }

    #[test]
    fn cursors_round_trip_as_event_ids() {
        let cursor = Cursor {
            span: 1042,
            log: 77,
        };
        assert_eq!(cursor.to_string(), "1042:77");
        assert_eq!(Cursor::parse(" 1042:77 "), Some(cursor));
        for bad in ["", "1042", "a:1", "1:-1", "1:2:3"] {
            assert_eq!(Cursor::parse(bad), None, "{bad}");
        }
        // A cursor past the stream's start replays that kind from the beginning.
        let start = Cursor { span: 10, log: 5 };
        assert_eq!(
            replay_from(Cursor { span: 4, log: 9 }, start),
            Cursor { span: 4, log: 0 }
        );
    }

    #[tokio::test]
    async fn frames_carry_the_cursor_of_their_record() {
        let hub = TailHub::starting_at(Cursor { span: 40, log: 7 });
        let (mut body, start) = hub
            .subscribe(parse_query("").expect("parse"), TailKind::All)
            .expect("subscribe");
        assert_eq!(start, Cursor { span: 40, log: 7 });
        let preamble = next_text(&mut body).await;
        assert!(preamble.contains("\nid: 40:7\n"), "{preamble}");

        hub.sequencer()
            .publish_spans(&[span("a", "x", 1.0), span("a", "y", 1.0)], &[41, 43]);
        hub.sequencer().publish_logs(&[log("a", "info", "z")], &[8]);
        let mut got = Vec::new();
        for _ in 0..3 {
            let frame = next_text(&mut body).await;
            got.push(split_id(&frame).0.map(str::to_owned));
        }
        assert_eq!(
            got,
            [
                Some("41:7".to_owned()),
                Some("43:7".to_owned()),
                Some("43:8".to_owned())
            ]
        );
        // A later subscriber starts where publishing stopped.
        let (_later, later_start) = hub
            .subscribe(parse_query("").expect("parse"), TailKind::All)
            .expect("subscribe");
        assert_eq!(later_start, Cursor { span: 43, log: 8 });
    }

    #[test]
    fn replays_report_what_they_leave_out_and_end_at_the_live_cursor() {
        let from = Cursor { span: 1, log: 2 };
        let upto = Cursor { span: 9, log: 6 };
        let spans = Replay {
            records: vec![(3, span("a", "x", 1.0)), (9, span("a", "y", 1.0))],
            skipped: 4,
        };
        let logs = Replay {
            records: vec![(5, log("a", "INFO", "hello"))],
            skipped: 0,
        };
        let frames: Vec<String> = replay_frames(from, upto, Some(spans), Some(logs))
            .iter()
            .map(|f| String::from_utf8(f.to_vec()).expect("utf8"))
            .collect();
        assert_eq!(frames.len(), 5, "{frames:?}");
        assert_eq!(frames[0], "event: lagged\ndata: {\"dropped\":4}\n\n");
        assert_eq!(split_id(&frames[1]).0, Some("3:2"));
        assert_eq!(split_id(&frames[2]).0, Some("9:2"));
        assert_eq!(split_id(&frames[3]).0, Some("9:5"));
        assert!(split_id(&frames[3]).1.starts_with("event: log\n"));
        assert_eq!(frames[4], "id: 9:6\n\n");

        // Nothing missed: just the cursor.
        let frames = replay_frames(from, upto, None, None);
        assert_eq!(frames, [Bytes::from("id: 9:6\n\n")]);

        // Over the byte budget the oldest frames go first.
        let big = "b".repeat(MAX_FRAME_BYTES - 1_000);
        let records: Vec<(i64, LogRecord)> =
            (1..=10).map(|i| (i, log("a", "INFO", &big))).collect();
        let frames = replay_frames(
            Cursor::default(),
            Cursor { span: 0, log: 10 },
            None,
            Some(Replay {
                records,
                skipped: 0,
            }),
        );
        let kept = REPLAY_BYTES / MAX_FRAME_BYTES;
        assert_eq!(frames.len(), kept + 2);
        let lagged = String::from_utf8(frames[0].to_vec()).expect("utf8");
        assert_eq!(data(&lagged)["dropped"], 10 - kept);
        let first = String::from_utf8(frames[1].to_vec()).expect("utf8");
        assert_eq!(
            split_id(&first).0,
            Some(format!("0:{}", 10 - kept + 1)).as_deref()
        );
    }
}
