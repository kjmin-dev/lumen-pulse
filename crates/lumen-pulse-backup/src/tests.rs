use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::{BufRead, BufReader};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

use lumen_pulse_storage::{LogRecord, SpanRecord};
use serde_json::json;

use super::*;

#[derive(Clone)]
struct Object {
    body: Vec<u8>,
    metadata: Vec<(String, String)>,
}

/// What the fake does wrong for upcoming requests.
#[derive(Default)]
struct Faults {
    /// Answer this many requests with `503`.
    unavailable: usize,
    /// Store the next `PUT`, but drop the connection instead of answering.
    lose_put_response: bool,
}

/// An in-process stand-in for S3: enough of its semantics for the sync logic. Signatures and wire
/// compatibility are covered by the S3 reference examples and `mise run e2e:backup`.
#[derive(Clone, Default)]
struct FakeS3 {
    objects: Arc<Mutex<BTreeMap<String, Object>>>,
    faults: Arc<Mutex<Faults>>,
    requests: Arc<Mutex<Vec<String>>>,
}

impl FakeS3 {
    fn start() -> (Self, String) {
        let fake = Self::default();
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let endpoint = format!("http://{}", listener.local_addr().expect("addr"));
        std::thread::spawn({
            let fake = fake.clone();
            move || {
                for stream in listener.incoming().flatten() {
                    fake.serve(stream);
                }
            }
        });
        (fake, endpoint)
    }

    fn serve(&self, mut stream: TcpStream) {
        let mut reader = BufReader::new(stream.try_clone().expect("clone"));
        let mut lines = Vec::new();
        loop {
            let mut line = String::new();
            if reader.read_line(&mut line).unwrap_or(0) == 0 {
                return;
            }
            let line = line.trim_end();
            if line.is_empty() {
                break;
            }
            lines.push(line.to_owned());
        }
        let headers: Vec<(String, String)> = lines[1..]
            .iter()
            .filter_map(|line| line.split_once(':'))
            .map(|(name, value)| (name.to_ascii_lowercase(), value.trim().to_owned()))
            .collect();
        let header = |name: &str| headers.iter().find(|(n, _)| n == name).map(|(_, v)| v);
        let mut body = vec![0; header("content-length").map_or(0, |v| v.parse().expect("length"))];
        reader.read_exact(&mut body).expect("body");
        assert!(header("authorization").is_some_and(|a| a.contains("Signature=")));

        let mut start = lines[0].split(' ');
        let (method, uri) = (start.next().unwrap_or(""), start.next().unwrap_or(""));
        let (path, query) = uri.split_once('?').unwrap_or((uri, ""));
        let key = path
            .strip_prefix("/bucket")
            .expect("bucket")
            .trim_start_matches('/');
        self.requests
            .lock()
            .expect("log")
            .push(format!("{method} {key}"));

        let mut faults = self.faults.lock().expect("faults");
        let (status, extra, payload) = if faults.unavailable > 0 {
            faults.unavailable -= 1;
            (
                503,
                String::new(),
                b"<Error><Code>SlowDown</Code></Error>".to_vec(),
            )
        } else {
            self.answer(method, key, query, &headers, body)
        };
        if method == "PUT" && std::mem::take(&mut faults.lose_put_response) {
            return;
        }
        let head = format!(
            "HTTP/1.1 {status} X\r\nconnection: close\r\ncontent-length: {}\r\n{extra}\r\n",
            payload.len()
        );
        let _ = stream.write_all(head.as_bytes());
        if method != "HEAD" {
            let _ = stream.write_all(&payload);
        }
    }

    fn answer(
        &self,
        method: &str,
        key: &str,
        query: &str,
        headers: &[(String, String)],
        body: Vec<u8>,
    ) -> (u16, String, Vec<u8>) {
        let mut objects = self.objects.lock().expect("objects");
        let missing = (
            404,
            String::new(),
            b"<Error><Code>NoSuchKey</Code></Error>".to_vec(),
        );
        match method {
            "PUT" => {
                let conditional = headers
                    .iter()
                    .any(|(n, v)| n == "if-none-match" && v == "*");
                if conditional && objects.contains_key(key) {
                    return (412, String::new(), Vec::new());
                }
                let metadata = headers
                    .iter()
                    .filter(|(name, _)| name.starts_with("x-amz-meta-"))
                    .cloned()
                    .collect();
                objects.insert(key.to_owned(), Object { body, metadata });
                (200, String::new(), Vec::new())
            }
            "DELETE" => {
                objects.remove(key);
                (204, String::new(), Vec::new())
            }
            _ if key.is_empty() => (200, String::new(), list(&objects, query)),
            _ => objects.get(key).map_or(missing, |object| {
                let mut metadata = String::new();
                for (name, value) in &object.metadata {
                    let _ = write!(metadata, "{name}: {value}\r\n");
                }
                (200, metadata, object.body.clone())
            }),
        }
    }

    fn keys(&self) -> Vec<String> {
        self.objects
            .lock()
            .expect("objects")
            .keys()
            .cloned()
            .collect()
    }
}

/// `ListObjectsV2`, two entries per page.
fn list(objects: &BTreeMap<String, Object>, query: &str) -> Vec<u8> {
    let param = |name: &str| {
        query
            .split('&')
            .filter_map(|pair| pair.split_once('='))
            .find(|(n, _)| *n == name)
            .map(|(_, v)| v.replace("%2F", "/"))
    };
    let prefix = param("prefix").unwrap_or_default();
    let mut entries: Vec<String> = objects
        .keys()
        .filter_map(|key| {
            let rest = key.strip_prefix(&prefix)?;
            Some(match rest.split_once('/') {
                Some((directory, _)) if param("delimiter").is_some() => {
                    format!(
                        "<CommonPrefixes><Prefix>{prefix}{directory}/</Prefix></CommonPrefixes>"
                    )
                }
                _ => format!("<Contents><Key>{key}</Key></Contents>"),
            })
        })
        .collect();
    entries.dedup();
    let from: usize = param("continuation-token").map_or(0, |t| t.parse().expect("token"));
    let mut xml: String = entries.iter().skip(from).take(2).cloned().collect();
    if entries.len() > from + 2 {
        let _ = write!(
            xml,
            "<NextContinuationToken>{}</NextContinuationToken>",
            from + 2
        );
    }
    xml.into_bytes()
}

fn target(endpoint: &str) -> Target {
    Target {
        url: "s3://bucket/lumen/prod".to_owned(),
        endpoint: Some(endpoint.to_owned()),
        region: None,
        credentials: Credentials {
            access_key_id: "id".to_owned(),
            secret_access_key: "secret".to_owned(),
            session_token: None,
        },
    }
}

struct Fixture {
    fake: FakeS3,
    endpoint: String,
    dir: tempfile::TempDir,
    store: PulseStore,
}

impl Fixture {
    fn new() -> Self {
        let (fake, endpoint) = FakeS3::start();
        let dir = tempfile::tempdir().expect("tempdir");
        let store = PulseStore::open(dir.path().join("pulse.db")).expect("open");
        Self {
            fake,
            endpoint,
            dir,
            store,
        }
    }

    fn backup(&self) -> Backup {
        Backup::new(target(&self.endpoint), &self.dir.path().join("pulse.db")).expect("backup")
    }

    /// Ten spans and ten logs at `at_ms`.
    fn ingest(&mut self, at_ms: i64) {
        let spans: Vec<SpanRecord> = (0..10)
            .map(|i| SpanRecord {
                trace_id: format!("trace-{at_ms}"),
                span_id: format!("{i}"),
                parent_span_id: None,
                service: "checkout".to_owned(),
                name: "POST /charge".to_owned(),
                status: "ok".to_owned(),
                started_at_ms: at_ms,
                duration_ms: 1.5,
                attributes: json!({ "i": i }),
            })
            .collect();
        let logs: Vec<LogRecord> = (0..10)
            .map(|i| LogRecord {
                timestamp_ms: at_ms,
                service: "checkout".to_owned(),
                severity: "ERROR".to_owned(),
                trace_id: Some(format!("trace-{at_ms}")),
                body: format!("card declined at {at_ms}"),
                attributes: json!({ "i": i }),
            })
            .collect();
        self.store.ingest_spans(&spans).expect("spans");
        self.store.ingest_logs(&logs).expect("logs");
    }

    fn upload_map(&mut self, name: &str, at_ms: i64) {
        let map = br#"{"version":3,"sources":["a.ts"],"mappings":"AAAA"}"#;
        self.store
            .upsert_sourcemap("1.0", &format!("/{name}"), name, None, at_ms, map)
            .expect("source map");
    }

    fn restore(&self, name: &str, id: Option<&str>) -> Result<PulseStore, BackupError> {
        let path = self.dir.path().join(name);
        restore(target(&self.endpoint), id, &path)?;
        Ok(PulseStore::open(path)?)
    }

    fn segments(&self) -> usize {
        self.fake
            .keys()
            .iter()
            .filter(|key| key.contains("/segments/"))
            .count()
    }
}

#[test]
fn uploads_only_what_is_new_and_restores_all_of_it() {
    let mut fixture = Fixture::new();
    let mut backup = fixture.backup();
    assert_eq!(backup.run(0, None).expect("empty"), RunReport::default());

    fixture.ingest(1_000);
    fixture.upload_map("app.js", 1);
    let first = backup.run(1, None).expect("first");
    assert_eq!((first.segments, first.sourcemaps), (1, 1));
    assert_eq!(backup.run(2, None).expect("idle"), RunReport::default());

    fixture.ingest(2_000);
    assert_eq!(backup.run(3, None).expect("second").segments, 1);
    // A restarted server finds its place from the bucket.
    fixture.ingest(3_000);
    let mut backup = fixture.backup();
    let third = backup.run(4, None).expect("third");
    assert_eq!((third.segments, third.sourcemaps), (1, 0));
    assert_eq!(fixture.segments(), 3);

    // Replaced and deleted source maps follow; segments never change.
    fixture.upload_map("app.js", 2);
    fixture.upload_map("other.js", 2);
    assert_eq!(backup.run(5, None).expect("maps").sourcemaps, 2);
    let maps = fixture.store.list_sourcemaps(None).expect("maps");
    let other = maps
        .iter()
        .find(|m| m.url_path == "/other.js")
        .expect("other");
    fixture.store.delete_sourcemap(other.id).expect("delete");
    backup.run(6, None).expect("deletion");
    let kept = fixture.fake.keys();
    assert_eq!(
        kept.iter().filter(|k| k.contains("/sourcemaps/")).count(),
        1
    );

    let restored = fixture.restore("restored.db", None).expect("restore");
    assert_eq!(restored.counts().expect("counts"), (30, 30, 0));
    assert_eq!(restored.sourcemap_count().expect("maps"), 1);
    let query = "\"card declined\" | limit 100";
    assert_eq!(
        restored.query_logs_dsl(query).expect("restored logs"),
        fixture.store.query_logs_dsl(query).expect("logs")
    );
    let trace = "trace-2000";
    assert_eq!(
        restored.get_trace(trace).expect("restored trace"),
        fixture.store.get_trace(trace).expect("trace")
    );
}

#[test]
fn retries_and_recognizes_its_own_upload_after_a_lost_response() {
    let mut fixture = Fixture::new();
    fixture.ingest(1);
    let mut backup = fixture.backup();
    fixture.fake.faults.lock().expect("faults").unavailable = 2;
    fixture
        .fake
        .faults
        .lock()
        .expect("faults")
        .lose_put_response = true;
    assert_eq!(backup.run(0, None).expect("run").segments, 1);
    assert_eq!(fixture.segments(), 1);

    // An outage that outlasts the retries fails the run; the next one continues.
    fixture.ingest(2);
    fixture.fake.faults.lock().expect("faults").unavailable = 3;
    let err = backup.run(1, None).expect_err("outage").to_string();
    assert!(err.contains("503") && err.contains("SlowDown"), "{err}");
    assert_eq!(backup.run(2, None).expect("recovered").segments, 1);
    let restored = fixture.restore("restored.db", None).expect("restore");
    assert_eq!(restored.counts().expect("counts"), (20, 20, 0));
}

#[test]
fn a_second_writer_never_overwrites_a_segment() {
    let mut fixture = Fixture::new();
    let (mut one, mut two) = (fixture.backup(), fixture.backup());
    one.run(0, None).expect("one looks at the bucket");
    two.run(0, None).expect("two looks at the bucket");
    fixture.ingest(1);
    assert_eq!(one.run(1, None).expect("one").segments, 1);
    let stored = fixture.fake.objects.lock().expect("objects").clone();
    assert!(matches!(two.run(1, None), Err(BackupError::Conflict)));
    for (key, object) in &*fixture.fake.objects.lock().expect("objects") {
        assert_eq!(object.body, stored[key].body);
    }
    // It asks the bucket again and finds nothing left to do, in the same backup.
    let id = fixture.store.database_id().expect("id");
    assert_eq!(two.run(2, None).expect("two").segments, 0);
    fixture.ingest(2);
    assert_eq!(two.run(3, None).expect("two").segments, 1);
    assert_eq!(fixture.store.database_id().expect("id"), id);
}

#[test]
fn expired_segments_go_oldest_first_and_the_last_one_stays() {
    let mut fixture = Fixture::new();
    let mut backup = fixture.backup();
    for run in 1..=4 {
        fixture.ingest(run);
        backup.run(run * 1_000, None).expect("run");
    }
    let report = backup.run(5_000, Some(2_500)).expect("expire");
    assert_eq!(report.expired_segments, 2);
    let report = backup.run(1_000_000, Some(1)).expect("expire all");
    assert_eq!((report.expired_segments, fixture.segments()), (1, 1));

    // The remaining segment still says where to continue, and restores without the others.
    fixture.ingest(5);
    assert_eq!(
        fixture
            .backup()
            .run(1_000_001, None)
            .expect("next")
            .segments,
        1
    );
    let restored = fixture.restore("restored.db", None).expect("restore");
    assert_eq!(restored.counts().expect("counts"), (20, 20, 0));
}

#[test]
fn copies_of_a_database_never_share_a_backup() {
    let mut fixture = Fixture::new();
    fixture.ingest(1);
    fixture.backup().run(0, None).expect("backup");
    let path = fixture.dir.path().join("pulse.db");
    let copy = fixture.dir.path().join("copy.db");
    // Closing leaves a single file that can be copied.
    fixture.store = PulseStore::open_in_memory().expect("memory");
    std::fs::copy(&path, &copy).expect("copy");
    fixture.store = PulseStore::open(&path).expect("reopen");
    fixture.ingest(2);
    fixture.backup().run(1, None).expect("backup");
    let old_id = fixture.store.database_id().expect("id");

    // The copy is put back and fills up again: its cursor equals the backup's, its rows do not.
    fixture.store = PulseStore::open_in_memory().expect("memory");
    std::fs::copy(&copy, &path).expect("put the copy back");
    fixture.store = PulseStore::open(&path).expect("reopen");
    assert_eq!(fixture.store.database_id().expect("id"), old_id);
    fixture.ingest(3);
    assert_eq!(
        fixture.backup().run(2, None).expect("new backup").segments,
        1
    );
    let new_id = fixture.store.database_id().expect("id");
    assert_ne!(new_id, old_id);
    fixture.ingest(4);
    assert_eq!(
        fixture.backup().run(3, None).expect("continues").segments,
        1
    );
    assert_eq!(fixture.store.database_id().expect("id"), new_id);

    let err = fixture
        .restore("which.db", None)
        .err()
        .expect("ambiguous")
        .to_string();
    assert!(err.contains(&old_id) && err.contains(&new_id), "{err}");
    for (id, name, times) in [
        (&old_id, "old.db", vec![1, 2]),
        (&new_id, "new.db", vec![1, 3, 4]),
    ] {
        let restored = fixture.restore(name, Some(id)).expect("restore");
        let mut found: Vec<i64> = restored
            .query_spans("| limit 100")
            .expect("spans")
            .iter()
            .map(|span| span.started_at_ms)
            .collect();
        found.sort_unstable();
        found.dedup();
        assert_eq!(found, times, "{name}");
    }
}

#[test]
fn a_failed_restore_leaves_nothing_behind() {
    let mut fixture = Fixture::new();
    let mut backup = fixture.backup();
    let err = fixture.restore("x.db", None).err().expect("empty bucket");
    assert!(err.to_string().contains("no backup found"), "{err}");
    for run in 1..=3 {
        fixture.ingest(run);
        backup.run(run, None).expect("run");
    }
    let keys = fixture.fake.keys();
    let removed = fixture
        .fake
        .objects
        .lock()
        .expect("objects")
        .remove(&keys[1]);
    let err = fixture.restore("x.db", None).err().expect("gap");
    assert!(err.to_string().contains("segments missing"), "{err}");

    let mut damaged = removed.expect("object");
    damaged.body.truncate(damaged.body.len() / 2);
    fixture
        .fake
        .objects
        .lock()
        .expect("objects")
        .insert(keys[1].clone(), damaged);
    let err = fixture.restore("x.db", None).err().expect("truncated");
    assert!(matches!(err, BackupError::Corrupt(_)), "{err}");
    let left: Vec<_> = std::fs::read_dir(fixture.dir.path())
        .expect("dir")
        .flatten()
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .filter(|name| !name.starts_with("pulse.db"))
        .collect();
    assert_eq!(left, Vec::<String>::new());

    // Neither over a database, nor next to the WAL of one that is gone.
    let stale = fixture.dir.path().join("gone.db-wal");
    std::fs::write(&stale, b"frames").expect("stale WAL");
    let err = fixture.restore("gone.db", None).err().expect("stale WAL");
    assert!(
        err.to_string().contains("gone.db-wal` already exists"),
        "{err}"
    );
    let existing = restore(
        target(&fixture.endpoint),
        None,
        &fixture.dir.path().join("pulse.db"),
    );
    assert!(
        existing
            .expect_err("exists")
            .to_string()
            .contains("already exists")
    );
}

#[test]
fn validates_backup_urls() {
    let connect = |url: &str| {
        let mut target = target("https://account.r2.cloudflarestorage.com");
        target.url = url.to_owned();
        target.connect().map(|(_, prefix)| prefix)
    };
    assert_eq!(connect("s3://bucket").expect("bare"), "");
    assert_eq!(connect("s3://bucket/").expect("slash"), "");
    assert_eq!(
        connect("s3://my.bucket-1/a/b_c/").expect("prefix"),
        "a/b_c/"
    );
    for url in [
        "https://bucket/x",
        "s3://",
        "s3://Bucket",
        "s3://bucket//a",
        "s3://bucket/../a",
        "s3://bucket/a b",
    ] {
        assert!(matches!(connect(url), Err(BackupError::Config(_))), "{url}");
    }
}
