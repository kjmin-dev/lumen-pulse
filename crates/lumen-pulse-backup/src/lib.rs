//! Incremental backups of a Lumen Pulse database to S3, R2, or another S3-compatible service.
//!
//! ```text
//! s3://bucket/prefix/<database id>/segments/0000000001.sqlite.gz   rows since the last segment
//!                                  segments/0000000002.sqlite.gz
//!                                  sourcemaps/<id>-<uploaded ms>-<bytes>.sqlite.gz
//! ```
//!
//! Each run uploads what was committed since the previous one as gzipped SQLite files
//! ([`lumen_pulse_storage::SegmentReader`]). The bucket itself says how far the backup is: the last
//! segment's metadata holds the cursor to continue from. Segments are created with
//! `If-None-Match: *`, so two servers can never overwrite each other's.

mod s3;

use std::io::{Read, Write};
use std::path::Path;

use flate2::Compression;
use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use lumen_pulse_storage::{
    BackupCursor, ImportReport, PulseStore, SegmentReader, SourcemapVersion, StorageError,
};
use serde::Serialize;
use thiserror::Error;

pub use crate::s3::Credentials;
use crate::s3::{Put, S3};

/// Row data per segment, before compression.
const SEGMENT_BYTES: usize = 8 << 20;
/// Largest segment or source map accepted from a bucket, decompressed.
const MAX_SEGMENT_BYTES: u64 = 256 << 20;
const CURSOR: &str = "lumen-cursor";
const CREATED_MS: &str = "lumen-created-ms";
const UPLOAD_ID: &str = "lumen-upload-id";

#[derive(Debug, Error)]
pub enum BackupError {
    #[error("{0}")]
    Config(String),
    #[error("{request} failed: {source}")]
    Transport {
        request: String,
        source: Box<ureq::Error>,
    },
    #[error("{request} was refused with status {status}{reason}")]
    Refused {
        request: String,
        status: u16,
        reason: String,
    },
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("another process is backing up the same database to this location")]
    Conflict,
    #[error("damaged backup: {0}")]
    Corrupt(String),
    #[error("{0}")]
    Io(#[from] std::io::Error),
}

/// Where backups go.
#[derive(Clone)]
pub struct Target {
    /// `s3://bucket[/prefix]`
    pub url: String,
    /// `http(s)://host[:port]` of an S3-compatible service; AWS S3 if unset.
    pub endpoint: Option<String>,
    /// Defaults to `auto` (what R2 expects) with an endpoint and `us-east-1` without.
    pub region: Option<String>,
    pub credentials: Credentials,
}

impl Target {
    /// The client, and the key prefix: empty or with a trailing slash.
    fn connect(self) -> Result<(S3, String), BackupError> {
        let invalid = |why: &str| BackupError::Config(format!("backup URL `{}`: {why}", self.url));
        let location = self
            .url
            .strip_prefix("s3://")
            .ok_or_else(|| invalid("expected s3://bucket/prefix"))?;
        let (bucket, prefix) = location.split_once('/').unwrap_or((location, ""));
        if bucket.len() < 3
            || !bucket
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'.'))
        {
            return Err(invalid("invalid bucket name"));
        }
        let prefix = prefix.trim_end_matches('/');
        let valid_part = |part: &str| {
            !matches!(part, "" | "." | "..")
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        };
        if !prefix.is_empty() && !prefix.split('/').all(valid_part) {
            return Err(invalid(
                "the prefix may only use letters, digits, `-_.`, and `/`",
            ));
        }
        let region = self.region.as_deref().unwrap_or(match self.endpoint {
            Some(_) => "auto",
            None => "us-east-1",
        });
        let endpoint = self
            .endpoint
            .clone()
            .unwrap_or_else(|| format!("https://s3.{region}.amazonaws.com"));
        let s3 = S3::new(&endpoint, region, bucket, self.credentials.clone())?;
        let prefix = if prefix.is_empty() {
            String::new()
        } else {
            format!("{prefix}/")
        };
        Ok((s3, prefix))
    }
}

/// What one [`Backup::run`] did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunReport {
    pub segments: usize,
    pub sourcemaps: usize,
    pub uploaded_bytes: u64,
    /// Segments deleted because they are past the backup retention.
    pub expired_segments: usize,
}

/// How far the bucket is, remembered between runs.
struct Progress {
    /// Key prefix of this database's backup.
    root: String,
    database_id: String,
    first_segment: u64,
    next_segment: u64,
    cursor: BackupCursor,
    /// Upload id of the last segment; empty before the first.
    last_upload: String,
    sourcemaps: Vec<String>,
}

/// Backs one database file up to one location.
pub struct Backup {
    s3: S3,
    prefix: String,
    reader: SegmentReader,
    progress: Option<Progress>,
}

impl Backup {
    /// `database` must have been opened by [`PulseStore::open`] before. Does not connect yet.
    pub fn new(target: Target, database: &Path) -> Result<Self, BackupError> {
        let (s3, prefix) = target.connect()?;
        Ok(Self {
            s3,
            prefix,
            reader: SegmentReader::open(database)?,
            progress: None,
        })
    }

    /// Uploads everything committed since the last run, and deletes segments uploaded more than
    /// `keep_ms` ago. Whatever an interrupted or failed run did not finish, the next one does.
    pub fn run(&mut self, now_ms: i64, keep_ms: Option<i64>) -> Result<RunReport, BackupError> {
        // Taken out, so that after an error the next run asks the bucket again.
        let mut progress = match self.progress.take() {
            Some(progress) if progress.database_id == self.reader.database_id()? => progress,
            _ => self.load_progress()?,
        };
        let end = self.reader.end()?;
        let mut report = RunReport::default();
        while end.is_past(progress.cursor) {
            let segment = self.reader.read(progress.cursor, end, SEGMENT_BYTES)?;
            report.uploaded_bytes +=
                self.upload_segment(&mut progress, &segment.database, segment.end, now_ms)?;
            report.segments += 1;
        }
        self.mirror_sourcemaps(&mut progress, &mut report)?;
        if let Some(keep_ms) = keep_ms {
            self.expire(&mut progress, now_ms.saturating_sub(keep_ms), &mut report)?;
        }
        self.progress = Some(progress);
        Ok(report)
    }

    /// Finds this database's backup in the bucket. If it was not made from this file (which is an
    /// older copy put back, or a copy whose twin is backed up too), the rows after its cursor are
    /// not the rows after ours: the database gets a new id and with it a backup of its own.
    fn load_progress(&self) -> Result<Progress, BackupError> {
        let progress = self.find_progress()?;
        if progress.last_upload.is_empty() {
            return Ok(progress);
        }
        if self
            .reader
            .recorded_uploads()?
            .contains(&progress.last_upload)
        {
            return Ok(progress);
        }
        self.reader.rotate_database_id()?;
        self.find_progress()
    }

    fn find_progress(&self) -> Result<Progress, BackupError> {
        let database_id = self.reader.database_id()?;
        let root = format!("{}{database_id}/", self.prefix);
        let segments = segment_numbers(&self.s3.list(&format!("{root}segments/"))?)?;
        let mut progress = Progress {
            first_segment: 1,
            next_segment: 1,
            cursor: BackupCursor::default(),
            last_upload: String::new(),
            sourcemaps: self.s3.list(&format!("{root}sourcemaps/"))?,
            root,
            database_id,
        };
        if let (Some(first), Some(last)) = (segments.first(), segments.last()) {
            let key = segment_key(&progress.root, *last);
            let [cursor, upload] = self.s3.metadata(&key, [CURSOR, UPLOAD_ID])?;
            progress.first_segment = *first;
            progress.next_segment = last + 1;
            progress.cursor = parse_cursor(&key, &cursor)?;
            progress.last_upload = upload;
        }
        Ok(progress)
    }

    fn upload_segment(
        &self,
        progress: &mut Progress,
        database: &[u8],
        end: BackupCursor,
        now_ms: i64,
    ) -> Result<u64, BackupError> {
        let key = segment_key(&progress.root, progress.next_segment);
        let body = gzip(database)?;
        let upload = upload_id()?;
        self.reader.record_upload(&progress.last_upload, &upload)?;
        let stored = self.s3.put(
            &key,
            &body,
            &[
                (CURSOR, &format!("{}-{}-{}", end.span, end.log, end.rum)),
                (CREATED_MS, &now_ms.to_string()),
                (UPLOAD_ID, &upload),
            ],
            true,
        )?;
        // The object may also exist because an attempt whose response got lost stored it.
        if stored == Put::AlreadyExists && self.s3.metadata(&key, [UPLOAD_ID])? != [upload.as_str()]
        {
            return Err(BackupError::Conflict);
        }
        progress.next_segment += 1;
        progress.cursor = end;
        progress.last_upload = upload;
        Ok(body.len() as u64)
    }

    /// Uploads source maps the bucket does not have and deletes those the database does not have.
    fn mirror_sourcemaps(
        &self,
        progress: &mut Progress,
        report: &mut RunReport,
    ) -> Result<(), BackupError> {
        let wanted: Vec<(String, SourcemapVersion)> = self
            .reader
            .sourcemaps()?
            .into_iter()
            .map(|map| {
                let key = format!(
                    "{}sourcemaps/{}-{}-{}.sqlite.gz",
                    progress.root, map.id, map.uploaded_at_ms, map.raw_bytes
                );
                (key, map)
            })
            .collect();
        for (key, map) in &wanted {
            if !progress.sourcemaps.contains(key) {
                let body = gzip(&self.reader.read_sourcemap(map.id)?)?;
                self.s3.put(key, &body, &[], false)?;
                report.sourcemaps += 1;
                report.uploaded_bytes += body.len() as u64;
                progress.sourcemaps.push(key.clone());
            }
        }
        for key in std::mem::take(&mut progress.sourcemaps) {
            if wanted.iter().any(|(wanted, _)| *wanted == key) {
                progress.sourcemaps.push(key);
            } else {
                self.s3.delete(&key)?;
            }
        }
        Ok(())
    }

    /// Deletes segments uploaded before `cutoff_ms`, oldest first, except the last one: it holds
    /// the cursor.
    fn expire(
        &self,
        progress: &mut Progress,
        cutoff_ms: i64,
        report: &mut RunReport,
    ) -> Result<(), BackupError> {
        while progress.first_segment + 1 < progress.next_segment {
            let key = segment_key(&progress.root, progress.first_segment);
            let [created_ms] = self.s3.metadata(&key, [CREATED_MS])?;
            let created_ms: i64 = created_ms.parse().map_err(|_| {
                BackupError::Corrupt(format!("`{key}` was created at `{created_ms}`"))
            })?;
            if created_ms >= cutoff_ms {
                break;
            }
            self.s3.delete(&key)?;
            progress.first_segment += 1;
            report.expired_segments += 1;
        }
        Ok(())
    }
}

/// Downloads a backup into a new database at `path`. `database_id` picks one of several databases
/// backed up to the same location. Nothing is left at `path` if this fails.
pub fn restore(
    target: Target,
    database_id: Option<&str>,
    path: &Path,
) -> Result<ImportReport, BackupError> {
    // A WAL left behind by another database would be replayed over the restored one.
    for suffix in ["", "-wal", "-shm", "-journal"] {
        let mut name = path.as_os_str().to_owned();
        name.push(suffix);
        if Path::new(&name).try_exists()? {
            return Err(BackupError::Config(format!(
                "`{}` already exists",
                Path::new(&name).display()
            )));
        }
    }
    let (s3, prefix) = target.connect()?;
    let root = find_backup(&s3, &prefix, database_id)?;
    let segments = segment_numbers(&s3.list(&format!("{root}segments/"))?)?;
    let sourcemaps = s3.list(&format!("{root}sourcemaps/"))?;

    // Built next to its destination, so that it can be moved there in one step.
    let directory = match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    let work = tempfile::Builder::new()
        .prefix(".lumen-pulse-restore-")
        .tempdir_in(directory)?;
    let partial = work.path().join("restored.db");
    let mut store = PulseStore::open(&partial)?;
    let mut report = ImportReport::default();
    let keys = segments.iter().map(|number| segment_key(&root, *number));
    for key in keys.chain(sourcemaps) {
        let database = gunzip(&key, &s3.get(&key)?)?;
        report += store.import_segment(&database)?;
    }
    store.close()?;
    std::fs::rename(&partial, path)?;
    Ok(report)
}

fn find_backup(s3: &S3, prefix: &str, database_id: Option<&str>) -> Result<String, BackupError> {
    let found: Vec<String> = s3
        .list_directories(prefix)?
        .iter()
        .filter_map(|directory| directory.strip_prefix(prefix)?.strip_suffix('/'))
        .filter(|id| id.len() == 28 && id.bytes().all(|b| b.is_ascii_hexdigit()))
        .map(str::to_owned)
        .collect();
    let id = match (database_id, found.as_slice()) {
        (Some(id), _) if found.iter().any(|f| f == id) => id,
        (None, [only]) => only,
        (_, []) => return Err(BackupError::Config("no backup found there".to_owned())),
        // Ids start with the database's creation time, so the list is oldest first.
        _ => {
            return Err(BackupError::Config(format!(
                "choose a database id (oldest first): {}",
                found.join(", ")
            )));
        }
    };
    Ok(format!("{prefix}{id}/"))
}

fn segment_key(root: &str, number: u64) -> String {
    format!("{root}segments/{number:010}.sqlite.gz")
}

/// The numbers of consecutive segment keys. Only the oldest segments ever expire, so a gap means
/// that data is missing.
fn segment_numbers(keys: &[String]) -> Result<Vec<u64>, BackupError> {
    let mut numbers: Vec<u64> = Vec::with_capacity(keys.len());
    for key in keys {
        let number = key
            .rsplit('/')
            .next()
            .and_then(|name| name.strip_suffix(".sqlite.gz"))
            .and_then(|number| number.parse().ok())
            .ok_or_else(|| BackupError::Corrupt(format!("unexpected object `{key}`")))?;
        if numbers.last().is_some_and(|last| last + 1 != number) {
            return Err(BackupError::Corrupt(format!(
                "segments missing before `{key}`"
            )));
        }
        numbers.push(number);
    }
    Ok(numbers)
}

fn parse_cursor(key: &str, text: &str) -> Result<BackupCursor, BackupError> {
    let ids: Vec<i64> = text.split('-').filter_map(|id| id.parse().ok()).collect();
    match ids[..] {
        [span, log, rum] => Ok(BackupCursor { span, log, rum }),
        _ => Err(BackupError::Corrupt(format!("`{key}` ends at `{text}`"))),
    }
}

fn upload_id() -> Result<String, BackupError> {
    let random: [u8; 16] = ring::rand::generate(&ring::rand::SystemRandom::new())
        .map_err(|_| std::io::Error::other("no system randomness"))?
        .expose();
    Ok(u128::from_ne_bytes(random).to_string())
}

fn gzip(data: &[u8]) -> Result<Vec<u8>, BackupError> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::fast());
    encoder.write_all(data)?;
    Ok(encoder.finish()?)
}

fn gunzip(key: &str, data: &[u8]) -> Result<Vec<u8>, BackupError> {
    let mut out = Vec::new();
    GzDecoder::new(data)
        .take(MAX_SEGMENT_BYTES + 1)
        .read_to_end(&mut out)
        .map_err(|err| BackupError::Corrupt(format!("`{key}`: {err}")))?;
    if out.len() as u64 > MAX_SEGMENT_BYTES {
        return Err(BackupError::Corrupt(format!("`{key}` is too large")));
    }
    Ok(out)
}

#[cfg(test)]
mod tests;
