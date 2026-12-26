//! `serve --backup-url`: incremental backups on a thread of their own, and the options they share
//! with the `backup` and `restore` commands.

use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use clap::Args;
use lumen_pulse_backup::{Backup, BackupError, Credentials, Target};
use serde::Serialize;

use crate::server::now_ms;

/// The object storage service. Credentials come from `AWS_ACCESS_KEY_ID`,
/// `AWS_SECRET_ACCESS_KEY`, and optionally `AWS_SESSION_TOKEN`.
#[derive(Debug, Clone, Args)]
pub struct ServiceArgs {
    /// Endpoint of an S3-compatible service, e.g. `https://<account>.r2.cloudflarestorage.com`
    /// (default: AWS S3).
    #[arg(long, env = "LUMEN_PULSE_BACKUP_ENDPOINT")]
    backup_endpoint: Option<String>,
    /// Region of the bucket (default: `auto` with an endpoint, `us-east-1` without).
    #[arg(long, env = "AWS_REGION")]
    backup_region: Option<String>,
}

impl ServiceArgs {
    /// `url` at this service, with credentials from the environment.
    pub fn target(self, url: String) -> Result<Target, BackupError> {
        Ok(Target {
            url,
            endpoint: self.backup_endpoint,
            region: self.backup_region,
            credentials: Credentials::from_env()?,
        })
    }
}

/// How backups are going, for `/api/stats`.
#[derive(Debug, Clone, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BackupStatus {
    /// End of the last run that left nothing to upload.
    pub last_success_ms: Option<i64>,
    /// Why the last run failed; `None` once a run succeeds again.
    pub last_error: Option<String>,
    /// Segments and bytes uploaded since the server started.
    pub segments: u64,
    pub uploaded_bytes: u64,
}

pub type SharedBackupStatus = Arc<Mutex<BackupStatus>>;

/// Backs `database` up now and then every `every`, until the process exits. Being interrupted at
/// any point is fine: the next run continues from what the bucket holds.
pub fn spawn(
    target: Target,
    database: &Path,
    every: Duration,
    keep: Option<Duration>,
) -> Result<SharedBackupStatus, BackupError> {
    let mut backup = Backup::new(target, database)?;
    let keep_ms = keep.map(|keep| i64::try_from(keep.as_millis()).unwrap_or(i64::MAX));
    let status = SharedBackupStatus::default();
    let shared = Arc::clone(&status);
    std::thread::Builder::new()
        .name("lumen-pulse-backup".to_owned())
        .spawn(move || {
            loop {
                let outcome = backup.run(now_ms(), keep_ms);
                let mut status = shared.lock().unwrap_or_else(PoisonError::into_inner);
                match outcome {
                    Ok(report) => {
                        status.last_success_ms = Some(now_ms());
                        status.last_error = None;
                        status.segments += report.segments as u64;
                        status.uploaded_bytes += report.uploaded_bytes;
                    }
                    Err(err) => {
                        eprintln!("lumen-pulse backup: {err}");
                        status.last_error = Some(err.to_string());
                    }
                }
                drop(status);
                std::thread::sleep(every);
            }
        })?;
    Ok(status)
}
