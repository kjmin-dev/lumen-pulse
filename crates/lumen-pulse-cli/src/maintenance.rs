//! Background retention of `lumen-pulse serve`: deletes telemetry past `--retention-hours`, and the
//! oldest telemetry once the database nears `--max-disk-gb`.

use std::sync::Mutex;
use std::time::{Duration, Instant};

use lumen_pulse_storage::{PruneReport, PulseStore};

use crate::server::{SharedStore, now_ms};

/// How often the database size is checked. Writes make room by themselves if the database fills
/// up faster than this.
pub const DISK_CHECK_EVERY: Duration = Duration::from_millis(200);
/// Batches are sized to hold the store lock for about this long.
const BATCH_TIME: Duration = Duration::from_millis(10);
const MIN_BATCH_ROWS: u32 = 64;
const MAX_BATCH_ROWS: u32 = 4_096;

#[derive(Debug, Clone, Copy)]
pub struct Retention {
    /// Delete telemetry older than this.
    pub max_age: Option<Duration>,
    /// Time between age passes, and between log lines about deleted rows.
    pub every: Duration,
    /// Whether the store has a disk limit to stay under.
    pub disk_limited: bool,
}

/// Runs retention until the task is dropped.
pub async fn run(store: SharedStore, retention: Retention) {
    let mut age_pass = tokio::time::interval(retention.every);
    let mut disk_check = tokio::time::interval(DISK_CHECK_EVERY);
    disk_check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut pruned_for_disk = PruneReport::default();
    loop {
        let age_due = tokio::select! {
            _ = age_pass.tick() => true,
            _ = disk_check.tick(), if retention.disk_limited => false,
        };
        let cutoff_ms = retention
            .max_age
            .filter(|_| age_due)
            .map(|age| now_ms().saturating_sub(i64::try_from(age.as_millis()).unwrap_or(i64::MAX)));
        let pass = {
            let store = std::sync::Arc::clone(&store);
            tokio::task::spawn_blocking(move || prune(&store, cutoff_ms)).await
        };
        match pass {
            Ok(Ok(pass)) => {
                pruned_for_disk += pass.disk;
                if let Some(cutoff_ms) = cutoff_ms {
                    log_pruned(&pass.age, &format!("older than {cutoff_ms}"));
                }
            }
            Ok(Err(err)) => eprintln!("lumen-pulse retention: prune failed: {err}"),
            Err(err) => eprintln!("lumen-pulse retention: prune task failed: {err}"),
        }
        if age_due {
            log_pruned(
                &std::mem::take(&mut pruned_for_disk),
                "to stay under --max-disk-gb",
            );
        }
    }
}

fn log_pruned(report: &PruneReport, why: &str) {
    if report.total() > 0 {
        eprintln!(
            "lumen-pulse retention: pruned {} spans, {} logs, {} RUM events {why}",
            report.spans, report.logs, report.rum_events
        );
    }
}

/// What one pass deleted, by reason.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Pass {
    pub age: PruneReport,
    pub disk: PruneReport,
}

/// One pass: deletes telemetry older than `cutoff_ms`, then the oldest while the store is over
/// its disk target. The store lock is released between batches.
pub fn prune(store: &Mutex<PulseStore>, cutoff_ms: Option<i64>) -> Result<Pass, String> {
    let mut pass = Pass::default();
    let mut batches = Batches { store, rows: 256 };
    if cutoff_ms.is_some() {
        while let Some(batch) =
            batches.next(|store, rows| store.prune_batch(cutoff_ms, rows).map(non_empty))?
        {
            pass.age += batch;
        }
    }
    while let Some(batch) = batches.next(|store, rows| {
        if store.over_disk_target()? {
            store.prune_batch(None, rows).map(non_empty)
        } else {
            Ok(None)
        }
    })? {
        pass.disk += batch;
    }
    Ok(pass)
}

fn non_empty(report: PruneReport) -> Option<PruneReport> {
    (report.total() > 0).then_some(report)
}

/// Runs batches under the store lock, sized to take [`BATCH_TIME`] each.
struct Batches<'s> {
    store: &'s Mutex<PulseStore>,
    rows: u32,
}

impl Batches<'_> {
    fn next<T>(
        &mut self,
        batch: impl FnOnce(&mut PulseStore, u32) -> Result<Option<T>, lumen_pulse_storage::StorageError>,
    ) -> Result<Option<T>, String> {
        let mut guard = self
            .store
            .lock()
            .map_err(|_| "store lock poisoned".to_owned())?;
        let started = Instant::now();
        let outcome = batch(&mut guard, self.rows).map_err(|err| err.to_string())?;
        drop(guard);
        let took = started.elapsed();
        if outcome.is_some() {
            self.rows = if took > BATCH_TIME {
                self.rows / 2
            } else {
                self.rows * 2
            }
            .clamp(MIN_BATCH_ROWS, MAX_BATCH_ROWS);
            // A released `Mutex` is not handed to whoever waits for it: stay away for as long as
            // the batch held it, so that requests get at least half of the store's time.
            std::thread::sleep(took);
        }
        Ok(outcome)
    }
}

#[cfg(test)]
mod tests {
    use lumen_pulse_storage::LogRecord;

    use super::*;

    #[test]
    fn a_pass_deletes_old_telemetry_in_batches_and_keeps_the_rest() {
        let mut store = PulseStore::open_in_memory().expect("open");
        let logs: Vec<LogRecord> = (0..3_000)
            .map(|i| LogRecord {
                timestamp_ms: i,
                service: "checkout".to_owned(),
                severity: "INFO".to_owned(),
                trace_id: None,
                body: "line".to_owned(),
                attributes: serde_json::json!({}),
            })
            .collect();
        store.ingest_logs(&logs).expect("logs");
        let store = Mutex::new(store);

        let pass = prune(&store, Some(2_500)).expect("age pass");
        assert_eq!((pass.age.logs, pass.disk.total()), (2_500, 0));
        assert_eq!(prune(&store, Some(2_500)).expect("again"), Pass::default());
        // Without a limit there is nothing to do for the disk.
        assert_eq!(prune(&store, None).expect("disk pass"), Pass::default());
        let kept = store.lock().expect("lock").counts().expect("counts");
        assert_eq!(kept, (0, 500, 0));
    }
}
