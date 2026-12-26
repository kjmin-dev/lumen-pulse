//! Latency heatmaps: span counts on a matrix of time columns × logarithmic latency rows.
//!
//! Row `r` of a heatmap covers durations `[2^((row_min + r) / 8), 2^((row_min + r + 1) / 8))`
//! microseconds: eight rows per doubling, each about 9% wide, so microsecond RPCs and minute-long
//! batch jobs share one readable matrix. A span shorter than 1 µs counts in the 1 µs row. Columns
//! are `column_ms` wide and start at a multiple of `column_ms` (UTC), so refreshes line up.
//!
//! The [`EXEMPLAR_CELLS_PER_COLUMN`] slowest non-empty cells of every column carry an exemplar:
//! the cell's slowest span (the latest on a tie). Outliers live there, so a selection of an
//! outlier cluster always contains its slowest span's exemplar; the console prefetches exemplar
//! traces, which lets that waterfall open without a request. Spans of other cells are listed
//! through `/api/spans` with the selection's time and duration bounds.

use lumen_pulse_query::ParsedQuery;
use rusqlite::params_from_iter;
use rusqlite::types::Value as SqlValue;
use serde::Serialize;

use crate::{PulseStore, StorageError, to_rusqlite_values, us_to_ms};

/// Latency rows per doubling of the duration.
pub const ROWS_PER_OCTAVE: u32 = 8;
/// Slowest non-empty cells per column that carry an exemplar.
pub const EXEMPLAR_CELLS_PER_COLUMN: usize = 10;
/// Latency rows a duration can fall in: `latency_row(u64::MAX) + 1`.
const LATENCY_ROWS: usize = 64 * ROWS_PER_OCTAVE as usize;
/// Most time columns one heatmap may have.
pub const MAX_HEATMAP_COLUMNS: u32 = 720;
/// Longest time range one heatmap may cover.
pub const MAX_HEATMAP_RANGE_MS: i64 = 31 * 24 * 60 * 60 * 1000;
/// Column widths a heatmap snaps to: the smallest one that fits the requested column count.
const COLUMN_STEPS_MS: [i64; 17] = [
    1_000, 2_000, 5_000, 10_000, 15_000, 30_000, 60_000, 120_000, 300_000, 600_000, 900_000,
    1_800_000, 3_600_000, 7_200_000, 21_600_000, 43_200_000, 86_400_000,
];

/// `2^(1/8)` to `2^(7/8)`: where the rows within a doubling begin.
const STEP_EDGES: [f64; 7] = [
    1.090_507_732_665_257_7,
    1.189_207_115_002_721,
    1.296_839_554_651_009_6,
    std::f64::consts::SQRT_2,
    1.542_210_825_407_940_7,
    1.681_792_830_507_429,
    1.834_008_086_409_342_4,
];

/// The latency row of a duration: `floor(8 * log2(max(duration_us, 1)))`.
pub fn latency_row(duration_us: u64) -> i32 {
    let us = duration_us.max(1);
    // Whole octaves exactly from the bit length; the fraction from the mantissa in [1, 2).
    let octave = us.ilog2();
    #[allow(clippy::cast_precision_loss)] // ratios in [1, 2) need only a few bits
    let ratio = us as f64 / (1_u64 << octave) as f64;
    // `floor(8 · log2(ratio))`, without the logarithm: a heatmap does this for every span.
    let step: u32 = STEP_EDGES
        .iter()
        .map(|edge| u32::from(ratio >= *edge))
        .sum();
    #[allow(clippy::cast_possible_wrap)] // at most 63 * 8 + 7
    let row = (octave * ROWS_PER_OCTAVE + step) as i32;
    row
}

/// [`latency_row`] of a stored (non-negative) `duration_us`, as an index.
fn latency_index(duration_us: i64) -> usize {
    usize::try_from(latency_row(u64::try_from(duration_us).unwrap_or(0))).unwrap_or(0)
}

/// Lower edge of latency row `row`, in microseconds.
pub fn row_lower_us(row: i32) -> f64 {
    (f64::from(row) / f64::from(ROWS_PER_OCTAVE)).exp2()
}

/// `a / b` rounded up, for `a >= 0` and `b > 0`.
const fn ceil_div(a: i64, b: i64) -> i64 {
    (a + b - 1) / b
}

/// The time window and resolution of a heatmap request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeatmapWindow {
    pub from_ms: i64,
    pub to_ms: i64,
    /// Requested column count; the column width snaps up to a round step, so there may be fewer.
    pub columns: u32,
}

/// Why a heatmap window was refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum HeatmapWindowError {
    #[error("`from` must be before `to`")]
    Empty,
    #[error("a heatmap covers at most 31 days")]
    TooLong,
    #[error("`columns` must be between 1 and {MAX_HEATMAP_COLUMNS}")]
    Columns,
}

impl HeatmapWindow {
    /// Column width, first column start and column count for this window.
    pub fn layout(&self) -> Result<(i64, i64, u32), HeatmapWindowError> {
        if self.from_ms >= self.to_ms {
            return Err(HeatmapWindowError::Empty);
        }
        let range = self.to_ms - self.from_ms;
        if range > MAX_HEATMAP_RANGE_MS {
            return Err(HeatmapWindowError::TooLong);
        }
        if !(1..=MAX_HEATMAP_COLUMNS).contains(&self.columns) {
            return Err(HeatmapWindowError::Columns);
        }
        let wanted = ceil_div(range, i64::from(self.columns));
        let column_ms = COLUMN_STEPS_MS
            .into_iter()
            .find(|&step| step >= wanted)
            .unwrap_or(COLUMN_STEPS_MS[COLUMN_STEPS_MS.len() - 1]);
        let start_ms = self.from_ms.div_euclid(column_ms) * column_ms;
        let count = ceil_div(self.to_ms - start_ms, column_ms);
        // At most `columns` + 1 columns (alignment), and `columns` <= 720.
        let count = u32::try_from(count).unwrap_or(MAX_HEATMAP_COLUMNS + 1);
        Ok((column_ms, start_ms, count))
    }
}

/// The slowest span of one heatmap cell.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HeatmapExemplar {
    pub column: u32,
    /// Row index into the heatmap (`0..rows`), not the absolute latency row.
    pub row: u32,
    pub trace_id: String,
    pub span_id: String,
    pub service: String,
    pub name: String,
    pub status: String,
    pub started_at_ms: i64,
    pub duration_ms: f64,
}

/// Span counts per (time column, latency row). Serialized as camelCase JSON for
/// `GET /api/heatmap`.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LatencyHeatmap {
    /// Start of the first column (UTC milliseconds), a multiple of `column_ms`.
    pub start_ms: i64,
    pub column_ms: i64,
    pub columns: u32,
    pub rows_per_octave: u32,
    /// Absolute latency row of row 0 (see the module documentation); 0 when `rows` is 0.
    pub row_min: i32,
    /// Latency rows from the fastest to the slowest span in the window; 0 without spans.
    pub rows: u32,
    /// `columns * rows` counts, column after column, each column from the fastest row up.
    pub counts: Vec<u32>,
    /// Spans counted.
    pub total: u64,
    /// The slowest span of the [`EXEMPLAR_CELLS_PER_COLUMN`] slowest non-empty cells of each
    /// column, column after column, each column from the fastest row up.
    pub exemplars: Vec<HeatmapExemplar>,
}

impl PulseStore {
    /// Counts the spans `query` selects (its `| limit` does not apply) with
    /// `started_at_ms` in `[window.from_ms, window.to_ms)` on a [`LatencyHeatmap`].
    pub fn latency_heatmap(
        &self,
        query: &ParsedQuery,
        window: HeatmapWindow,
    ) -> Result<LatencyHeatmap, HeatmapError> {
        let (column_ms, start_ms, columns) = window.layout()?;
        let compiled = query.compile_span_sql();
        let from_param = compiled.params.len() + 1;
        let sql = format!(
            "SELECT rowid, started_at_ms, duration_us
             FROM spans
             WHERE ({}) AND started_at_ms >= ?{from_param} AND started_at_ms < ?{}",
            compiled.where_clause,
            from_param + 1,
        );
        let mut bound = to_rusqlite_values(&compiled.params);
        bound.push(SqlValue::Integer(window.from_ms));
        bound.push(SqlValue::Integer(window.to_ms));

        // Dense over every possible latency row (512); the rows actually used are cut out below.
        let cells = columns as usize * LATENCY_ROWS;
        let mut counts_all = vec![0_u32; cells];
        // Duration and rowid of each cell's slowest span; rowids grow with insertion, so a tie
        // keeps the latest span.
        let mut slowest = vec![(i64::MIN, i64::MIN); cells];
        let (mut row_lo, mut row_hi) = (LATENCY_ROWS, 0);
        let mut total = 0_u64;
        let mut stmt = self.conn.prepare(&sql)?;
        let mut rows = stmt.query(params_from_iter(bound))?;
        while let Some(row) = rows.next()? {
            let rowid: i64 = row.get(0)?;
            let started_at_ms: i64 = row.get(1)?;
            let duration_us: i64 = row.get(2)?;
            let column = usize::try_from((started_at_ms - start_ms) / column_ms)
                .unwrap_or(0)
                .min(columns as usize - 1);
            let latency = latency_index(duration_us);
            let cell = column * LATENCY_ROWS + latency;
            counts_all[cell] = counts_all[cell].saturating_add(1);
            slowest[cell] = slowest[cell].max((duration_us, rowid));
            row_lo = row_lo.min(latency);
            row_hi = row_hi.max(latency);
            total += 1;
        }
        drop(rows);
        drop(stmt);

        if total == 0 {
            return Ok(LatencyHeatmap {
                start_ms,
                column_ms,
                columns,
                rows_per_octave: ROWS_PER_OCTAVE,
                row_min: 0,
                rows: 0,
                counts: Vec::new(),
                total,
                exemplars: Vec::new(),
            });
        }
        let rows = row_hi - row_lo + 1;
        let mut counts = Vec::with_capacity(columns as usize * rows);
        let mut picks = Vec::new();
        for column in 0..columns as usize {
            let used = &counts_all[column * LATENCY_ROWS + row_lo..=column * LATENCY_ROWS + row_hi];
            counts.extend_from_slice(used);
            let first_pick = picks.len();
            for (row, _) in used.iter().enumerate().rev().filter(|(_, c)| **c > 0) {
                if picks.len() - first_pick == EXEMPLAR_CELLS_PER_COLUMN {
                    break;
                }
                let rowid = slowest[column * LATENCY_ROWS + row_lo + row].1;
                picks.push((column, row, rowid));
            }
            // Fastest row first within the column.
            picks[first_pick..].reverse();
        }
        let exemplars = self.exemplars(&picks)?;
        Ok(LatencyHeatmap {
            start_ms,
            column_ms,
            columns,
            rows_per_octave: ROWS_PER_OCTAVE,
            row_min: i32::try_from(row_lo).unwrap_or(0),
            rows: u32::try_from(rows).unwrap_or(0),
            counts,
            total,
            exemplars,
        })
    }

    fn exemplars(
        &self,
        picks: &[(usize, usize, i64)],
    ) -> Result<Vec<HeatmapExemplar>, StorageError> {
        let mut stmt = self.conn.prepare_cached(
            "SELECT trace_id, span_id, service, name, status, started_at_ms, duration_us
             FROM spans WHERE rowid = ?1",
        )?;
        picks
            .iter()
            .map(|&(column, row, rowid)| {
                stmt.query_row([rowid], |r| {
                    Ok(HeatmapExemplar {
                        column: u32::try_from(column).unwrap_or(u32::MAX),
                        row: u32::try_from(row).unwrap_or(u32::MAX),
                        trace_id: r.get(0)?,
                        span_id: r.get(1)?,
                        service: r.get(2)?,
                        name: r.get(3)?,
                        status: r.get(4)?,
                        started_at_ms: r.get(5)?,
                        duration_ms: us_to_ms(u64::try_from(r.get::<_, i64>(6)?).unwrap_or(0)),
                    })
                })
                .map_err(StorageError::from)
            })
            .collect()
    }
}

/// Why a heatmap could not be computed.
#[derive(Debug, thiserror::Error)]
pub enum HeatmapError {
    #[error(transparent)]
    Window(#[from] HeatmapWindowError),
    #[error(transparent)]
    Storage(#[from] StorageError),
}

impl From<rusqlite::Error> for HeatmapError {
    fn from(err: rusqlite::Error) -> Self {
        Self::Storage(err.into())
    }
}
