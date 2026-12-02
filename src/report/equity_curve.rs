use std::sync::Arc;

use chrono::{DateTime, NaiveDate};
use polars::{
    datatypes::TimeUnit,
    prelude::{
        ClosedWindow, DataFrame, DataType, Duration, DynamicGroupOptions, Field, IntoLazy,
        PlSmallStr, Schema, SchemaRef, SortMultipleOptions, all, col,
    },
};
use serde::{Deserialize, Serialize};
use strum::{Display, EnumIter, EnumString, IntoEnumIterator, IntoStaticStr};

use crate::{
    data::{common::RiskMetricsConfig, domain::utc_datetime_dtype},
    error::{ChapatyError, ChapatyResult, DataError},
    report::{
        drawdown::Drawdowns,
        io::{Report, ReportName, ToSchema},
    },
};

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    EnumString,
    Display,
    PartialOrd,
    Ord,
    EnumIter,
    IntoStaticStr,
)]
#[strum(serialize_all = "snake_case")]
pub enum EquityCurveCol {
    /// Unique identifier of the row, set by the [`EquityCurveReport`].
    RowId,
    /// Identifier for the episode this trade occurred in.
    EpisodeId,
    /// Timestamp of this cumulative return observation.
    Timestamp,
    /// Portfolio value at this timestamp (Mark to Market).
    PortfolioValue,
}

impl From<EquityCurveCol> for PlSmallStr {
    fn from(value: EquityCurveCol) -> Self {
        value.as_str().into()
    }
}

impl AsRef<str> for EquityCurveCol {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl EquityCurveCol {
    #[must_use]
    pub fn name(&self) -> PlSmallStr {
        (*self).into()
    }

    #[must_use]
    pub fn as_str(&self) -> &'static str {
        self.into()
    }
}

#[derive(Debug, Clone)]
pub struct EquityCurveReport {
    df: DataFrame,
    risk_metrics_config: RiskMetricsConfig,
}

impl EquityCurveReport {
    /// Every drawdown of the equity curve, open positions included.
    ///
    /// Rows are sorted by [`DrawdownCol::DepthPct`], largest first.
    /// [`DrawdownCol::DepthUsd`] is not sorted, so its largest value can be in
    /// a later row.
    ///
    /// The report is saved as `drawdowns`. Set a file stem to keep it apart
    /// from other drawdown reports in the same directory. The stem replaces the
    /// whole name.
    ///
    /// ```no_run
    /// # use chapaty::prelude::*;
    /// # fn export(curve: &EquityCurveReport) -> ChapatyResult<()> {
    /// let config = FileConfig::default().with_file_stem("equity_curve_drawdowns");
    /// curve.drawdowns()?.to_file_sync(&config)?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// [`DrawdownCol::DepthPct`]: crate::report::drawdown::DrawdownCol::DepthPct
    /// [`DrawdownCol::DepthUsd`]: crate::report::drawdown::DrawdownCol::DepthUsd
    ///
    /// # Errors
    /// Returns an error if the curve cannot be read.
    pub fn drawdowns(&self) -> ChapatyResult<Drawdowns> {
        self.try_into()
    }

    /// The UTC day of the first row, or `None` if the curve is empty.
    #[must_use]
    pub fn first_date(&self) -> Option<NaiveDate> {
        self.date_at(0)
    }

    /// The UTC day of the last row, or `None` if the curve is empty.
    #[must_use]
    pub fn last_date(&self) -> Option<NaiveDate> {
        self.date_at(self.df.height().checked_sub(1)?)
    }

    #[must_use]
    pub const fn risk_metrics_config(&self) -> RiskMetricsConfig {
        self.risk_metrics_config
    }

    /// Downsamples the equity curve to End-Of-Day (EOD) resolution.
    ///
    /// This reduces memory and file size by retaining only the final
    /// Mark-to-Market portfolio value for each calendar day across the entire
    /// simulation.
    ///
    /// # Time-Series Boundary Edge Cases
    ///
    /// OHLCV market data is defined as a left-inclusive, right-exclusive
    /// interval: `[open_ts, close_ts)`.
    ///
    /// To prevent the `T+1 00:00:00` flush into the next calendar day's bucket,
    /// we use Polars' `DynamicGroupOptions` with `ClosedWindow::Right`. This
    /// `(start, end]` inclusivity ensures the midnight tick is strictly
    /// evaluated as the terminal state of `T` without duplicating the row
    /// into `T+1`.
    ///
    /// # Errors
    /// Returns an error if Polars cannot group, aggregate, or collect the
    /// transformed frame.
    pub fn into_eod(self) -> ChapatyResult<Self> {
        const BUCKET_ALIAS: &str = "_bucket_ts";
        let eod_df = self
            .df
            .lazy()
            .sort(
                [EquityCurveCol::EpisodeId, EquityCurveCol::Timestamp],
                SortMultipleOptions::default(),
            )
            .with_column(col(EquityCurveCol::Timestamp).alias(BUCKET_ALIAS))
            .group_by_dynamic(
                col(BUCKET_ALIAS),
                [],
                DynamicGroupOptions {
                    every: Duration::parse("1d"),
                    period: Duration::parse("1d"),
                    offset: Duration::parse("0s"),
                    // CRITICAL: Right closure (start, end] prevents overlapping
                    // buckets and eliminates duplicate rows for midnight
                    // boundary ticks.
                    closed_window: ClosedWindow::Right,
                    ..Default::default()
                },
            )
            .agg([
                col(EquityCurveCol::EpisodeId).last(),
                col(EquityCurveCol::Timestamp).last(),
                col(EquityCurveCol::PortfolioValue).last(),
            ])
            .select([all().exclude_cols([BUCKET_ALIAS]).as_expr()])
            .collect()
            .map_err(|e| ChapatyError::Data(DataError::DataFrame(e.to_string())))?;

        Self::new(&eod_df, self.risk_metrics_config)
    }
}

impl EquityCurveReport {
    /// An equity curve of the values in `df`, which has every equity curve
    /// column except [`EquityCurveCol::RowId`]. The rows are sorted by time,
    /// equal times keep their order, and then numbered.
    pub(crate) fn new(df: &DataFrame, config: RiskMetricsConfig) -> ChapatyResult<Self> {
        let sorted_df = df
            .sort(
                [EquityCurveCol::Timestamp],
                SortMultipleOptions::default().with_maintain_order(true),
            )
            .and_then(|sorted| sorted.with_row_index(EquityCurveCol::RowId.into(), None))
            .map_err(|e| ChapatyError::Data(DataError::DataFrame(e.to_string())))?;

        Ok(Self {
            df: sorted_df,
            risk_metrics_config: config,
        })
    }
}

impl EquityCurveReport {
    /// The UTC day of the row at `index`. Rows are in time order.
    fn date_at(&self, index: usize) -> Option<NaiveDate> {
        if index >= self.df.height() {
            return None;
        }
        let column = self.df.column(EquityCurveCol::Timestamp.as_str()).ok()?;
        let ca = column.datetime().ok()?;
        let raw: i64 = ca.phys.get(index)?;
        let dt = match ca.time_unit() {
            TimeUnit::Milliseconds => DateTime::from_timestamp_millis(raw)?,
            TimeUnit::Microseconds => DateTime::from_timestamp_micros(raw)?,
            TimeUnit::Nanoseconds => DateTime::from_timestamp_nanos(raw),
        };
        Some(dt.date_naive())
    }
}

impl ReportName for EquityCurveReport {
    fn base_name(&self) -> String {
        "equity_curve".into()
    }
}

impl Report for EquityCurveReport {
    fn as_df(&self) -> &DataFrame {
        &self.df
    }

    fn as_df_mut(&mut self) -> &mut DataFrame {
        &mut self.df
    }
}

impl Default for EquityCurveReport {
    fn default() -> Self {
        let df = DataFrame::empty_with_schema(&Self::to_schema());
        Self {
            df,
            risk_metrics_config: RiskMetricsConfig::default(),
        }
    }
}

impl ToSchema for EquityCurveReport {
    fn to_schema() -> SchemaRef {
        let fields = EquityCurveCol::iter()
            .map(|col| {
                let dtype = match col {
                    EquityCurveCol::RowId | EquityCurveCol::EpisodeId => DataType::UInt32,
                    EquityCurveCol::Timestamp => utc_datetime_dtype(),
                    EquityCurveCol::PortfolioValue => DataType::Float64,
                };
                Field::new(col.into(), dtype)
            })
            .collect::<Vec<_>>();
        Arc::new(Schema::from_iter(fields))
    }
}

#[cfg(test)]
mod test {
    use std::path::PathBuf;

    use chrono::{DateTime, Utc};
    use polars::prelude::{LazyCsvReader, LazyFileListReader, PlRefPath, df};

    use super::*;

    /// Parse RFC3339 timestamp string to `DateTime`<Utc>.
    fn ts_micros(s: &str) -> i64 {
        DateTime::parse_from_rfc3339(s)
            .unwrap()
            .with_timezone(&Utc)
            .timestamp_micros()
    }

    /// Casts the mock integer timestamp column into the strict Datetime schema.
    fn format_mock_df(df: DataFrame) -> DataFrame {
        df.lazy()
            .with_column(col(EquityCurveCol::Timestamp).cast(utc_datetime_dtype()))
            .collect()
            .unwrap()
    }

    #[test]
    fn test_journal_creation_and_schema_validation() {
        let manifest_dir = env!("CARGO_MANIFEST_DIR");
        let pb = PathBuf::from(manifest_dir).join("tests/fixtures/report/input/equity_curve.csv");
        let path = PlRefPath::new(
            pb.as_os_str()
                .to_str()
                .expect("Failed to convert input file path to string"),
        );

        // The report numbers the rows, so the input has no row ids.
        let mut schema = Arc::unwrap_or_clone(EquityCurveReport::to_schema());
        schema.shift_remove(EquityCurveCol::RowId.as_str());
        let df = LazyCsvReader::new(path)
            .with_has_header(true)
            .with_schema(Some(Arc::new(schema)))
            .with_try_parse_dates(true)
            .finish()
            .expect("Failed to create LazyFrame from CSV")
            .collect()
            .expect("Failed to collect DataFrame from LazyFrame");

        let equity_curve = EquityCurveReport::new(&df, RiskMetricsConfig::default())
            .expect("Failed to create EquityCurveReport from DataFrame");
        let df = &equity_curve.as_df();

        let current_schema = df.schema();
        let expected_schema = EquityCurveReport::to_schema();

        for (name, expected_dtype) in expected_schema.iter() {
            let actual_dtype = current_schema.get(name);
            assert!(
                actual_dtype.is_some(),
                "Missing column in Journal DataFrame: {name}"
            );
            assert_eq!(
                actual_dtype.unwrap(),
                expected_dtype,
                "Type mismatch for column '{}'. Expected {:?}, got {:?}",
                name,
                expected_dtype,
                actual_dtype.unwrap()
            );
        }
    }

    #[test]
    fn test_equity_curve_into_eod_empty_dataframe() {
        // 1. Create a perfectly valid but empty report using the Default trait
        let report = EquityCurveReport::default();
        let initial_schema = Arc::clone(report.as_df().schema());

        // 2. Apply EOD downsampling
        let eod_report = report.into_eod().expect("Failed to downsample empty DF");
        let eod_df = eod_report.as_df();

        // 3. Verify Results
        // It should gracefully process the empty data and return 0 rows without
        // panicking.
        assert_eq!(eod_df.height(), 0, "Empty input should yield empty output");

        // The schema should remain perfectly perfectly intact
        let final_schema = Arc::clone(eod_df.schema());
        assert_eq!(
            initial_schema, final_schema,
            "Schema mutated during empty EOD aggregation"
        );
    }

    #[test]
    fn test_equity_curve_into_eod() {
        let input_df = format_mock_df(
            df![
                EquityCurveCol::EpisodeId => [1_u32, 1, 1, 1, 1],
                EquityCurveCol::Timestamp => [
                    ts_micros("2026-04-19T00:00:00Z"), // Day 0 Boundary
                    ts_micros("2026-04-19T12:00:00Z"),
                    ts_micros("2026-04-19T23:59:59Z"),
                    ts_micros("2026-04-20T00:00:00Z"), // Day 1 EOD (right exclusive timestamp)
                    ts_micros("2026-04-20T12:53:20Z"), // Day 2 EOD
                ],
                EquityCurveCol::PortfolioValue => [100.0, 150.0, 120.0, 90.0, 200.0]
            ]
            .unwrap(),
        );

        let expected_df = format_mock_df(
            df![
                EquityCurveCol::RowId => [0_u32, 1, 2],
                EquityCurveCol::EpisodeId => [1_u32, 1, 1],
                EquityCurveCol::Timestamp => [
                    // The Day 0 Boundary (Technically April 18 EOD)
                    ts_micros("2026-04-19T00:00:00Z"),
                    // Day 1 Terminal Flush
                    ts_micros("2026-04-20T00:00:00Z"),
                    // Day 2 EOD
                    ts_micros("2026-04-20T12:53:20Z"),
                ],
                EquityCurveCol::PortfolioValue => [100.0, 90.0, 200.0]
            ]
            .unwrap(),
        );

        let report = EquityCurveReport::new(&input_df, RiskMetricsConfig::default())
            .expect("Failed to create report");
        let eod_df = report
            .into_eod()
            .expect("Failed to downsample to EOD")
            .as_df()
            .clone();

        assert_eq!(eod_df, expected_df, "Standard EOD aggregation failed");
    }

    #[test]
    fn test_equity_curve_into_eod_episode_boundary() {
        let input_df = format_mock_df(
            df![
                EquityCurveCol::EpisodeId => [
                    1_u32, // Ep 1
                    1,    // Ep 1
                    2,    // Ep 2 (New Episode starts mid-day!)
                    2,    // Ep 2
                    2,    // Ep 2
                    2     // Ep 2
                ],
                EquityCurveCol::Timestamp => [
                    ts_micros("2026-04-19T00:00:00Z"), // Ep 1 start (Day 0 Boundary)
                    ts_micros("2026-04-19T11:59:00Z"), // Ep 1 ends
                    ts_micros("2026-04-19T12:00:00Z"), // Ep 2 starts
                    ts_micros("2026-04-19T23:59:59Z"), // Ep 2
                    ts_micros("2026-04-20T00:00:00Z"), // Ep 2, Day 1 EOD (right exclusive timestamp)
                    ts_micros("2026-04-20T12:53:20Z"), // Day 2 EOD
                ],
                EquityCurveCol::PortfolioValue => [
                    100.0,
                    120.0,
                    120.0,
                    145.0,
                    150.0, // Terminal flush value for Day 1
                    200.0
                ]
            ]
            .unwrap(),
        );

        let expected_df = format_mock_df(
            df![
                EquityCurveCol::RowId => [0_u32, 1, 2],
                EquityCurveCol::EpisodeId => [1_u32, 2, 2],
                EquityCurveCol::Timestamp => [
                    ts_micros("2026-04-19T00:00:00Z"), // Day 0 Boundary
                    ts_micros("2026-04-20T00:00:00Z"), // Day 1 EOD
                    ts_micros("2026-04-20T12:53:20Z"), // Day 2 EOD
                ],
                EquityCurveCol::PortfolioValue => [100.0, 150.0, 200.0]
            ]
            .unwrap(),
        );

        let report = EquityCurveReport::new(&input_df, RiskMetricsConfig::default())
            .expect("Failed to create report");
        let eod_df = report
            .into_eod()
            .expect("Failed to downsample to EOD")
            .as_df()
            .clone();

        assert_eq!(eod_df, expected_df, "Episode boundary stitching failed");
    }

    #[test]
    fn test_equity_curve_into_eod_microsecond_determinism() {
        // This test proves the `ClosedWindow::Both` DDIA interval logic.
        // It proves that exactly 00:00:00.000000 belongs to the previous day's
        // terminal state, but 00:00:00.000001 strictly belongs to the
        // current day.
        let input_df = format_mock_df(
            df![
                EquityCurveCol::EpisodeId => [1_u32, 1, 1, 1],
                EquityCurveCol::Timestamp => [
                    ts_micros("2026-04-19T23:59:59.999999Z"), // 1µs BEFORE midnight
                    ts_micros("2026-04-20T00:00:00.000000Z"), // EXACTLY midnight (Day 1 Terminal Flush)
                    ts_micros("2026-04-20T00:00:00.000001Z"), // 1µs AFTER midnight (Day 2 first tick)
                    ts_micros("2026-04-20T12:00:00.000000Z"), // Day 2 EOD
                ],
                EquityCurveCol::PortfolioValue => [100.0, 150.0, 160.0, 200.0]
            ]
            .unwrap(),
        );

        let expected_df = format_mock_df(
            df![
                EquityCurveCol::RowId => [0_u32, 1],
                EquityCurveCol::EpisodeId => [1_u32, 1],
                EquityCurveCol::Timestamp => [
                    // Correctly picks the exact 00:00:00.000000 boundary for Day 1
                    ts_micros("2026-04-20T00:00:00.000000Z"),
                    // Correctly groups the +1µs tick into Day 2, evaluating to the 12:00 EOD
                    ts_micros("2026-04-20T12:00:00.000000Z"),
                ],
                EquityCurveCol::PortfolioValue => [150.0, 200.0]
            ]
            .unwrap(),
        );

        let report = EquityCurveReport::new(&input_df, RiskMetricsConfig::default())
            .expect("Failed to create report");
        let eod_df = report
            .into_eod()
            .expect("Failed to downsample to EOD")
            .as_df()
            .clone();

        assert_eq!(
            eod_df, expected_df,
            "Microsecond determinism failed at boundary crossover"
        );
    }

    #[test]
    fn test_equity_curve_into_eod_sparse_data() {
        let input_df = format_mock_df(
            df![
                EquityCurveCol::EpisodeId => [1_u32, 1, 1, 1],
                EquityCurveCol::Timestamp => [
                    ts_micros("2026-04-24T10:00:00Z"), // Friday
                    ts_micros("2026-04-24T15:00:00Z"), // Friday EOD
                    // Missing Saturday (Apr 25)
                    // Missing Sunday (Apr 26)
                    ts_micros("2026-04-27T09:00:00Z"), // Monday
                    ts_micros("2026-04-27T16:00:00Z"), // Monday EOD
                ],
                EquityCurveCol::PortfolioValue => [100.0, 110.0, 110.0, 125.0]
            ]
            .unwrap(),
        );

        let expected_df = format_mock_df(
            df![
                EquityCurveCol::RowId => [0_u32, 1],
                EquityCurveCol::EpisodeId => [1_u32, 1],
                EquityCurveCol::Timestamp => [
                    ts_micros("2026-04-24T15:00:00Z"),
                    ts_micros("2026-04-27T16:00:00Z"),
                ],
                EquityCurveCol::PortfolioValue => [110.0, 125.0]
            ]
            .unwrap(),
        );

        let report = EquityCurveReport::new(&input_df, RiskMetricsConfig::default())
            .expect("Failed to create report");
        let eod_df = report
            .into_eod()
            .expect("Failed to downsample to EOD")
            .as_df()
            .clone();

        assert_eq!(eod_df, expected_df, "Sparse data EOD aggregation failed");
    }

    #[test]
    fn test_equity_curve_first_and_last_date() {
        let input_df = format_mock_df(
            df![
                EquityCurveCol::EpisodeId => [0_u32, 0, 0],
                EquityCurveCol::Timestamp => [
                    ts_micros("2026-01-03T10:00:00Z"),
                    ts_micros("2026-01-01T23:00:00Z"),
                    ts_micros("2026-01-02T12:00:00Z"),
                ],
                EquityCurveCol::PortfolioValue => [1.0, 2.0, 3.0]
            ]
            .unwrap(),
        );
        let report = EquityCurveReport::new(&input_df, RiskMetricsConfig::default())
            .expect("Failed to create report");

        assert_eq!(report.first_date(), NaiveDate::from_ymd_opt(2026, 1, 1));
        assert_eq!(report.last_date(), NaiveDate::from_ymd_opt(2026, 1, 3));
    }

    #[test]
    fn test_equity_curve_first_and_last_date_empty() {
        let report = EquityCurveReport::default();

        assert_eq!(report.first_date(), None);
        assert_eq!(report.last_date(), None);
    }

    #[test]
    fn test_equity_curve_is_sorted_by_time_and_then_numbered() {
        let input_df = format_mock_df(
            df![
                EquityCurveCol::EpisodeId => [0_u32, 0, 1],
                EquityCurveCol::Timestamp => [
                    ts_micros("2026-01-01T12:00:00Z"),
                    ts_micros("2026-01-01T10:00:00Z"),
                    ts_micros("2026-01-01T12:00:00Z"),
                ],
                EquityCurveCol::PortfolioValue => [10.0, 5.0, 20.0]
            ]
            .unwrap(),
        );

        let expected_df = format_mock_df(
            df![
                EquityCurveCol::RowId => [0_u32, 1, 2],
                EquityCurveCol::EpisodeId => [0_u32, 0, 1],
                EquityCurveCol::Timestamp => [
                    ts_micros("2026-01-01T10:00:00Z"),
                    ts_micros("2026-01-01T12:00:00Z"),
                    ts_micros("2026-01-01T12:00:00Z"),
                ],
                EquityCurveCol::PortfolioValue => [5.0, 10.0, 20.0]
            ]
            .unwrap(),
        );

        let report = EquityCurveReport::new(&input_df, RiskMetricsConfig::default())
            .expect("Failed to create report");

        assert_eq!(report.as_df(), &expected_df);
    }
}
