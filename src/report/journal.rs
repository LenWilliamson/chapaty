use std::sync::Arc;

use polars::prelude::{
    DataFrame, DataType, Expr, Field, PlSmallStr, Schema, SchemaRef, SortMultipleOptions, lit,
};
use serde::{Deserialize, Serialize};
use strum::{Display, EnumIter, EnumString, IntoEnumIterator, IntoStaticStr};

use crate::{
    data::{common::RiskMetricsConfig, domain::utc_datetime_dtype},
    error::{ChapatyError, ChapatyResult, DataError},
    gym::trading::StateKind,
    report::{
        cumulative_returns::CumulativeReturns,
        daily_returns::DailyReturns,
        drawdown::Drawdowns,
        grouped::{GroupCol, GroupedJournal},
        io::{Report, ReportName, ToSchema, generate_dynamic_base_name},
        monthly_returns::MonthlyReturns,
        portfolio_performance::PortfolioPerformance,
        return_histogram::ReturnHistogram,
        selection::Selection,
        trade_statistics::TradeStatistics,
    },
};

/// Represents the detailed journal recording every individual trade.
///
/// This journal serves as a comprehensive log of all trades executed during
/// backtesting. It is analogous to a trade journal or transaction log in
/// traditional finance, capturing raw trade details used for analysis and
/// performance evaluation.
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
pub enum JournalCol {
    // === Identifiers ===
    /// Unique identifier of the row, set by the [`Journal`].
    RowId,
    /// Identifier for the episode this trade occurred in.
    EpisodeId,
    /// Identifier for the trade within the episode.
    TradeId,
    /// State for the trade at the end of the episode.
    TradeState,
    /// Identifier for the agent executing the trade.
    AgentId,
    /// Unique id of the agent within a grid search. `0` for a single run.
    AgentUid,

    // === Market spec ===
    /// The market data broker (e.g., `binance`).
    DataBroker,
    /// The exchange of the data broker (e.g., `cme` from data broker
    /// `ninjatrader`).
    Exchange,
    /// The trading symbol (e.g., `btc-usdt`).
    Symbol,
    /// The kind of instrument (e.g., `spot`, `futures`).
    MarketKind,

    // === Trade configuration ===
    /// The kind of trade (e.g., `long`, `short`).
    TradeKind,
    /// The price at which the trade was entered.
    EntryPrice,
    /// The price at which the trade will be stopped to limit loss.
    StopLossPrice,
    /// The target price for taking profit.
    TakeProfitPrice,
    /// The quantity of the asset traded.
    Quantity,

    // === Expected outcomes ===
    /// The expected loss in native market price increments (e.g., ticks for
    /// futures, pips for FX).
    ExpectedLossInTicks,
    /// The expected profit in native market price increments.
    ExpectedProfitInTicks,
    /// The expected loss in dollars.
    ExpectedLossDollars,
    /// The expected profit in dollars.
    ExpectedProfitDollars,
    /// The ratio of expected reward to risk.
    RiskRewardRatio,

    // === Timestamps ===
    /// The timestamp when the trade was entered.
    EntryTimestamp,
    /// The timestamp when the trade was exited.
    ExitTimestamp,
    /// The time as of which the result of the trade is valued: the exit of a
    /// closed trade, the last mark-to-market of an active one. Null if the
    /// trade was never entered.
    ValuationTimestamp,

    // === Realized outcomes ===
    /// The price at which the trade was exited.
    ExitPrice,
    /// The reason the trade was exited (e.g., `take_profit`, `stop_loss`).
    ExitReason,
    /// The realized reward in native market price increments.
    RealizedReturnInTicks,
    /// The realized reward in dollars.
    ///
    /// For an active trade, this is the unrealized result at
    /// [`JournalCol::ValuationTimestamp`].
    RealizedReturnDollars,
}

impl TryFrom<JournalCol> for GroupCol {
    type Error = ChapatyError;

    fn try_from(value: JournalCol) -> Result<Self, Self::Error> {
        match value {
            // === Identifiers ===
            JournalCol::EpisodeId => Ok(Self::EpisodeId),
            JournalCol::TradeState => Ok(Self::TradeState),
            JournalCol::AgentId => Ok(Self::AgentId),
            JournalCol::AgentUid => Ok(Self::AgentUid),
            // === Market spec ===
            JournalCol::DataBroker => Ok(Self::DataBroker),
            JournalCol::Exchange => Ok(Self::Exchange),
            JournalCol::Symbol => Ok(Self::Symbol),
            JournalCol::MarketKind => Ok(Self::MarketKind),
            // === Trade configuration ===
            JournalCol::TradeKind => Ok(Self::TradeKind),
            // === Timestamps ===
            JournalCol::EntryTimestamp => {
                Err(DataError::UnexpectedEnumVariant(
                    "Cannot convert JournalCol::EntryTimestamp to GroupCol: ambiguous mapping (could be EntryYear, EntryQuarter, or EntryMonth)".to_string()
                ).into())
            }
            JournalCol::ValuationTimestamp => {
                Err(DataError::UnexpectedEnumVariant(
                    "Cannot convert JournalCol::ValuationTimestamp to GroupCol: ambiguous mapping (could be ValuationYear, ValuationQuarter, or ValuationMonth)".to_string()
                ).into())
            }
            // === Realized outcomes ===
            JournalCol::ExitReason => Ok(Self::ExitReason),
            // === Any other JournalCol variants that don't have GroupCol equivalents ===
            JournalCol::RowId
            | JournalCol::TradeId
            | JournalCol::EntryPrice
            | JournalCol::StopLossPrice
            | JournalCol::TakeProfitPrice
            | JournalCol::Quantity
            | JournalCol::ExpectedLossInTicks
            | JournalCol::ExpectedProfitInTicks
            | JournalCol::ExpectedLossDollars
            | JournalCol::ExpectedProfitDollars
            | JournalCol::RiskRewardRatio
            | JournalCol::ExitTimestamp
            | JournalCol::ExitPrice
            | JournalCol::RealizedReturnInTicks
            | JournalCol::RealizedReturnDollars => Err(DataError::UnexpectedEnumVariant(
                format!("JournalCol variant '{value}' has no corresponding GroupCol mapping")
            )
            .into()),
        }
    }
}

impl From<JournalCol> for PlSmallStr {
    fn from(value: JournalCol) -> Self {
        value.as_str().into()
    }
}

impl JournalCol {
    #[must_use]
    pub fn name(&self) -> PlSmallStr {
        (*self).into()
    }

    #[must_use]
    pub fn as_str(&self) -> &'static str {
        self.into()
    }
}

/// The trade journal of a backtest, with one row per trade.
///
/// Rows are always sorted by [`JournalCol::ValuationTimestamp`], oldest first,
/// which is the order in which results count towards the account value. Trades
/// valued at the same time are sorted by entry time. Trades that were never
/// entered come last.
///
/// A trade that is still open at the end of its episode is not closed. It stays
/// active, with its result at the last valuation.
#[derive(Debug, Clone)]
pub struct Journal {
    df: DataFrame,
    risk_metrics_config: RiskMetricsConfig,
}

impl ReportName for Journal {
    fn base_name(&self) -> String {
        generate_dynamic_base_name(&self.df, "journal")
    }
}

impl Report for Journal {
    fn as_df(&self) -> &DataFrame {
        &self.df
    }

    fn as_df_mut(&mut self) -> &mut DataFrame {
        &mut self.df
    }
}

impl Journal {
    /// Computes cumulative-return metrics from this journal.
    ///
    /// # Errors
    /// Returns an error if conversion to [`CumulativeReturns`] fails.
    pub fn cumulative_returns(&self) -> ChapatyResult<CumulativeReturns> {
        self.try_into()
    }

    /// Computes portfolio-performance metrics from this journal.
    ///
    /// # Errors
    /// Returns an error if conversion to [`PortfolioPerformance`] fails.
    pub fn portfolio_performance(&self) -> ChapatyResult<PortfolioPerformance> {
        self.try_into()
    }

    /// Computes trade-statistics metrics from this journal.
    ///
    /// # Errors
    /// Returns an error if conversion to [`TradeStatistics`] fails.
    pub fn trade_stats(&self) -> ChapatyResult<TradeStatistics> {
        self.try_into()
    }

    /// Selects the latest, best and worst trades of this journal.
    ///
    /// # Errors
    /// Returns an error if conversion to [`Selection`] fails.
    pub fn selection(&self) -> ChapatyResult<Selection> {
        self.try_into()
    }

    /// Profit and trade count per valuation day.
    ///
    /// # Errors
    /// Returns an error if the trades cannot be aggregated.
    pub fn daily_returns(&self) -> ChapatyResult<DailyReturns> {
        self.try_into()
    }

    /// Profit and trade count per valuation month.
    ///
    /// # Errors
    /// Returns an error if the trades cannot be aggregated.
    pub fn monthly_returns(&self) -> ChapatyResult<MonthlyReturns> {
        self.try_into()
    }

    /// A histogram of the realized profit of the closed trades.
    ///
    /// # Errors
    /// Returns an error if the returns cannot be read or binned.
    pub fn return_histogram(&self) -> ChapatyResult<ReturnHistogram> {
        self.try_into()
    }

    /// Every drawdown of the trade by trade portfolio value.
    ///
    /// Rows are sorted by [`DrawdownCol::DepthPct`], largest first.
    /// [`DrawdownCol::DepthUsd`] is not sorted, so its largest value can be in
    /// a later row.
    ///
    /// The largest values of these two columns equal
    /// [`PortfolioPerformanceCol::MaxRealizedDrawdownPct`] and
    /// [`PortfolioPerformanceCol::MaxRealizedDrawdownUsd`] of
    /// [`Journal::portfolio_performance`].
    ///
    /// [`DrawdownCol::DepthPct`]: crate::report::drawdown::DrawdownCol::DepthPct
    /// [`DrawdownCol::DepthUsd`]: crate::report::drawdown::DrawdownCol::DepthUsd
    /// [`PortfolioPerformanceCol::MaxRealizedDrawdownPct`]: crate::report::portfolio_performance::PortfolioPerformanceCol::MaxRealizedDrawdownPct
    /// [`PortfolioPerformanceCol::MaxRealizedDrawdownUsd`]: crate::report::portfolio_performance::PortfolioPerformanceCol::MaxRealizedDrawdownUsd
    ///
    /// The report is saved as `drawdowns`. Set a file stem to keep it apart
    /// from other drawdown reports in the same directory. The stem replaces the
    /// whole name.
    ///
    /// ```no_run
    /// # use chapaty::prelude::*;
    /// # fn export(journal: &Journal) -> ChapatyResult<()> {
    /// let config = FileConfig::default().with_file_stem("journal_drawdowns");
    /// journal.drawdowns()?.to_file_sync(&config)?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    /// Returns an error if the portfolio values cannot be computed.
    pub fn drawdowns(&self) -> ChapatyResult<Drawdowns> {
        self.try_into()
    }

    pub const fn risk_metrics_config(&self) -> RiskMetricsConfig {
        self.risk_metrics_config
    }

    pub fn group_by<I>(&self, keys: I) -> GroupedJournal<'_>
    where
        I: IntoIterator<Item = GroupCol>,
    {
        GroupedJournal::new(self, keys)
    }
}

impl Journal {
    /// A journal of the trades in `df`, which has every journal column except
    /// [`JournalCol::RowId`]. The rows are sorted and then numbered.
    pub(crate) fn new(df: &DataFrame, config: RiskMetricsConfig) -> ChapatyResult<Self> {
        let sorted_df = df
            .sort(
                [
                    JournalCol::ValuationTimestamp.as_str(),
                    JournalCol::EntryTimestamp.as_str(),
                ],
                SortMultipleOptions::default()
                    .with_nulls_last(true)
                    .with_maintain_order(true),
            )
            .and_then(|sorted| sorted.with_row_index(JournalCol::RowId.into(), None))
            .map_err(|e| ChapatyError::Data(DataError::DataFrame(e.to_string())))?;

        Ok(Self {
            df: sorted_df,
            risk_metrics_config: config,
        })
    }
}

impl Default for Journal {
    fn default() -> Self {
        let df = DataFrame::empty_with_schema(&Self::to_schema());
        let config = RiskMetricsConfig::default();
        Self {
            df,
            risk_metrics_config: config,
        }
    }
}

impl ToSchema for Journal {
    fn to_schema() -> SchemaRef {
        let fields = JournalCol::iter()
            .map(|col| {
                let dtype = match col {
                    JournalCol::RowId | JournalCol::EpisodeId => DataType::UInt32,

                    JournalCol::AgentUid => DataType::UInt64,

                    JournalCol::TradeState
                    | JournalCol::AgentId
                    | JournalCol::DataBroker
                    | JournalCol::Exchange
                    | JournalCol::Symbol
                    | JournalCol::MarketKind
                    | JournalCol::TradeKind
                    | JournalCol::ExitReason => DataType::String,

                    JournalCol::Quantity
                    | JournalCol::EntryPrice
                    | JournalCol::StopLossPrice
                    | JournalCol::TakeProfitPrice
                    | JournalCol::ExpectedLossDollars
                    | JournalCol::ExpectedProfitDollars
                    | JournalCol::RiskRewardRatio
                    | JournalCol::ExitPrice
                    | JournalCol::RealizedReturnDollars => DataType::Float64,

                    JournalCol::TradeId
                    | JournalCol::ExpectedLossInTicks
                    | JournalCol::ExpectedProfitInTicks
                    | JournalCol::RealizedReturnInTicks => DataType::Int64,

                    JournalCol::EntryTimestamp
                    | JournalCol::ExitTimestamp
                    | JournalCol::ValuationTimestamp => utc_datetime_dtype(),
                };
                Field::new(col.into(), dtype)
            })
            .collect::<Vec<_>>();

        Arc::new(Schema::from_iter(fields))
    }
}

// ================================================================================================
// Helper
// ================================================================================================

pub trait ExprDefineExt {
    /// Casts the expression to the specified data type and aliases it using the
    /// provided column name.
    fn define_as<C: Into<PlSmallStr>>(self, col: C, dtype: DataType) -> Expr;
}

impl ExprDefineExt for Expr {
    fn define_as<C: Into<PlSmallStr>>(self, col: C, dtype: DataType) -> Expr {
        self.cast(dtype).alias(col)
    }
}

pub trait JournalExprExt {
    /// Evaluates to true if the expression resolves to an Active or Closed
    /// state.
    fn trade_executed(self) -> Expr;

    /// Evaluates to true if the expression, meant to be
    /// [`JournalCol::TradeState`], resolves to `state`.
    fn trade_in_state(self, state: StateKind) -> Expr;

    /// Converts a boolean mask into a sum of occurrences.
    fn count_true(self) -> Expr;
}

impl JournalExprExt for Expr {
    fn trade_executed(self) -> Expr {
        self.clone()
            .eq(lit(StateKind::Active.as_str()))
            .or(self.eq(lit(StateKind::Closed.as_str())))
    }

    fn trade_in_state(self, state: StateKind) -> Expr {
        self.eq(lit(state.as_str()))
    }

    fn count_true(self) -> Expr {
        self.cast(DataType::UInt32).sum()
    }
}

#[cfg(test)]
mod test {
    use polars::{
        df,
        prelude::{IntoLazy, col},
    };

    use super::*;
    use crate::report::test_support::load_journal_fixture;

    #[test]
    fn test_journal_creation_and_schema_validation() {
        let journal = load_journal_fixture();
        let df = &journal.as_df();

        let current_schema = df.schema();
        let expected_schema = Journal::to_schema();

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
    fn test_is_executed_expr_filters_correctly() {
        let journal = load_journal_fixture();

        // Apply the filter logic
        let filtered_df = journal
            .as_df()
            .clone()
            .lazy()
            .filter(col(JournalCol::TradeState).trade_executed())
            .collect()
            .expect("Failed to apply is_executed_expr filter");

        // The fixture has 8 rows: 5 closed, 1 active, 1 pending, 1 canceled.
        // Exactly 6 rows should remain.
        assert_eq!(
            filtered_df.height(),
            6,
            "is_executed_expr should retain exactly 6 rows (Active/Closed) from the fixture, dropping Pending/Canceled."
        );

        // Explicitly verify the values left in the TradeState column
        let states = filtered_df
            .column(JournalCol::TradeState.as_str())
            .expect("Missing TradeState column")
            .str()
            .expect("TradeState column is not of type String");

        for state_opt in states.iter() {
            let state = state_opt.expect("Encountered null state");
            assert!(
                state == StateKind::Active.as_str() || state == StateKind::Closed.as_str(),
                "Found unexecuted state in filtered results: {state}"
            );
        }
    }

    #[test]
    fn test_journal_is_sorted_by_valuation_then_entry_time_and_then_numbered() {
        // Trade 2 is still open, but valued before trade 1. Trades 3 and 4 are
        // valued together. Trade 5 was never entered.
        let trades = df![
            JournalCol::TradeId.as_str() => [5_i64, 4, 3, 2, 1],
            JournalCol::EntryTimestamp.as_str() => [0_i64, 4, 3, 2, 1],
            JournalCol::ExitTimestamp.as_str() => [None, Some(9_i64), Some(9), None, Some(8)],
            JournalCol::ValuationTimestamp.as_str() => [None, Some(9_i64), Some(9), Some(5), Some(8)],
        ]
        .unwrap();

        let journal = Journal::new(&trades, RiskMetricsConfig::default()).unwrap();

        let sorted = journal
            .as_df()
            .select([JournalCol::RowId.as_str(), JournalCol::TradeId.as_str()])
            .unwrap();
        let expected = df![
            JournalCol::RowId.as_str() => [0_u32, 1, 2, 3, 4],
            JournalCol::TradeId.as_str() => [2_i64, 1, 3, 4, 5],
        ]
        .unwrap();
        assert_eq!(sorted, expected);
    }
}
