use std::sync::Arc;

use polars::{
    chunked_array::ops::SortMultipleOptions,
    datatypes::{DataType, Field, PlSmallStr},
    frame::DataFrame,
    lazy::{
        dsl::{Expr, UnionArgs, concat},
        frame::IntoLazy,
    },
    prelude::{IdxSize, LazyFrame, NULL, PolarsResult, Schema, SchemaRef, col, lit, when},
};
use serde::{Deserialize, Serialize};
use strum::{Display, EnumCount, EnumIter, EnumString, IntoEnumIterator, IntoStaticStr};

use crate::{
    error::{ChapatyError, ChapatyResult},
    gym::trading::StateKind,
    report::{
        grouped::GroupedJournal,
        io::{Report, ReportName, ToSchema, generate_dynamic_base_name},
        journal::{ExprDefineExt, Journal, JournalCol, JournalExprExt},
        polars_ext::polars_to_chapaty_error,
    },
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Selection {
    pub df: DataFrame,
}

impl Default for Selection {
    fn default() -> Self {
        let df = DataFrame::empty_with_schema(&Self::to_schema());
        Self { df }
    }
}

impl ReportName for Selection {
    fn base_name(&self) -> String {
        generate_dynamic_base_name(&self.df, "selection")
    }
}

impl Report for Selection {
    fn as_df(&self) -> &DataFrame {
        &self.df
    }

    fn as_df_mut(&mut self) -> &mut DataFrame {
        &mut self.df
    }
}

impl ToSchema for Selection {
    fn to_schema() -> SchemaRef {
        let fields = SelectionCol::iter()
            .map(|col| {
                let dtype = match col {
                    SelectionCol::SelectionKind => DataType::String,
                    SelectionCol::SelectionRank => DataType::UInt64,
                };
                Field::new(col.into(), dtype)
            })
            .collect::<Vec<_>>();

        let mut schema = Schema::from_iter(fields);
        schema.merge_from_ref(&Journal::to_schema());
        Arc::new(schema)
    }
}

/// The maximum number of trades per kind and group.
const LIMIT: IdxSize = 100;

/// The rule by which a trade got into the [`Selection`] report.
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
    EnumCount,
)]
#[strum(serialize_all = "snake_case")]
enum SelectionKind {
    /// The open trades, newest entry first, followed by the closed trades,
    /// newest exit first.
    Latest,
    /// The closed trades with a profit, biggest profit first.
    Best,
    /// The closed trades without a profit (return <= 0), biggest loss first.
    Worst,
}

impl SelectionKind {
    #[must_use]
    fn as_str(self) -> &'static str {
        self.into()
    }

    /// Which journal rows qualify for this kind.
    fn predicate(self) -> Expr {
        let closed = is_state(StateKind::Closed);
        let returns = col(JournalCol::RealizedReturnDollars);

        match self {
            Self::Latest => col(JournalCol::TradeState).trade_executed(),
            Self::Best => closed.and(returns.gt(lit(0))),
            Self::Worst => closed.and(returns.lt_eq(lit(0))),
        }
    }

    /// The sort keys of this kind, the most significant first.
    fn sort_keys(self) -> Vec<(Expr, SortOrder)> {
        let returns = col(JournalCol::RealizedReturnDollars);

        match self {
            Self::Latest => {
                let is_open = is_state(StateKind::Active);
                // Open trades ignore the exit time, so the entry time decides.
                let closed_exit = when(is_open.clone())
                    .then(lit(NULL))
                    .otherwise(col(JournalCol::ExitTimestamp));
                vec![
                    (is_open, SortOrder::Desc),
                    (closed_exit, SortOrder::Desc),
                    (col(JournalCol::EntryTimestamp), SortOrder::Desc),
                ]
            }
            Self::Best => vec![(returns, SortOrder::Desc)],
            Self::Worst => vec![(returns, SortOrder::Asc)],
        }
    }
}

/// The direction in which a sort key orders the rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SortOrder {
    /// Smallest value first.
    Asc,
    /// Biggest value first.
    Desc,
}

/// Reads a Polars `descending` flag.
impl From<bool> for SortOrder {
    fn from(descending: bool) -> Self {
        if descending { Self::Desc } else { Self::Asc }
    }
}

/// Writes a Polars `descending` flag.
impl From<SortOrder> for bool {
    fn from(order: SortOrder) -> Self {
        order == SortOrder::Desc
    }
}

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
    EnumCount,
)]
#[strum(serialize_all = "snake_case")]
pub enum SelectionCol {
    /// The selection kind the trade belongs to (e.g., `best`, `worst`).
    SelectionKind,
    /// The position of the trade within its kind, starting at 1.
    SelectionRank,
}

impl From<SelectionCol> for PlSmallStr {
    fn from(value: SelectionCol) -> Self {
        value.as_str().into()
    }
}

impl SelectionCol {
    #[must_use]
    pub fn name(&self) -> PlSmallStr {
        (*self).into()
    }

    #[must_use]
    pub fn as_str(&self) -> &'static str {
        self.into()
    }
}

impl TryFrom<&Journal> for Selection {
    type Error = ChapatyError;

    fn try_from(j: &Journal) -> ChapatyResult<Self> {
        if j.as_df().height() == 0 {
            return Ok(Self::default());
        }

        let df = j
            .as_df()
            .clone()
            .lazy()
            .select_all()
            .and_then(LazyFrame::collect)
            .map_err(convert_err)?;

        Ok(Self { df })
    }
}

impl TryFrom<&GroupedJournal<'_>> for Selection {
    type Error = ChapatyError;

    fn try_from(gj: &GroupedJournal) -> ChapatyResult<Self> {
        let group_keys: Vec<Expr> = gj
            .group_criteria()
            .iter()
            .map(|key| col(key.name()))
            .collect();
        // Adds the key columns, such as `__symbol`.
        let trades = gj
            .source()
            .as_df()
            .clone()
            .lazy()
            .with_columns(gj.key_exprs());

        let df = trades
            .select_all_by_group(&group_keys)
            .and_then(LazyFrame::collect)
            .map_err(convert_err)?;

        Ok(Self { df })
    }
}

// ================================================================================================
// Helper
// ================================================================================================

trait SelectionFrameExt: Sized {
    /// The trades of every kind, with all rows forming one group.
    fn select_all(self) -> PolarsResult<Self>;

    /// The trades of every kind in every group, sorted by `group_keys`.
    fn select_all_by_group(self, group_keys: &[Expr]) -> PolarsResult<Self>;

    /// Stacks the trades of every kind.
    fn stack_all_selections(self, group_keys: &[Expr]) -> PolarsResult<Self>;

    /// The first [`LIMIT`] trades of one kind, per group if there are
    /// `group_keys`.
    fn select_selection(self, kind: SelectionKind, group_keys: &[Expr]) -> PolarsResult<Self>;

    /// Sorts the rows in the order of `kind`. Ties keep their order.
    fn sort_by_kind(self, kind: SelectionKind) -> Self;

    /// Keeps the first [`LIMIT`] rows of every group in the order of `kind`,
    /// and numbers them. Without `group_keys`, all rows form one group.
    fn top_of_kind(self, kind: SelectionKind, group_keys: &[Expr]) -> PolarsResult<Self>;

    /// Keeps the first [`LIMIT`] rows and numbers them.
    fn first_ranked(self) -> Self;

    /// Keeps the first [`LIMIT`] rows of every group and numbers them.
    fn first_ranked_per_group(self, group_keys: &[Expr]) -> PolarsResult<Self>;
}

impl SelectionFrameExt for LazyFrame {
    fn select_all(self) -> PolarsResult<Self> {
        self.stack_all_selections(&[])
    }

    fn select_all_by_group(self, group_keys: &[Expr]) -> PolarsResult<Self> {
        Ok(self
            .stack_all_selections(group_keys)?
            // Keeps each group together and kinds and ranks stay in order.
            .sort_by_exprs(group_keys, stable_sort()))
    }

    fn stack_all_selections(self, group_keys: &[Expr]) -> PolarsResult<Self> {
        let selections = SelectionKind::iter()
            .map(|kind| self.clone().select_selection(kind, group_keys))
            .collect::<PolarsResult<Vec<_>>>()?;

        concat(selections, UnionArgs::default())
    }

    fn select_selection(self, kind: SelectionKind, group_keys: &[Expr]) -> PolarsResult<Self> {
        // Group keys first, then the report columns in schema order.
        let columns = group_keys
            .iter()
            .cloned()
            .chain(
                Selection::to_schema()
                    .iter_names()
                    .map(|name| col(name.clone())),
            )
            .collect::<Vec<Expr>>();

        Ok(self
            .filter(kind.predicate())
            .top_of_kind(kind, group_keys)?
            .with_column(lit(kind.as_str()).alias(SelectionCol::SelectionKind))
            .select(columns))
    }

    fn top_of_kind(self, kind: SelectionKind, group_keys: &[Expr]) -> PolarsResult<Self> {
        let sorted = self.sort_by_kind(kind);

        if group_keys.is_empty() {
            Ok(sorted.first_ranked())
        } else {
            sorted.first_ranked_per_group(group_keys)
        }
    }

    fn sort_by_kind(self, kind: SelectionKind) -> Self {
        let (by, orders): (Vec<_>, Vec<_>) = kind.sort_keys().into_iter().unzip();

        self.sort_by_exprs(
            by,
            stable_sort().with_order_descending_multi(orders.into_iter().map(bool::from)),
        )
    }

    fn first_ranked(self) -> Self {
        self.limit(LIMIT).with_column(rank_expr())
    }

    fn first_ranked_per_group(self, group_keys: &[Expr]) -> PolarsResult<Self> {
        // `over` restarts the count for every group.
        let rank = rank_expr().over(group_keys)?;

        Ok(self
            .with_column(rank)
            .filter(col(SelectionCol::SelectionRank).lt_eq(lit(LIMIT))))
    }
}

/// Numbers the rows in their current order, starting at 1.
fn rank_expr() -> Expr {
    col(JournalCol::RowId)
        .cum_count(false)
        .define_as(SelectionCol::SelectionRank, DataType::UInt64)
}

fn stable_sort() -> SortMultipleOptions {
    SortMultipleOptions::default().with_maintain_order(true)
}

fn is_state(state: StateKind) -> Expr {
    col(JournalCol::TradeState).eq(lit(state.as_str()))
}

fn convert_err(e: polars::error::PolarsError) -> ChapatyError {
    polars_to_chapaty_error("selection report", e)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::report::{grouped::GroupCol, test_support::load_journal_fixture};

    // ============================================================================
    // Test Helpers
    // ============================================================================

    /// The fixture trades, each of them `times` times.
    fn repeated_journal(times: usize) -> Journal {
        let fixture = load_journal_fixture();
        let mut df = fixture.as_df().clone();
        for _ in 1..times {
            df.vstack_mut(fixture.as_df()).unwrap();
        }
        Journal::new(&df, fixture.risk_metrics_config()).unwrap()
    }

    /// The rows of a grouped selection which belong to the group of `symbol`.
    fn of_symbol(selection: &Selection, symbol: &str) -> Selection {
        let df = selection
            .as_df()
            .clone()
            .lazy()
            .filter(col(GroupCol::Symbol.name()).eq(lit(symbol)))
            .collect()
            .unwrap();
        Selection { df }
    }

    fn rows_of(selection: &Selection, kind: SelectionKind) -> DataFrame {
        selection
            .as_df()
            .clone()
            .lazy()
            .filter(col(SelectionCol::SelectionKind).eq(lit(kind.as_str())))
            .collect()
            .unwrap()
    }

    fn row_ids(selection: &Selection, kind: SelectionKind) -> Vec<u32> {
        rows_of(selection, kind)
            .column(JournalCol::RowId.as_str())
            .unwrap()
            .u32()
            .unwrap()
            .into_no_null_iter()
            .collect()
    }

    fn ranks(selection: &Selection, kind: SelectionKind) -> Vec<u64> {
        rows_of(selection, kind)
            .column(SelectionCol::SelectionRank.as_str())
            .unwrap()
            .u64()
            .unwrap()
            .into_no_null_iter()
            .collect()
    }

    // ============================================================================
    // Tests
    // ============================================================================

    #[test]
    fn test_each_kind_selects_and_orders_its_trades() {
        let selection = load_journal_fixture().selection().unwrap();

        // Pending and canceled trades are in no selection.
        assert_eq!(
            row_ids(&selection, SelectionKind::Latest),
            [6, 5, 4, 3, 2, 1]
        );
        assert_eq!(row_ids(&selection, SelectionKind::Best), [4, 5]);
        // The break even trade (3) counts as a loss.
        assert_eq!(row_ids(&selection, SelectionKind::Worst), [1, 2, 3]);
    }

    #[test]
    fn test_ranks_start_at_one_for_each_kind() {
        let selection = load_journal_fixture().selection().unwrap();

        assert_eq!(ranks(&selection, SelectionKind::Latest), [1, 2, 3, 4, 5, 6]);
        assert_eq!(ranks(&selection, SelectionKind::Best), [1, 2]);
        assert_eq!(ranks(&selection, SelectionKind::Worst), [1, 2, 3]);
    }

    #[test]
    fn test_latest_orders_open_trades_by_entry_and_closed_ones_by_exit() {
        let fixture = load_journal_fixture();
        let is_row = |id: u32| col(JournalCol::RowId).eq(lit(id));
        let last_entry = col(JournalCol::EntryTimestamp).max();
        let exit_of_row_3 = col(JournalCol::ExitTimestamp).filter(is_row(3)).first();

        // The fixture's entry and exit order agree, so change some rows to tell
        // them apart:
        // - Open trades 5 and 6: 5 exits after 6, but 6 was entered after 5.
        // - Closed trade 1 now exits last, although it was entered first.
        // - Closed trades 2 and 3 exit at the same time.
        let df = fixture
            .as_df()
            .clone()
            .lazy()
            .with_columns([
                when(is_row(5))
                    .then(lit(StateKind::Active.as_str()))
                    .otherwise(col(JournalCol::TradeState))
                    .alias(JournalCol::TradeState),
                when(is_row(1).or(is_row(5)))
                    .then(last_entry)
                    .when(is_row(6))
                    .then(col(JournalCol::EntryTimestamp))
                    .when(is_row(2).or(is_row(3)))
                    .then(exit_of_row_3)
                    .otherwise(col(JournalCol::ExitTimestamp))
                    .alias(JournalCol::ExitTimestamp),
            ])
            .collect()
            .unwrap();
        let journal = Journal::new(&df, fixture.risk_metrics_config()).unwrap();

        let selection = journal.selection().unwrap();

        // Open: 6 entered after 5. Closed: 1, then 4, then 3 which entered
        // after 2.
        assert_eq!(
            row_ids(&selection, SelectionKind::Latest),
            [6, 5, 1, 4, 3, 2]
        );
    }

    #[test]
    fn test_each_kind_holds_at_most_limit_trades() {
        let selection = repeated_journal(60).selection().unwrap();
        let expected = (1..=u64::from(LIMIT)).collect::<Vec<_>>();

        for kind in SelectionKind::iter() {
            assert_eq!(ranks(&selection, kind), expected, "kind {kind}");
        }
    }

    #[test]
    fn test_grouped_selection_ranks_within_each_group() {
        let journal = load_journal_fixture();
        let grouped = journal.group_by([GroupCol::Symbol]).selection().unwrap();

        let btc = of_symbol(&grouped, "btc-usdt");
        assert_eq!(row_ids(&btc, SelectionKind::Latest), [6, 3, 2, 1]);
        // Without a winner, the group has no best trades.
        assert_eq!(row_ids(&btc, SelectionKind::Best), [0_u32; 0]);
        assert_eq!(row_ids(&btc, SelectionKind::Worst), [1, 2, 3]);
        assert_eq!(ranks(&btc, SelectionKind::Worst), [1, 2, 3]);

        let eth = of_symbol(&grouped, "eth-usdt");
        assert_eq!(row_ids(&eth, SelectionKind::Latest), [5, 4]);
        assert_eq!(row_ids(&eth, SelectionKind::Best), [4, 5]);
        assert_eq!(row_ids(&eth, SelectionKind::Worst), [0_u32; 0]);
        assert_eq!(ranks(&eth, SelectionKind::Best), [1, 2]);

        assert_eq!(
            grouped.as_df().height(),
            btc.as_df().height() + eth.as_df().height()
        );
    }

    #[test]
    fn test_grouped_selection_matches_each_group() {
        // Large enough that the limit applies within the groups.
        let journal = repeated_journal(60);
        let grouped = journal.group_by([GroupCol::Symbol]).selection().unwrap();

        for symbol in ["btc-usdt", "eth-usdt"] {
            let rows = journal
                .as_df()
                .clone()
                .lazy()
                .filter(col(JournalCol::Symbol).eq(lit(symbol)))
                .collect()
                .unwrap();
            let expected = Journal::new(&rows, journal.risk_metrics_config())
                .unwrap()
                .selection()
                .unwrap();

            let actual = of_symbol(&grouped, symbol)
                .df
                .drop(GroupCol::Symbol.as_str())
                .unwrap();

            assert!(
                actual.equals_missing(expected.as_df()),
                "{symbol}\nactual: {actual}\nexpected: {}",
                expected.as_df()
            );
        }
    }

    #[test]
    fn test_selection_has_the_columns_of_its_schema() {
        let filled = load_journal_fixture().selection().unwrap();
        let empty = Journal::default().selection().unwrap();

        assert_eq!(filled.as_df().schema(), &Selection::to_schema());
        assert_eq!(empty.as_df().schema(), &Selection::to_schema());
        assert_eq!(empty.as_df().height(), 0);
    }

    #[test]
    fn test_grouped_selection_of_empty_journal_keeps_its_columns() {
        let filled = load_journal_fixture();
        let empty = Journal::default();

        let filled = filled.group_by([GroupCol::Symbol]).selection().unwrap();
        let empty = empty.group_by([GroupCol::Symbol]).selection().unwrap();

        assert_eq!(empty.as_df().height(), 0);
        assert_eq!(empty.as_df().schema(), filled.as_df().schema());
    }
}
