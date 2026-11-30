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
        grouped::{GroupedFrameExt, GroupedJournal},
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
            .selections(&[])
            .and_then(LazyFrame::collect)
            .map_err(convert_err)?;

        Ok(Self { df })
    }
}

impl TryFrom<&GroupedJournal<'_>> for Selection {
    type Error = ChapatyError;

    fn try_from(gj: &GroupedJournal) -> ChapatyResult<Self> {
        let df = gj
            .lazy_with_key_cols()
            .selections(&gj.key_cols())
            .and_then(LazyFrame::collect)
            .map_err(convert_err)?;

        Ok(Self { df })
    }
}

// ================================================================================================
// Helper
// ================================================================================================

trait SelectionFrameExt: Sized {
    /// The trades of every kind, per group if there are `group_keys`, sorted
    /// by the group keys, then by kind and rank.
    fn selections(self, group_keys: &[Expr]) -> PolarsResult<Self>;

    /// The first [`LIMIT`] trades of one kind, per group if there are
    /// `group_keys`.
    fn select_selection(self, kind: SelectionKind, group_keys: &[Expr]) -> PolarsResult<Self>;

    /// Sorts the rows in the order of `kind`. Ties keep their order.
    fn sort_by_kind(self, kind: SelectionKind) -> Self;

    /// Keeps the first [`LIMIT`] rows of every group in the order of `kind`,
    /// and numbers them. Without `group_keys`, all rows form one group.
    fn top_of_kind(self, kind: SelectionKind, group_keys: &[Expr]) -> PolarsResult<Self>;

    /// Keeps the first [`LIMIT`] rows in the order of `kind` and numbers them.
    fn first_ranked(self, kind: SelectionKind) -> Self;

    /// Keeps the first [`LIMIT`] rows of every group in the order of `kind`
    /// and numbers them.
    fn first_ranked_per_group(self, kind: SelectionKind, group_keys: &[Expr])
    -> PolarsResult<Self>;
}

impl SelectionFrameExt for LazyFrame {
    fn selections(self, group_keys: &[Expr]) -> PolarsResult<Self> {
        let kinds = SelectionKind::iter()
            .map(|kind| self.clone().select_selection(kind, group_keys))
            .collect::<PolarsResult<Vec<_>>>()?;

        Ok(concat(kinds, UnionArgs::default())?
            // Keeps each group together and kinds and ranks stay in order.
            .sort_by_group_keys(group_keys))
    }

    fn select_selection(self, kind: SelectionKind, group_keys: &[Expr]) -> PolarsResult<Self> {
        Ok(self
            .filter(kind.predicate())
            .top_of_kind(kind, group_keys)?
            .with_column(lit(kind.as_str()).alias(SelectionCol::SelectionKind))
            .select_report_cols::<Selection>(group_keys))
    }

    fn top_of_kind(self, kind: SelectionKind, group_keys: &[Expr]) -> PolarsResult<Self> {
        if group_keys.is_empty() {
            Ok(self.first_ranked(kind))
        } else {
            self.first_ranked_per_group(kind, group_keys)
        }
    }

    fn sort_by_kind(self, kind: SelectionKind) -> Self {
        let (by, orders): (Vec<_>, Vec<_>) = kind.sort_keys().into_iter().unzip();

        self.sort_by_exprs(
            by,
            stable_sort().with_order_descending_multi(orders.into_iter().map(bool::from)),
        )
    }

    fn first_ranked(self, kind: SelectionKind) -> Self {
        self.sort_by_kind(kind)
            .limit(LIMIT)
            .with_column(rank_expr())
    }

    fn first_ranked_per_group(
        self,
        kind: SelectionKind,
        group_keys: &[Expr],
    ) -> PolarsResult<Self> {
        // `over` restarts the count for every group.
        let rank = rank_expr().over(group_keys)?;

        Ok(self
            .sort_by_kind(kind)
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
