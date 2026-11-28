use std::sync::Arc;

use polars::{
    chunked_array::ops::{ExplodeOptions, SortMultipleOptions}, datatypes::{DataType, Field, PlSmallStr}, frame::DataFrame, lazy::{
        dsl::{Expr, UnionArgs, all, cols, concat}, frame::IntoLazy,
    }, prelude::{LazyFrame, Schema, SchemaRef, col, lit},
};
use serde::{Deserialize, Serialize};
use strum::{Display, EnumCount, EnumIter, EnumString, IntoEnumIterator, IntoStaticStr};

use crate::{
    error::{ChapatyError, ChapatyResult}, gym::trading::StateKind, report::{
        grouped::GroupedJournal, io::{Report, ReportName, ToSchema, generate_dynamic_base_name}, journal::{ExprDefineExt, Journal, JournalCol}, polars_ext::polars_to_chapaty_error,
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
                    SelectionCol::Selection => DataType::String,
                    SelectionCol::Rank => DataType::UInt64,
                };
                Field::new(col.into(), dtype)
            })
            .collect::<Vec<_>>();

        let mut schema = Schema::from_iter(fields);
        schema.merge_from_ref(&Journal::to_schema());
        Arc::new(schema)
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
    Selection,
    Rank,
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

        let journal = j.as_df().clone().lazy();
        let blocks = exprs().map(|block| journal.clone().select(block));
        let df = concat(blocks, UnionArgs::default())
            .and_then(LazyFrame::collect)
            .map_err(convert_err)?;

        Ok(Self { df })
    }
}

impl TryFrom<&GroupedJournal<'_>> for Selection {
    type Error = ChapatyError;

    fn try_from(gj: &GroupedJournal) -> ChapatyResult<Self> {
        // `selection` is one value per group and repeats, so it isn't listed.
        let list_cols: Vec<PlSmallStr> = std::iter::once(SelectionCol::Rank.name())
            .chain(JournalCol::iter().map(|c| c.name()))
            .collect();

        let blocks = exprs().map(|block| {
            gj.lazy().agg(block).explode(
                cols(list_cols.clone()),
                ExplodeOptions {
                    // A group without matching trades adds no row.
                    empty_as_null: false,
                    keep_nulls: false,
                },
            )
        });
        let df = concat(blocks, UnionArgs::default())
            .and_then(LazyFrame::collect)
            .map_err(convert_err)?;

        Ok(Self { df })
    }
}

const LIMIT: usize = 100;

fn exprs() -> [Vec<Expr>; 4] {
    [
        first_100_trades_expr(),
        latest_100_trades_expr(),
        best_100_trades_expr(),
        worst_100_trades_expr(),
    ]
}

/// One block: `selection`, `rank`, then the picked journal columns.
/// `pick` chooses and orders the values of whatever columns it is given.
fn block(name: &'static str, pick: impl Fn(Expr) -> Expr) -> Vec<Expr> {
    vec![
        lit(name).alias(SelectionCol::Selection),
        pick(col(JournalCol::RowId))
            .cum_count(false)
            .define_as(SelectionCol::Rank, DataType::UInt64),
        pick(all().as_expr())
    ]
}

fn first_100_trades_expr() -> Vec<Expr> {
    block("first", |values| {
        // The journal is already sorted by entry time.
        values.filter(executed()).head(Some(LIMIT))
    })
}

fn latest_100_trades_expr() -> Vec<Expr> {
    block("latest", |values| {
        let open = values.clone().filter(is_state(StateKind::Active)).reverse();

        let closed = is_state(StateKind::Closed);
        let exits = col(JournalCol::ExitTimestamp)
            .filter(closed.clone())
            .reverse();
        let by_exit = values
            .filter(closed)
            .reverse()
            .sort_by([exits], order(true));

        open.append(by_exit, false).head(Some(LIMIT))
    })
}

fn best_100_trades_expr() -> Vec<Expr> {
    block("best", |values| {
        let winners =
            is_state(StateKind::Closed).and(col(JournalCol::RealizedReturnDollars).gt(lit(0)));
        ranked(values, winners, true)
    })
}

fn worst_100_trades_expr() -> Vec<Expr> {
    block("worst", |values| {
        let losers =
            is_state(StateKind::Closed).and(col(JournalCol::RealizedReturnDollars).lt(lit(0)));
        ranked(values, losers, false)
    })
}

fn ranked(values: Expr, mask: Expr, descending: bool) -> Expr {
    let returns = col(JournalCol::RealizedReturnDollars).filter(mask.clone());
    values
        .filter(mask)
        .sort_by([returns], order(descending))
        .head(Some(LIMIT))
}

fn order(descending: bool) -> SortMultipleOptions {
    SortMultipleOptions::default()
        .with_order_descending(descending)
        .with_maintain_order(true)
}

fn is_state(state: StateKind) -> Expr {
    col(JournalCol::TradeState).eq(lit(state.as_str()))
}

fn executed() -> Expr {
    is_state(StateKind::Active).or(is_state(StateKind::Closed))
}

// ================================================================================================
// Helper
// ================================================================================================

fn convert_err(e: polars::error::PolarsError) -> ChapatyError {
    polars_to_chapaty_error("trade list report", e)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::report::test_support::load_journal_fixture;
}
