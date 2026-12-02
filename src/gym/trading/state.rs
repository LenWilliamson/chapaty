use std::{collections::HashMap, fmt::Debug};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use tracing::warn;

use crate::{
    data::{
        domain::{Instrument, Price, Quantity, Symbol, Tick, TradeId},
        event::MarketId,
        view::MarketView,
    },
    error::{AgentError, ChapatyError, ChapatyResult, DataError, SystemError},
    gym::{
        AgentIdentifier, Reward,
        trading::{
            action::{ACTIONS_INLINE_MARKETS, CancelCmd, MarketCloseCmd, ModifyCmd, OpenCmd},
            context::UpdateCtx,
            state::active::CloseOutcome,
            types::{RiskRewardRatio, StateKind, TerminationReason, TradeKind},
        },
    },
    sorted_vec_map::SortedVecMap,
};

mod active;
mod canceled;
mod closed;
mod pending;

// ================================================================================================
// The Entity Definition & Typestate
// ================================================================================================

pub trait TradeState: Debug + Clone + Send + Sync + 'static {}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Pending {
    created_at: DateTime<Utc>,
    limit_price: Price,
}

impl Pending {
    #[must_use]
    pub const fn created_at(&self) -> DateTime<Utc> {
        self.created_at
    }
    #[must_use]
    pub const fn limit_price(&self) -> Price {
        self.limit_price
    }
}

impl TradeState for Pending {}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Active {
    entry_ts: DateTime<Utc>,
    entry_price: Price,
    current_ts: DateTime<Utc>,
    current_price: Price,
    unrealized_pnl: f64,
}

impl Active {
    #[must_use]
    pub const fn entry_ts(&self) -> DateTime<Utc> {
        self.entry_ts
    }

    #[must_use]
    pub const fn entry_price(&self) -> Price {
        self.entry_price
    }

    #[must_use]
    pub const fn current_ts(&self) -> DateTime<Utc> {
        self.current_ts
    }

    #[must_use]
    pub const fn current_price(&self) -> Price {
        self.current_price
    }

    #[must_use]
    pub const fn unrealized_pnl(&self) -> f64 {
        self.unrealized_pnl
    }
}

impl TradeState for Active {}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Closed {
    entry_ts: DateTime<Utc>,
    entry_price: Price,
    exit_ts: DateTime<Utc>,
    exit_price: Price,
    termination_reason: TerminationReason,
    realized_pnl: f64,
}

impl Closed {
    #[must_use]
    pub const fn entry_ts(&self) -> DateTime<Utc> {
        self.entry_ts
    }

    #[must_use]
    pub const fn entry_price(&self) -> Price {
        self.entry_price
    }

    #[must_use]
    pub const fn exit_ts(&self) -> DateTime<Utc> {
        self.exit_ts
    }

    #[must_use]
    pub const fn exit_price(&self) -> Price {
        self.exit_price
    }

    #[must_use]
    pub const fn termination_reason(&self) -> TerminationReason {
        self.termination_reason
    }

    #[must_use]
    pub const fn realized_pnl(&self) -> f64 {
        self.realized_pnl
    }
}

impl TradeState for Closed {}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Canceled {
    created_at: DateTime<Utc>,
    cancel_ts: DateTime<Utc>,
    limit_price: Price,
}

impl Canceled {
    #[must_use]
    pub const fn created_at(&self) -> DateTime<Utc> {
        self.created_at
    }

    #[must_use]
    pub const fn canceled_at(&self) -> DateTime<Utc> {
        self.cancel_ts
    }

    #[must_use]
    pub const fn termination_reason(&self) -> TerminationReason {
        TerminationReason::Canceled
    }

    #[must_use]
    pub const fn limit_price(&self) -> Price {
        self.limit_price
    }
}

impl TradeState for Canceled {}

/// The Generic Trade Entity
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Trade<S: TradeState> {
    uid: TradeId,
    agent_id: AgentIdentifier,
    kind: TradeKind,
    quantity: Quantity,
    stop_loss: Option<Price>,
    take_profit: Option<Price>,
    state: S,
}

impl<S: TradeState> Trade<S> {
    pub const fn uid(&self) -> TradeId {
        self.uid
    }

    pub const fn agent_id(&self) -> &AgentIdentifier {
        &self.agent_id
    }

    pub const fn trade_kind(&self) -> &TradeKind {
        &self.kind
    }

    pub const fn quantity(&self) -> Quantity {
        self.quantity
    }

    pub const fn stop_loss(&self) -> Option<Price> {
        self.stop_loss
    }

    pub const fn take_profit(&self) -> Option<Price> {
        self.take_profit
    }

    pub const fn state(&self) -> &S {
        &self.state
    }
}

impl<S: TradeState> Trade<S> {
    fn map<NewState: TradeState, F>(self, f: F) -> Trade<NewState>
    where
        F: FnOnce(S) -> NewState,
    {
        Trade {
            uid: self.uid,
            agent_id: self.agent_id,
            kind: self.kind,
            quantity: self.quantity,
            stop_loss: self.stop_loss,
            take_profit: self.take_profit,
            state: f(self.state),
        }
    }

    fn with_take_profit(self, take_profit: Option<Price>) -> Self {
        Self {
            take_profit,
            ..self
        }
    }

    fn with_stop_loss(self, stop_loss: Option<Price>) -> Self {
        Self { stop_loss, ..self }
    }
}

// ================================================================================================
// Storage Wrapper (Enum)
// ================================================================================================

#[derive(Debug, Clone)]
pub enum State {
    Pending(Trade<Pending>),
    Active(Trade<Active>),
    Closed(Trade<Closed>),
    Canceled(Trade<Canceled>),
}

impl TryFrom<State> for Trade<Pending> {
    type Error = ChapatyError;

    fn try_from(state: State) -> Result<Self, Self::Error> {
        match state {
            State::Pending(t) => Ok(t),
            other => Err(DataError::UnexpectedEnumVariant(format!(
                "Expected Pending, got {:?}",
                StateKind::from(other)
            ))
            .into()),
        }
    }
}

impl TryFrom<State> for Trade<Active> {
    type Error = ChapatyError;

    fn try_from(state: State) -> Result<Self, Self::Error> {
        match state {
            State::Active(t) => Ok(t),
            other => Err(DataError::UnexpectedEnumVariant(format!(
                "Expected Active, got {:?}",
                StateKind::from(other)
            ))
            .into()),
        }
    }
}

impl TryFrom<State> for Trade<Closed> {
    type Error = ChapatyError;

    fn try_from(state: State) -> Result<Self, Self::Error> {
        match state {
            State::Closed(t) => Ok(t),
            other => Err(DataError::UnexpectedEnumVariant(format!(
                "Expected Closed, got {:?}",
                StateKind::from(other)
            ))
            .into()),
        }
    }
}

impl TryFrom<State> for Trade<Canceled> {
    type Error = ChapatyError;

    fn try_from(state: State) -> Result<Self, Self::Error> {
        match state {
            State::Canceled(t) => Ok(t),
            other => Err(DataError::UnexpectedEnumVariant(format!(
                "Expected Canceled, got {:?}",
                StateKind::from(other)
            ))
            .into()),
        }
    }
}

impl State {
    #[must_use]
    pub const fn trade_id(&self) -> TradeId {
        match self {
            Self::Pending(t) => t.uid,
            Self::Active(t) => t.uid,
            Self::Closed(t) => t.uid,
            Self::Canceled(t) => t.uid,
        }
    }

    #[must_use]
    pub const fn agent_id(&self) -> &AgentIdentifier {
        match self {
            Self::Pending(t) => &t.agent_id,
            Self::Active(t) => &t.agent_id,
            Self::Closed(t) => &t.agent_id,
            Self::Canceled(t) => &t.agent_id,
        }
    }

    #[must_use]
    pub const fn trade_kind(&self) -> TradeKind {
        match self {
            Self::Pending(t) => t.kind,
            Self::Active(t) => t.kind,
            Self::Closed(t) => t.kind,
            Self::Canceled(t) => t.kind,
        }
    }

    #[must_use]
    pub const fn quantity(&self) -> Quantity {
        match self {
            Self::Pending(t) => t.quantity,
            Self::Active(t) => t.quantity,
            Self::Closed(t) => t.quantity,
            Self::Canceled(t) => t.quantity,
        }
    }

    #[must_use]
    pub const fn stop_loss(&self) -> Option<Price> {
        match self {
            Self::Pending(t) => t.stop_loss,
            Self::Active(t) => t.stop_loss,
            Self::Closed(t) => t.stop_loss,
            Self::Canceled(t) => t.stop_loss,
        }
    }

    #[must_use]
    pub const fn take_profit(&self) -> Option<Price> {
        match self {
            Self::Pending(t) => t.take_profit,
            Self::Active(t) => t.take_profit,
            Self::Closed(t) => t.take_profit,
            Self::Canceled(t) => t.take_profit,
        }
    }

    #[must_use]
    pub const fn anticipated_entry_price(&self) -> Price {
        match self {
            Self::Pending(t) => t.state.limit_price,
            Self::Active(t) => t.state.entry_price,
            Self::Closed(t) => t.state.entry_price,
            Self::Canceled(t) => t.state.limit_price,
        }
    }

    /// Calculates the expected loss in Ticks based on the Stop Loss.
    #[must_use]
    pub fn expected_loss_in_ticks(&self, symbol: Symbol) -> Option<Tick> {
        let (ref_price, sl) = self.get_risk_params()?;
        let diff = self.trade_kind().price_diff(ref_price, sl);
        // Result is usually negative for a Stop Loss; we want magnitude
        // (absolute ticks).
        Some(Tick(symbol.price_to_ticks(diff).0.abs()))
    }

    /// Calculates the expected profit in Ticks based on the Take Profit.
    #[must_use]
    pub fn expected_profit_in_ticks(&self, symbol: Symbol) -> Option<Tick> {
        let (ref_price, tp) = self.get_reward_params()?;
        let diff = self.trade_kind().price_diff(ref_price, tp);
        Some(Tick(symbol.price_to_ticks(diff).0.abs()))
    }

    /// Calculates the expected loss in USD (Absolute Value) based on Stop Loss.
    #[must_use]
    pub fn expected_loss_in_usd(&self, symbol: Symbol) -> Option<f64> {
        let (ref_price, sl) = self.get_risk_params()?;
        let qty = self.quantity(); // Uses the helper we defined earlier

        // Use clean PnL math
        let pnl = self.trade_kind().calculate_pnl(ref_price, sl, qty, symbol);
        Some(pnl.abs())
    }

    /// Calculates the expected profit in USD (Absolute Value) based on Take
    /// Profit.
    #[must_use]
    pub fn expected_profit_in_usd(&self, symbol: Symbol) -> Option<f64> {
        let (ref_price, tp) = self.get_reward_params()?;
        let qty = self.quantity();

        let pnl = self.trade_kind().calculate_pnl(ref_price, tp, qty, symbol);
        Some(pnl.abs())
    }

    /// Computes the Risk-Reward Ratio based on SL/TP settings.
    #[must_use]
    pub fn risk_reward_ratio(&self, symbol: Symbol) -> Option<RiskRewardRatio> {
        // We need both parameters to exist to calculate a ratio
        let risk = self.expected_loss_in_usd(symbol)?;
        let reward = self.expected_profit_in_usd(symbol)?;

        Some(RiskRewardRatio::new(risk, reward))
    }

    /// Returns the "Clean" USD `PnL` directly from the storage fields.
    #[must_use]
    pub const fn pnl_usd(&self) -> Option<f64> {
        match self {
            // Already calculated via tick-math during `update`
            Self::Active(t) => Some(t.state.unrealized_pnl),

            // Already calculated via tick-math during `close`
            Self::Closed(t) => Some(t.state.realized_pnl),

            _ => None,
        }
    }

    /// Calculates the Price Distance in Ticks.
    ///
    /// We re-calculate this on the fly because `Active` state stores USD, not
    /// Ticks. However, because `entry` and `current/exit` are **Guaranteed
    /// Clean** (snapped to grid), this calculation is strictly
    /// deterministic and free of artifacts.
    #[must_use]
    pub fn pnl_ticks(&self, symbol: Symbol) -> Option<Tick> {
        match self {
            Self::Active(t) => {
                // Use your existing helper
                let diff = t
                    .kind
                    .price_diff(t.state.entry_price, t.state.current_price);
                Some(symbol.price_to_ticks(diff))
            }
            Self::Closed(t) => {
                // Use your existing helper
                let diff = t.kind.price_diff(t.state.entry_price, t.state.exit_price);
                Some(symbol.price_to_ticks(diff))
            }
            _ => None,
        }
    }

    /// Returns the timestamp when the trade was effectively entered
    /// (Active/Closed only).
    #[must_use]
    pub const fn entry_ts(&self) -> Option<DateTime<Utc>> {
        match self {
            Self::Active(t) => Some(t.state.entry_ts),
            Self::Closed(t) => Some(t.state.entry_ts),
            // Pending/Canceled never entered the market
            Self::Pending(_) | Self::Canceled(_) => None,
        }
    }

    /// Returns the timestamp when the trade ended (Closed/Canceled only).
    #[must_use]
    pub const fn exit_ts(&self) -> Option<DateTime<Utc>> {
        match self {
            Self::Closed(t) => Some(t.state.exit_ts),
            Self::Canceled(t) => Some(t.state.cancel_ts),
            _ => None,
        }
    }

    /// Returns the time as of which the result of the trade is valued: the
    /// exit of a closed trade, the last mark-to-market of an active one
    /// (Active/Closed only).
    #[must_use]
    pub const fn valuation_ts(&self) -> Option<DateTime<Utc>> {
        match self {
            Self::Active(t) => Some(t.state.current_ts),
            Self::Closed(t) => Some(t.state.exit_ts),
            Self::Pending(_) | Self::Canceled(_) => None,
        }
    }

    /// Returns the price at which the trade was closed.
    #[must_use]
    pub const fn exit_price(&self) -> Option<Price> {
        match self {
            Self::Closed(t) => Some(t.state.exit_price),
            // Canceled orders don't have a price execution
            _ => None,
        }
    }

    /// Returns the reason why the trade ended.
    #[must_use]
    pub const fn exit_reason(&self) -> Option<TerminationReason> {
        match self {
            Self::Closed(t) => Some(t.state.termination_reason()),
            // Canceled usually implies "Cancel" reason, handled by the struct
            // helper
            Self::Canceled(t) => Some(t.state.termination_reason()),
            _ => None,
        }
    }

    #[must_use]
    pub fn kind(&self) -> StateKind {
        self.into()
    }

    #[must_use]
    pub const fn is_pending(&self) -> bool {
        matches!(self, Self::Pending(_))
    }

    #[must_use]
    pub const fn is_active(&self) -> bool {
        matches!(self, Self::Active(_))
    }

    #[must_use]
    pub const fn is_closed(&self) -> bool {
        matches!(self, Self::Closed(_))
    }

    #[must_use]
    pub const fn is_canceled(&self) -> bool {
        matches!(self, Self::Canceled(_))
    }
}

impl State {
    /// Restores the original Stop Loss and Take Profit values across any valid
    /// state.
    fn with_restored_triggers(self, sl: Option<Price>, tp: Option<Price>) -> Self {
        match self {
            Self::Pending(t) => Self::Pending(t.with_stop_loss(sl).with_take_profit(tp)),
            Self::Active(t) => Self::Active(t.with_stop_loss(sl).with_take_profit(tp)),
            Self::Closed(c) => Self::Closed(c.with_stop_loss(sl).with_take_profit(tp)),
            Self::Canceled(c) => Self::Canceled(c.with_stop_loss(sl).with_take_profit(tp)),
        }
    }

    /// Extracts (Entry/Limit Price, Stop Loss Price) if SL exists.
    fn get_risk_params(&self) -> Option<(Price, Price)> {
        let sl = self.stop_loss()?;
        let ref_price = self.anticipated_entry_price();
        Some((ref_price, sl))
    }

    /// Extracts (Entry/Limit Price, Take Profit Price) if TP exists.
    fn get_reward_params(&self) -> Option<(Price, Price)> {
        let tp = self.take_profit()?;
        let ref_price = self.anticipated_entry_price();
        Some((ref_price, tp))
    }
}

impl From<&State> for StateKind {
    fn from(value: &State) -> Self {
        match value {
            State::Pending(_) => Self::Pending,
            State::Active(_) => Self::Active,
            State::Closed(_) => Self::Closed,
            State::Canceled(_) => Self::Canceled,
        }
    }
}

impl From<State> for StateKind {
    fn from(value: State) -> Self {
        (&value).into()
    }
}

// ================================================================================================
// Repository (States)
// ================================================================================================

#[derive(Debug, Clone)]
pub struct States {
    /// **HOT PATH:** Only Active and Pending trades.
    /// Contiguous memory. Fast iteration.
    live: SortedVecMap<MarketId, Vec<State>, ACTIONS_INLINE_MARKETS>,

    /// **COLD PATH:** Closed and Canceled trades.
    /// We never iterate this during updates.
    archive: SortedVecMap<MarketId, Vec<State>, ACTIONS_INLINE_MARKETS>,

    /// Secondary Index: `TradeId` -> idx
    /// Allows O(1) lookup of any trade in live.
    live_index: HashMap<TradeId, (MarketId, usize)>,

    /// **TRANSIENT:** Accumulated reward for the current step only.
    /// Resets to `0.0` after every step.
    step_reward: f64,

    /// **PERSISTENT:** `Total Realized + Unrealized PnL` since the episode
    /// began. Does NOT reset. Monotonically tracks the portfolio curve.
    cumulative_pnl: f64,
}

impl Default for States {
    fn default() -> Self {
        Self {
            live: SortedVecMap::new_inline(),
            archive: SortedVecMap::new_inline(),
            live_index: HashMap::default(),
            step_reward: 0.0,
            cumulative_pnl: 0.0,
        }
    }
}

impl States {
    // ========================================================================
    // Global Metrics
    // ========================================================================

    /// Returns `true` if there are NO active or pending trades currently in the
    /// system. This checks the Hot Path only (O(M) where M is number of
    /// markets).
    #[must_use]
    pub fn all_closed(&self) -> bool {
        // If the map is empty, or all vectors within it are empty
        self.live.iter().all(|(_, list)| list.is_empty())
    }

    #[must_use]
    pub const fn pnl(&self) -> f64 {
        self.cumulative_pnl
    }

    /// Returns the markets that currently have allocated memory for live
    /// trades.
    pub fn markets(&self) -> impl Iterator<Item = &MarketId> {
        self.live.keys()
    }

    // ========================================================================
    // Hot Path Iteration (O(N_live))
    // ========================================================================

    /// Iterates over **live** trades only.
    /// Use this for observing the agent's current exposure.
    pub fn iter_live(&self) -> impl Iterator<Item = &State> {
        self.live.iter().flat_map(|(_, list)| list.iter())
    }

    /// Iterates Active/Pending trades tupled with their `MarketId`.
    pub fn iter_live_with_market(&self) -> impl Iterator<Item = (MarketId, &State)> {
        self.live
            .iter()
            .flat_map(|(m_id, list)| list.iter().map(move |s| (*m_id, s)))
    }

    // ========================================================================
    // Cold Path / Full History Iteration
    // ========================================================================

    /// Iterates over **Closed and Canceled** trades only.
    /// Use this for generating episode reports or history analysis.
    pub fn iter_archive(&self) -> impl Iterator<Item = &State> {
        self.archive.iter().flat_map(|(_, list)| list.iter())
    }

    /// Iterates **ALL** trades (Hot + Cold) in the system.
    /// Useful for global auditing or reconstructing the full timeline.
    pub fn iter_all(&self) -> impl Iterator<Item = &State> {
        self.iter_live().chain(self.iter_archive())
    }

    // ========================================================================
    // O(1) Lookups & Agent Queries
    // ========================================================================

    /// Returns the active vector for a specific market if it exists, else empty
    /// slice.
    #[must_use]
    pub fn get_live_trades(&self, market: &MarketId) -> &[State] {
        self.live
            .get(market)
            .map_or_default(std::vec::Vec::as_slice)
    }

    /// Retrieves a reference to a LIVE trade.
    /// Returns None if the trade is closed/canceled or doesn't exist.
    #[must_use]
    pub fn get_by_id(&self, uid: &TradeId) -> Option<&State> {
        let (m_id, idx) = self.live_index.get(uid)?;
        self.live.get(m_id)?.get(*idx)
    }

    /// Iterates over every pending and active trade that belongs to the given
    /// agent.
    ///
    /// Use this when a single check is not enough, for example when a strategy
    /// places a pair of entry orders and has to cancel the one that did not
    /// fill.
    pub fn live_trades_for_agent<'s>(
        &'s self,
        id: &AgentIdentifier,
    ) -> impl Iterator<Item = (MarketId, &'s State)> {
        self.iter_live_with_market()
            .filter(move |(_, s)| s.agent_id() == id)
    }

    /// Returns `true` when the agent holds at least one open position
    /// **in any market**.
    ///
    /// For a single market, use [`Self::any_active_trade_for_agent_in_market`].
    ///
    /// An order that is still waiting to fill does not count. Use
    /// [`Self::any_pending_trade_for_agent`] for that case.
    #[must_use]
    pub fn any_active_trade_for_agent(&self, id: &AgentIdentifier) -> bool {
        self.live_trades_for_agent(id).any(|(_, s)| s.is_active())
    }

    /// Returns `true` when the agent holds at least one open position in the
    /// given market.
    ///
    /// Unlike [`Self::any_active_trade_for_agent`], which looks at **all
    /// markets**, this only considers `market`. An order that is still waiting
    /// to fill does not count. Use
    /// [`Self::any_pending_trade_for_agent_in_market`] for that case.
    #[must_use]
    pub fn any_active_trade_for_agent_in_market(
        &self,
        id: &AgentIdentifier,
        market: &MarketId,
    ) -> bool {
        self.get_live_trades(market)
            .iter()
            .any(|s| s.agent_id() == id && s.is_active())
    }

    /// Finds the first open position of the agent **across all markets**,
    /// together with its market.
    ///
    /// For agents that trade several markets, use
    /// [`Self::find_active_trade_for_agent_in_market`] instead, otherwise a
    /// position in one market can be mistaken for a position in another.
    #[must_use]
    pub fn find_active_trade_for_agent(&self, id: &AgentIdentifier) -> Option<(MarketId, &State)> {
        self.live_trades_for_agent(id).find(|(_, s)| s.is_active())
    }

    /// Finds an open position of the agent in the given market.
    ///
    /// Unlike [`Self::find_active_trade_for_agent`], which searches **all
    /// markets**, this only looks at `market`. Use it for agents that trade
    /// several markets and manage their positions per market, so that a
    /// position in one market is never mistaken for a position in another.
    ///
    /// An order that is still waiting to fill does not count. Use
    /// [`Self::find_pending_trade_for_agent_in_market`] for that case.
    ///
    /// If the agent holds several open positions in this market, which one is
    /// returned is unspecified.
    #[must_use]
    pub fn find_active_trade_for_agent_in_market(
        &self,
        id: &AgentIdentifier,
        market: &MarketId,
    ) -> Option<&State> {
        self.get_live_trades(market)
            .iter()
            .find(|s| s.agent_id() == id && s.is_active())
    }

    /// Returns `true` when the agent has at least one order that is still
    /// waiting to fill **in any market**.
    ///
    /// For a single market, use
    /// [`Self::any_pending_trade_for_agent_in_market`].
    ///
    /// A pending order has not entered the market yet, so
    /// [`Self::any_active_trade_for_agent`] ignores it.
    #[must_use]
    pub fn any_pending_trade_for_agent(&self, id: &AgentIdentifier) -> bool {
        self.live_trades_for_agent(id).any(|(_, s)| s.is_pending())
    }

    /// Returns `true` when the agent has at least one order in the given market
    /// that is still waiting to fill.
    ///
    /// Unlike [`Self::any_pending_trade_for_agent`], which looks at **all
    /// markets**, this only considers `market`. A pending order has not
    /// entered the market yet, so
    /// [`Self::any_active_trade_for_agent_in_market`] ignores it.
    #[must_use]
    pub fn any_pending_trade_for_agent_in_market(
        &self,
        id: &AgentIdentifier,
        market: &MarketId,
    ) -> bool {
        self.get_live_trades(market)
            .iter()
            .any(|s| s.agent_id() == id && s.is_pending())
    }

    /// Finds the first order of the agent that is still waiting to fill
    /// **across all markets**, together with its market.
    ///
    /// For agents that trade several markets, use
    /// [`Self::find_pending_trade_for_agent_in_market`] instead.
    #[must_use]
    pub fn find_pending_trade_for_agent(&self, id: &AgentIdentifier) -> Option<(MarketId, &State)> {
        self.live_trades_for_agent(id).find(|(_, s)| s.is_pending())
    }

    /// Finds an order of the agent in the given market that is still waiting to
    /// fill.
    ///
    /// Unlike [`Self::find_pending_trade_for_agent`], which searches **all
    /// markets**, this only looks at `market`. Use it for agents that trade
    /// several markets and manage their orders per market.
    ///
    /// A pending order has not entered the market yet, so
    /// [`Self::find_active_trade_for_agent_in_market`] ignores it.
    ///
    /// If the agent has several pending orders in this market, which one is
    /// returned is unspecified.
    #[must_use]
    pub fn find_pending_trade_for_agent_in_market(
        &self,
        id: &AgentIdentifier,
        market: &MarketId,
    ) -> Option<&State> {
        self.get_live_trades(market)
            .iter()
            .find(|s| s.agent_id() == id && s.is_pending())
    }
}

impl States {
    /// Iterates over ALL markets and applies updates to all active trades.
    pub(super) fn update_all_live_trades<F>(
        &mut self,
        ctx: &UpdateCtx,
        mut on_update: F,
    ) -> ChapatyResult<()>
    where
        F: FnMut(MarketId, ChapatyResult<Option<TerminationReason>>) -> ChapatyResult<()>,
    {
        if self.live_index.is_empty() {
            return Ok(());
        }
        let markets = self
            .markets()
            .copied()
            .collect::<SmallVec<[MarketId; ACTIONS_INLINE_MARKETS]>>();
        for market_id in markets {
            self.update_live_trades_scan(market_id, ctx, |result| on_update(market_id, result))?;
        }
        Ok(())
    }

    /// Factory: Creates a new State repository with pre-allocated memory.
    ///
    /// # Performance
    /// Allocating memory upfront ensures that `handle_open` and `handle_close`
    /// never trigger a `malloc` or `memcpy` during the hot loop of the episode.
    pub(super) fn with_capacity(markets: &[MarketId], trade_hint_per_market: usize) -> Self {
        // 1. Pre-allocate Hot Storage (Active/Pending)
        let live = markets
            .iter()
            .map(|id| (*id, Vec::with_capacity(trade_hint_per_market)))
            .collect::<SortedVecMap<MarketId, Vec<State>, ACTIONS_INLINE_MARKETS>>();

        // 2. Pre-allocate Cold Storage (Closed/Canceled)
        // We assume roughly same volume, or you could tune this separately.
        let archive = markets
            .iter()
            .map(|id| (*id, Vec::with_capacity(trade_hint_per_market)))
            .collect::<SortedVecMap<MarketId, Vec<State>, ACTIONS_INLINE_MARKETS>>();

        // 3. Estimate Index Load
        let total_capacity_hint = live.len() * trade_hint_per_market;

        Self {
            live,
            archive,
            live_index: HashMap::with_capacity(total_capacity_hint),
            step_reward: 0.0,
            cumulative_pnl: 0.0,
        }
    }

    /// Clones the state repository while explicitly preserving the allocated
    /// capacity of the internal vectors.
    ///
    /// Standard `#[derive(Clone)]` on an empty `Vec` will yield a new `Vec`
    /// with 0 capacity. By using this method, we guarantee that the new
    /// episode inherits the exact memory footprint reserved in the original
    /// prototype.
    pub(super) fn clone_with_capacity(&self) -> Self {
        let live = self
            .live
            .iter()
            .map(|(id, vec)| (*id, Vec::with_capacity(vec.capacity())))
            .collect::<SortedVecMap<MarketId, Vec<State>, ACTIONS_INLINE_MARKETS>>();

        let archive = self
            .archive
            .iter()
            .map(|(id, vec)| (*id, Vec::with_capacity(vec.capacity())))
            .collect::<SortedVecMap<MarketId, Vec<State>, ACTIONS_INLINE_MARKETS>>();

        let live_index = HashMap::with_capacity(self.live_index.capacity());

        Self {
            live,
            archive,
            live_index,
            step_reward: self.step_reward,
            cumulative_pnl: self.cumulative_pnl,
        }
    }

    pub(super) fn clear(&mut self) {
        self.live_index.clear();
        self.step_reward = 0.0;
        self.live.iter_mut().for_each(|(_, s)| s.clear());
        self.archive.iter_mut().for_each(|(_, s)| s.clear());
    }

    /// Consumes and resets the accumulated step reward.
    /// Clamps overflows safely to `i64::MAX` or `i64::MIN` and logs warnings.
    #[tracing::instrument(skip(self))]
    #[expect(
        clippy::cast_precision_loss,
        clippy::cast_possible_truncation,
        reason = "reward is rounded and explicitly checked for NaN and saturated against i64::MIN/MAX before the cast, so no meaningful range or precision is lost"
    )]
    pub(super) fn pop_reward(&mut self) -> Reward {
        let r = self.step_reward;
        self.step_reward = 0.0;

        let rounded = r.round();

        if rounded.is_nan() {
            tracing::error!("Accumulated step reward is NaN! Defaulting to 0.");
            Reward(0)
        } else if rounded >= (i64::MAX as f64) {
            tracing::warn!("Reward overflow detected (value: {r}). Saturating to i64::MAX.");
            Reward(i64::MAX)
        } else if rounded <= (i64::MIN as f64) {
            tracing::warn!("Reward underflow detected (value: {r}). Saturating to i64::MIN.");
            Reward(i64::MIN)
        } else {
            Reward(rounded as i64)
        }
    }

    pub(super) fn open(
        &mut self,
        market_id: MarketId,
        cmd: OpenCmd,
        market: &MarketView,
    ) -> ChapatyResult<()> {
        if self.live_index.contains_key(&cmd.trade_id) {
            return Err(AgentError::InvalidInput(format!(
                "Trade ID {:?} already exists",
                cmd.trade_id
            ))
            .into());
        }

        let ts = market.current_timestamp();
        let symbol = market_id.symbol;

        let state = if let Some(limit_price) = cmd.entry_price {
            // Case A: Limit Order -> Pending
            State::Pending(Trade::<Pending>::new(cmd, limit_price, ts, symbol)?)
        } else {
            // Case B: Market Order -> Active
            let raw_price = market.try_resolved_close_price(symbol)?.0;
            State::Active(Trade::<Active>::new(cmd, Price(raw_price), ts, symbol)?)
        };

        // New trades always go to Hot Path
        self.insert_new_live(market_id, state);
        Ok(())
    }

    pub(super) fn modify(&mut self, cmd: &ModifyCmd) -> ChapatyResult<()> {
        let (m_id, loc) = self.get_index(cmd.trade_id)?;

        self.modify_state_at(m_id, loc, |state| match state {
            State::Active(t) => {
                let modifed_trade = t.modify(cmd, m_id.symbol)?;
                Ok(Transition {
                    new_state: State::Active(modifed_trade),
                    output: (),
                })
            }
            State::Pending(t) => {
                let modifed_trade = t.modify(cmd, m_id.symbol)?;
                Ok(Transition {
                    new_state: State::Pending(modifed_trade),
                    output: (),
                })
            }
            // Modifying a Closed/Canceled trade is generally invalid
            other => Err(AgentError::InvalidInput(format!("Cannot modify state {other:?}")).into()),
        })
    }

    pub(super) fn market_close(
        &mut self,
        cmd: &MarketCloseCmd,
        market: &MarketView,
    ) -> ChapatyResult<()> {
        let (m_id, loc) = self.get_index(cmd.trade_id)?;
        let ts = market.current_timestamp();
        let symbol = m_id.symbol;
        let exit_price = market.try_resolved_close_price(symbol)?;

        let (reward, trade_to_archive) = self.modify_state_at(m_id, loc, |state| {
            let t: Trade<Active> = state.try_into()?;
            let (outcome, reward) = t.market_close(cmd, Price(exit_price.0), ts, symbol)?;

            match outcome {
                // Case A: Full Close
                // The state changes to Closed.
                // The Guard::commit() will automatically move it from Active ->
                // Archive.
                CloseOutcome::FullyClosed(closed) => Ok(Transition {
                    new_state: State::Closed(closed),
                    output: (reward, None),
                }),

                // Case B: Partial Close
                // 1. The remaining portion stays Active (Active -> Active).
                //    Guard::commit() will update it in-place in the Active
                //    vector.
                // 2. The 'Closed' portion is returned as 'output'. We must
                //    manually archive this split child.
                CloseOutcome::PartiallyClosed { closed, remaining } => Ok(Transition {
                    new_state: State::Active(remaining),
                    output: (reward, Some(State::Closed(closed))),
                }),
            }
        })?;

        // Handle the split child from Partial Close
        if let Some(archived) = trade_to_archive {
            self.archive_state(m_id, archived);
        }

        self.record_pnl_change(reward);

        Ok(())
    }

    pub(super) fn cancel(&mut self, cmd: &CancelCmd, market: &MarketView) -> ChapatyResult<()> {
        let (m_id, loc) = self.get_index(cmd.trade_id)?;
        let ts = market.current_timestamp();

        self.modify_state_at(m_id, loc, |state| {
            let t: Trade<Pending> = state.try_into()?;
            let canceled = t.cancel(cmd, ts)?;

            // State changes to Canceled.
            // Guard::commit() will automatically move it from Active ->
            // Archive.
            Ok(Transition {
                new_state: State::Canceled(canceled),
                output: (),
            })
        })
    }

    /// Returns an iterator over ALL states (Live + Archived) coupled with their
    /// `MarketId`. Useful for reporting, logging, or serialization of the
    /// entire state.
    pub(super) fn flattened(&self) -> impl Iterator<Item = (&MarketId, &State)> {
        let active_iter = self
            .live
            .iter()
            .flat_map(|(m_id, list)| list.iter().map(move |s| (m_id, s)));

        let archive_iter = self
            .archive
            .iter()
            .flat_map(|(m_id, list)| list.iter().map(move |s| (m_id, s)));

        active_iter.chain(archive_iter)
    }
}

impl States {
    /// Internal helper to register a `PnL` change.
    /// This updates BOTH the transient signal and the persistent score.
    fn record_pnl_change(&mut self, delta: f64) {
        self.step_reward += delta;
        self.cumulative_pnl += delta;
    }

    // ============================================================================
    // Lifecycle Management (RAII Transaction Kernel)
    // ============================================================================

    /// Iterates over all active trades in a market, applying updates safely.
    /// The caller provides a callback `f` to process the result of each update.
    ///
    /// This handles the "Swap-Remove" shift automatically:
    /// - If `f` returns a closed state, we stay at `idx` (because a new trade
    ///   swapped in).
    /// - If `f` returns an active state, we advance `idx`.
    fn update_live_trades_scan<F>(
        &mut self,
        m_id: MarketId,
        ctx: &UpdateCtx,
        mut on_update: F,
    ) -> ChapatyResult<()>
    where
        F: FnMut(ChapatyResult<Option<TerminationReason>>) -> ChapatyResult<()>,
    {
        let mut idx = 0;

        // We re-evaluate len() every loop because it shrinks when trades close.
        while idx < self.live.get(&m_id).map_or(0, std::vec::Vec::len) {
            // 1. Perform the transactional update
            let update_result = self.update_single_at_idx(m_id, idx, ctx);

            // 2. Capture the outcome (Did it close?)
            let is_closed = match &update_result {
                Ok(Some(_)) => true,        // Closed/Canceled
                Ok(None) | Err(_) => false, // Still Active or error (state didn't change)
            };

            // 3. Notify the caller (Ledger) so it can log/react
            // We pass the result *before* we decide index logic, so Ledger
            // knows what happened.
            on_update(update_result)?;

            // 4. Control Flow (The "Core" Safety Logic)
            if is_closed {
                // Trade Closed.
                // A new trade (from the end) is now at 'idx'.
                // Do NOT increment idx. Process this slot again.
            } else {
                // Trade stayed Active (or error occurred).
                // Move to next slot.
                idx += 1;
            }
        }
        Ok(())
    }

    /// Internal helper for the scan loop.
    /// Performs a single state transition on a live trade at the given index.
    fn update_single_at_idx(
        &mut self,
        m_id: MarketId,
        idx: usize,
        ctx: &UpdateCtx,
    ) -> ChapatyResult<Option<TerminationReason>> {
        let (reward, exit) = self.modify_state_at(m_id, idx, |state| {
            // 1. Delegate Logic
            let (new_state, r) = match state {
                State::Active(t) => t.update(m_id, ctx)?,
                State::Pending(t) => t.update(m_id, ctx)?,
                other => {
                    // This branch implies data corruption (Cold trade in Hot
                    // vec)
                    warn!(
                        ?m_id,
                        state = ?other,
                        "Internal error: Non-updatable state found in Active Vector. Ignoring."
                    );
                    return Ok(Transition {
                        new_state: other,
                        output: (0.0, None),
                    });
                }
            };

            // 2. Extract Event
            // We use the helper methods on State to keep this clean
            let reason = if new_state.is_closed() || new_state.is_canceled() {
                new_state.exit_reason()
            } else {
                None
            };

            // 3. Return transition
            Ok(Transition {
                new_state,
                output: (r, reason),
            })
        })?;

        self.record_pnl_change(reward);
        Ok(exit)
    }

    /// The Core Transaction Kernel.
    /// Executes a transaction on a specific trade location (Hot or Cold).
    ///
    /// # Safety
    /// This uses `StateGuard` to clone the state first. The vector is NOT
    /// modified until the closure returns successfully and `guard.commit()`
    /// is called.
    fn modify_state_at<F, R>(&mut self, m_id: MarketId, idx: usize, f: F) -> ChapatyResult<R>
    where
        // Closure returns a clear 'Transition' struct
        F: FnOnce(State) -> ChapatyResult<Transition<R>>,
    {
        // 1. Create Guard (Clones state, leaves vector untouched)
        let guard = StateGuard::new(self, m_id, idx)?;

        // 2. Work on the Clone
        let working_copy = guard.get().clone();

        // 3. Logic & Commit
        match f(working_copy) {
            Ok(t) => {
                guard.commit(t.new_state); // Commit the state
                Ok(t.output) // Return the output
            }
            Err(e) => Err(e), // Guard drops, rolling back automatically
        }
    }

    // ============================================================================
    // Index Management
    // ============================================================================

    fn get_index(&self, uid: TradeId) -> ChapatyResult<(MarketId, usize)> {
        self.live_index
            .get(&uid)
            .copied()
            .ok_or_else(|| ChapatyError::Data(DataError::KeyNotFound(format!("Trade {uid:?}"))))
    }

    fn insert_new_live(&mut self, market_id: MarketId, state: State) {
        let uid = state.trade_id();
        let vec = self.live.entry(market_id).or_default();
        vec.push(state);

        self.live_index.insert(uid, (market_id, vec.len() - 1));
    }

    fn archive_state(&mut self, market_id: MarketId, state: State) {
        self.archive.entry(market_id).or_default().push(state);
    }
}

// ================================================================================================
// StateGuard: The Traffic Controller
// ================================================================================================

/// RAII Guard that manages state transitions between Hot (Active) and Cold
/// (Archive) storage.
///
/// # Mechanism
/// 1. `new()`: Clones the state from source vector. Does NOT remove it yet
///    (Snapshot).
/// 2. `commit()`: Determines if state stays Hot or moves to Cold.
///    - If Hot->Hot: Overwrites the slot in-place (O(1)).
///    - If Hot->Cold: Swap-removes from Hot, pushes to Cold (O(1)).
/// 3. `drop()`: If not committed, does nothing. The original state remains in
///    the vector (Rollback).
#[must_use = "StateGuard must be committed to persist changes"]
#[derive(Debug)]
struct StateGuard<'a> {
    market_id: MarketId,
    idx: usize,
    working_state: Option<State>,

    live_vec: &'a mut Vec<State>,
    archive_vec: &'a mut Vec<State>,
    live_index: &'a mut HashMap<TradeId, (MarketId, usize)>,
}

impl<'a> StateGuard<'a> {
    fn new(states: &'a mut States, market_id: MarketId, idx: usize) -> ChapatyResult<Self> {
        let live_vec = states.live.entry(market_id).or_default();
        let archive_vec = states.archive.entry(market_id).or_default();

        let working_copy = live_vec.get(idx).cloned().ok_or_else(|| {
            SystemError::IndexOutOfBounds(format!("Idx {} len {}", idx, live_vec.len()))
        })?;

        Ok(Self {
            market_id,
            idx,
            working_state: Some(working_copy),
            live_vec,
            archive_vec,
            live_index: &mut states.live_index,
        })
    }

    const fn get(&self) -> &State {
        #[expect(
            clippy::expect_used,
            reason = "StateGuard enforces an structural invariant where `working_state` must be valid."
        )]
        self.working_state
            .as_ref()
            .expect("StateGuard invariant violated: state missing")
    }

    fn commit(mut self, new_state: State) {
        let uid = new_state.trade_id();

        if new_state.is_active() || new_state.is_pending() {
            // Case A: Stay Live (Update)
            self.live_vec[self.idx] = new_state;
            // Index stays valid (uid->idx mapping didn't change)
        } else {
            // Case B: Close (Live -> Archive)

            // 1. Swap Remove from Live
            self.live_vec.swap_remove(self.idx);

            // 2. Repair Index for the swapped element
            if self.idx < self.live_vec.len() {
                let swapped_uid = self.live_vec[self.idx].trade_id();
                self.live_index
                    .insert(swapped_uid, (self.market_id, self.idx));
            }

            // 3. Remove THIS trade from Index (It's dead)
            self.live_index.remove(&uid);

            // 4. Log to Archive
            self.archive_vec.push(new_state);
        }
        self.working_state = None;
    }
}

impl Drop for StateGuard<'_> {
    fn drop(&mut self) {
        // If we drop without commit, we do NOTHING.
        // The original state is still sitting safely in the vector.
        // This effectively "Rolls Back" to the state before the transaction.
    }
}

// ================================================================================================
// Helper Functions
// ================================================================================================

fn sanitize_price(symbol: Symbol, original: f64, field_name: &str) -> f64 {
    let sanitized = symbol.normalize_price(original);

    if (original - sanitized).abs() > f64::EPSILON * 100.0 {
        tracing::debug!(
            field = field_name,
            original = original,
            sanitized = sanitized,
            "Input price snapped to grid"
        );
    }
    sanitized
}

// ================================================================================================
// Helper Sructs
// ================================================================================================

/// Represents a successful state transition.
/// - `state`: The new state to commit to storage.
/// - `output`: The value to return to the caller (e.g., Reward, Events).
struct Transition<T> {
    new_state: State,
    output: T,
}

#[cfg(test)]
mod tests {
    use std::{
        panic::{self, AssertUnwindSafe},
        sync::Arc,
    };

    use chrono::Duration;

    use super::*;
    use crate::{
        data::{
            domain::{DataBroker, Exchange, Period, SpotPair},
            episode::Episode,
            event::{Ohlcv, OhlcvId},
        },
        gym::trading::{ExecutionBias, config::EnvConfig},
        sim::{
            cursor_group::CursorGroup,
            data::{SimulationData, SimulationDataBuilder, Streams},
        },
    };

    // ========================================================================
    // 0. The "Invariant Checker"
    // ========================================================================

    fn check_invariants(states: &States) {
        let mut counted_states = 0;

        // 1. Forward Check: Index -> Data (Live only)
        for (uid, (m_id, idx)) in &states.live_index {
            let list = states
                .live
                .get(m_id)
                .expect("Index points to missing Market ID");
            let state = list.get(*idx).expect("Index points to OOB vector slot");

            assert_eq!(
                state.trade_id(),
                *uid,
                "Index mismatch! Map says uid {uid:?} is at idx {idx} but found {:?}",
                state.trade_id()
            );
            counted_states += 1;
        }

        // 2. Backward Check: Live count must match index count
        // (Archive is not indexed)
        let total_live = states.live.values().map(std::vec::Vec::len).sum::<usize>();

        assert_eq!(
            counted_states, total_live,
            "Orphaned states detected in live vectors"
        );
    }

    // ========================================================================
    // Test Setup & Helpers
    // ========================================================================

    fn ts(s: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
    }

    fn t0() -> DateTime<Utc> {
        ts("2026-01-26T11:30:00Z")
    }

    fn mock_market() -> MarketId {
        MarketId {
            exchange: Exchange::Binance,
            symbol: Symbol::Spot(SpotPair::BtcUsdt),
            broker: DataBroker::Binance,
        }
    }

    fn mock_pending_trade(uid: i64) -> State {
        mock_pending_trade_for(&AgentIdentifier::Random, uid)
    }

    fn mock_pending_trade_for(agent: &AgentIdentifier, uid: i64) -> State {
        State::Pending(Trade {
            uid: TradeId(uid),
            agent_id: agent.clone(),
            kind: TradeKind::Long,
            quantity: Quantity(1.0),
            stop_loss: None,
            take_profit: None,
            state: Pending {
                created_at: t0(),
                limit_price: Price(100.0),
            },
        })
    }

    fn mock_canceled_trade(uid: i64) -> State {
        State::Canceled(Trade {
            uid: TradeId(uid),
            agent_id: AgentIdentifier::Random,
            kind: TradeKind::Long,
            quantity: Quantity(1.0),
            stop_loss: None,
            take_profit: None,
            state: Canceled {
                created_at: t0(),
                cancel_ts: t0() + Duration::minutes(10),
                limit_price: Price(100.0),
            },
        })
    }

    /// Creates an Active trade.
    /// Backdates timestamp to ensure the update logic processes the new candle.
    fn mock_active_trade(uid: i64, qty: f64) -> State {
        mock_active_trade_for(&AgentIdentifier::Random, uid, qty)
    }

    fn mock_active_trade_for(agent: &AgentIdentifier, uid: i64, qty: f64) -> State {
        // Backdate by 1 minute so the update logic perceives a time delta
        let ts = t0() - Duration::minutes(1);

        State::Active(Trade {
            uid: TradeId(uid),
            agent_id: agent.clone(),
            kind: TradeKind::Long,
            quantity: Quantity(qty),
            stop_loss: None,
            take_profit: None,
            state: Active {
                entry_ts: ts,
                entry_price: Price(100.0),
                current_ts: ts,
                current_price: Price(100.0),
                unrealized_pnl: 0.0,
            },
        })
    }

    /// Helper to create a trade with a specific Stop Loss.
    fn mock_active_trade_with_sl(uid: i64, sl: f64) -> State {
        let mut s = mock_active_trade(uid, 1.0);
        if let State::Active(ref mut t) = s {
            t.stop_loss = Some(Price(sl));
        }
        s
    }

    fn setup_ledger(ids: Vec<i64>) -> (States, MarketId) {
        let m_id = mock_market();
        let mut states = States::with_capacity(&[m_id], 10);
        for id in ids {
            states.insert_new_live(m_id, mock_pending_trade(id));
        }
        check_invariants(&states);
        (states, m_id)
    }

    /// A lightweight wrapper around the heavy `SimulationData`.
    struct MarketFixture {
        sim_data: SimulationData,
        cursor: CursorGroup,
    }

    impl MarketFixture {
        fn new(
            target: MarketId,
            timestamp: DateTime<Utc>,
            low: f64,
            high: f64,
            close: f64,
        ) -> Self {
            let id = OhlcvId {
                broker: target.broker,
                exchange: target.exchange,
                symbol: target.symbol,
                period: Period::Minute(1),
            };

            // 0. Create first data point, so we can step once and have a valid
            //    previous timestamp
            let t0 = Ohlcv {
                open_timestamp: timestamp - chrono::Duration::minutes(1),
                close_timestamp: timestamp,
                open: Price(f64::midpoint(low, high)),
                high: Price(high),
                low: Price(low),
                close: Price(close),
                volume: Quantity(1000.0),
                quote_asset_volume: None,
                number_of_trades: None,
                taker_buy_base_asset_volume: None,
                taker_buy_quote_asset_volume: None,
            };

            let candle = Ohlcv {
                open_timestamp: timestamp,
                close_timestamp: timestamp + chrono::Duration::minutes(1),
                open: Price(f64::midpoint(low, high)),
                high: Price(high),
                low: Price(low),
                close: Price(close),
                volume: Quantity(1000.0),
                quote_asset_volume: None,
                number_of_trades: None,
                taker_buy_base_asset_volume: None,
                taker_buy_quote_asset_volume: None,
            };

            let mut map = SortedVecMap::new();
            map.insert(id, vec![t0, candle].into_boxed_slice());

            let streams = Streams::default().with_ohlcv(map);
            let sim_data = SimulationDataBuilder::new(streams)
                .build(&EnvConfig::default())
                .expect("Failed to build sim data");

            let mut cursor = CursorGroup::new(&sim_data);
            cursor.step(&sim_data, Episode::default());

            Self { sim_data, cursor }
        }

        fn view(&self) -> MarketView<'_> {
            MarketView::new(&self.sim_data, &self.cursor)
        }
    }

    // ========================================================================
    // Part 1: State Guard Transactions
    // ========================================================================

    #[test]
    fn test_guard_acquisition_clones_state_without_modifying_vector() {
        let (mut states, m_id) = setup_ledger(vec![10, 20, 30]);

        // PRE-CHECK: Establish baseline truth
        // We know from setup that Qty is 1.0, but let's be explicit.
        let original_ptr = states.live.get(&m_id).unwrap().as_ptr();
        let original_val = states.get_by_id(&TradeId(20)).unwrap().clone();
        assert_f64_eq!(original_val.quantity().0, 1.0);
        check_invariants(&states);

        // Action: Checkout Trade(20) at index 1.
        {
            let guard = StateGuard::new(&mut states, m_id, 1).expect("Guard failed");

            // CHECK 1: Guard holds a perfect CLONE
            assert_eq!(guard.get().trade_id().0, 20);
            assert_f64_eq!(guard.get().quantity().0, 1.0);

            // CHECK 2: Vector is UNTOUCHED
            // The original state "20" is still sitting in the vector.
            assert_eq!(guard.live_vec.len(), 3);
            assert_eq!(guard.live_vec[1].trade_id().0, 20);
            assert_f64_eq!(guard.live_vec[1].quantity().0, 1.0); // Data integrity check

            // CHECK 3: Memory Stability (Optional but powerful)
            // Prove that the vector didn't reallocate or shift
            assert_eq!(
                guard.live_vec.as_ptr(),
                original_ptr,
                "Vector memory should be stable"
            );
        } // Drop happens here (Rollback)

        // Post-condition: Everything intact
        check_invariants(&states);

        // Final sanity check: The data is still there after drop
        let final_state = states.get_by_id(&TradeId(20)).unwrap();
        assert_f64_eq!(final_state.quantity().0, 1.0);
        check_invariants(&states);
    }

    #[test]
    fn test_guard_commit_live_updates_in_place() {
        let (mut states, m_id) = setup_ledger(vec![10, 20, 30]);

        // PRE-CHECK: Verify initial quantity is 1.0
        let original = states.get_by_id(&TradeId(20)).unwrap();
        assert_f64_eq!(original.quantity().0, 1.0, "Pre-condition failed");
        check_invariants(&states);

        // Checkout Trade(20) at index 1
        let guard = StateGuard::new(&mut states, m_id, 1).unwrap();

        // Update: Stay Pending (Active -> Active)
        let mut modified = mock_pending_trade(20);
        if let State::Pending(ref mut t) = modified {
            t.quantity = Quantity(999.0); // CHANGE DATA
        }

        guard.commit(modified);

        // CHECK 1: Vector size unchanged
        let vec = states.live.get(&m_id).unwrap();
        assert_eq!(vec.len(), 3);

        // CHECK 2: Order preserved (Stable Update)
        assert_eq!(vec[0].trade_id().0, 10);
        assert_eq!(vec[1].trade_id().0, 20);
        assert_eq!(vec[2].trade_id().0, 30);

        // CHECK 3: Data was actually mutated
        assert_f64_eq!(vec[1].quantity().0, 999.0, "Update was lost!");

        // CHECK 4: Index Map unchanged
        assert_eq!(states.get_index(TradeId(20)).unwrap().1, 1);

        check_invariants(&states);
    }

    #[test]
    fn test_guard_commit_closed_moves_to_archive() {
        let (mut states, m_id) = setup_ledger(vec![10, 20, 30]);

        // PRE-CHECK: Archive must be empty initially
        // This proves that the trade we find later definitely came from OUR
        // action.
        assert!(
            states.archive.get(&m_id).unwrap_or(&vec![]).is_empty(),
            "Archive should start empty"
        );
        check_invariants(&states);

        // Checkout Trade(20) at index 1
        let guard = StateGuard::new(&mut states, m_id, 1).unwrap();

        // Action: Commit a Canceled state (Active -> Archive)
        let canceled_state = mock_canceled_trade(20);

        guard.commit(canceled_state);

        // CHECK 1: Active Vector shrank
        // Trade 20 removed. Trade 30 (end) moved to index 1.
        let active_vec = states.live.get(&m_id).unwrap();
        assert_eq!(active_vec.len(), 2);
        assert_eq!(active_vec[0].trade_id().0, 10);
        assert_eq!(active_vec[1].trade_id().0, 30); // 30 swapped into 1

        // CHECK 2: Archive Vector grew
        let archive_vec = states.archive.get(&m_id).unwrap();
        assert_eq!(archive_vec.len(), 1);
        assert_eq!(archive_vec[0].trade_id().0, 20);

        // CHECK 3: Indices updated
        // Trade 30 swapped to index 1
        assert_eq!(states.get_index(TradeId(30)).unwrap().1, 1);
        // Trade 20 removed from index (archived trades are NOT indexed)
        assert!(states.get_index(TradeId(20)).is_err());

        check_invariants(&states);
    }

    #[test]
    fn test_guard_commit_swap_remove_from_start_verifies_topology() {
        // Setup: [10, 20, 30]
        let (mut states, m_id) = setup_ledger(vec![10, 20, 30]);

        // PRE-CHECK
        assert!(states.archive.get(&m_id).unwrap_or(&vec![]).is_empty());
        let initial_vec = states.live.get(&m_id).unwrap();
        assert_eq!(initial_vec[0].trade_id().0, 10);
        assert_eq!(initial_vec[2].trade_id().0, 30); // The element that will jump
        check_invariants(&states);

        // Action: Checkout Trade(10) at Index 0 (The Head)
        let guard = StateGuard::new(&mut states, m_id, 0).unwrap();

        // Update: Cancel it (Live -> Archive)
        guard.commit(mock_canceled_trade(10));

        // CHECK 1: Topology Verification
        // swap_remove(0) should take the LAST element (30) and put it at 0.
        // The resulting vector should be [30, 20].
        let active_vec = states.live.get(&m_id).unwrap();
        assert_eq!(active_vec.len(), 2);

        // Crucial Assertion: Did 30 jump to the front?
        assert_eq!(
            active_vec[0].trade_id().0,
            30,
            "Last element (30) must move to Index 0"
        );
        assert_eq!(
            active_vec[1].trade_id().0,
            20,
            "Middle element (20) must stay at Index 1"
        );

        // CHECK 2: Index Integrity
        // Trade 30 must now point to Index 0
        assert_eq!(
            states.get_index(TradeId(30)).unwrap().1,
            0,
            "Index for 30 not updated"
        );
        // Trade 20 must still point to Index 1
        assert_eq!(
            states.get_index(TradeId(20)).unwrap().1,
            1,
            "Index for 20 should be stable"
        );
        // Trade 10 must be gone
        assert!(states.get_index(TradeId(10)).is_err());

        // CHECK 3: Archive
        let archive_vec = states.archive.get(&m_id).unwrap();
        assert_eq!(archive_vec[0].trade_id().0, 10);

        check_invariants(&states);
    }

    #[test]
    fn test_panic_safety_leaves_vector_untouched() {
        let (mut states, m_id) = setup_ledger(vec![10, 20]);
        let original_qty = states.get_by_id(&TradeId(20)).unwrap().quantity();

        // PRE-CHECK: Confirm it starts at Index 1
        assert_eq!(
            states.get_index(TradeId(20)).unwrap().1,
            1,
            "Pre-condition: Trade 20 must start at idx 1"
        );
        check_invariants(&states);

        let result = panic::catch_unwind(AssertUnwindSafe(|| {
            let _ignored =
                states.modify_state_at(m_id, 1, |state| -> ChapatyResult<Transition<()>> {
                    assert_eq!(state.trade_id().0, 20);

                    panic!(
                        "\n\n\
                        ┌───────────────────────────────────────────────────────┐\n\
                        │ **[TEST EXPECTED]:** Intentional Panic Triggered.     │\n\
                        │ PURPOSE: Simulating crash to verify Clone Safety.     │\n\
                        │ STATUS: If you see this, the test harness is working. │\n\
                        └───────────────────────────────────────────────────────┘\n\n"
                    );
                });
        }));

        assert!(result.is_err(), "Should have caught the panic");

        check_invariants(&states);

        // Verify Data Integrity
        let state = states.get_by_id(&TradeId(20)).unwrap();
        assert_eq!(state.quantity(), original_qty);

        // CHECK: It is STILL at index 1
        assert_eq!(states.get_index(TradeId(20)).unwrap().1, 1);
        check_invariants(&states);
    }

    #[test]
    fn test_modify_logic_error_aborts_transaction() {
        let (mut states, m_id) = setup_ledger(vec![10, 20]);

        // PRE-CHECK: Establish the Baseline
        // We must prove it starts at 1.0 to prove it was 'restored' to 1.0
        let original = states.live.get(&m_id).unwrap().first().unwrap();
        assert_f64_eq!(
            original.quantity().0,
            1.0,
            "Pre-condition: Quantity must start at 1.0"
        );
        check_invariants(&states);

        // Action: Attempt modification that fails
        let _ignored = states.modify_state_at(m_id, 0, |mut s| -> ChapatyResult<Transition<()>> {
            // Mutate the local CLONE
            if let State::Pending(ref mut t) = s {
                t.quantity = Quantity(99999.0);
            }
            // Return Error (Abort Transaction)
            Err(AgentError::InvalidInput("No way".to_string()).into())
        });

        check_invariants(&states);

        // Verify the vector state was NOT updated (Rollback successful)
        let current = states.live.get(&m_id).unwrap().first().unwrap();

        // It should NOT be the mutated value
        assert!(
            (current.quantity().0 - 99999.0).abs() > f64::EPSILON,
            "Transaction should not have committed"
        );
        // It SHOULD be the original value
        assert_f64_eq!(
            current.quantity().0,
            1.0,
            "State should have rolled back to 1.0"
        );
        check_invariants(&states);
    }

    #[test]
    fn test_guard_commit_last_element_removal_safe() {
        // Setup: [10, 20, 30]
        // We use 3 elements to prove that the prefix [10, 20] remains stable.
        let (mut states, m_id) = setup_ledger(vec![10, 20, 30]);

        // PRE-CHECK 1: Archive empty
        assert!(states.archive.get(&m_id).unwrap_or(&vec![]).is_empty());

        // PRE-CHECK 2: Verify Topology
        let initial_vec = states.live.get(&m_id).unwrap();
        assert_eq!(initial_vec.len(), 3);
        assert_eq!(
            initial_vec[2].trade_id().0,
            30,
            "Trade 30 must be at the end"
        );
        check_invariants(&states);

        // Action: Checkout Trade(30) at index 2 (The LAST element)
        let guard = StateGuard::new(&mut states, m_id, 2).unwrap();

        // Update: Cancel it (Live -> Archive)
        let canceled = mock_canceled_trade(30);
        guard.commit(canceled);

        // CHECK 1: Live vector shrank correctly
        let live_vec = states.live.get(&m_id).unwrap();
        assert_eq!(live_vec.len(), 2);

        // CHECK 2: Stability (The Critical Check)
        // Verify that NEITHER 10 nor 20 moved.
        // This proves the operation acted as a stable 'pop', avoiding the
        // reordering of a typical swap_remove.
        assert_eq!(
            live_vec[0].trade_id().0,
            10,
            "Trade 10 should be stable at 0"
        );
        assert_eq!(
            live_vec[1].trade_id().0,
            20,
            "Trade 20 should be stable at 1"
        );

        // CHECK 3: Archive has the trade
        let archive_vec = states.archive.get(&m_id).unwrap();
        assert_eq!(archive_vec.len(), 1);
        assert_eq!(archive_vec[0].trade_id().0, 30);

        // CHECK 4: Indices
        assert_eq!(states.get_index(TradeId(10)).unwrap().1, 0);
        assert_eq!(states.get_index(TradeId(20)).unwrap().1, 1);
        // Trade 30 removed from index
        assert!(states.get_index(TradeId(30)).is_err());

        check_invariants(&states);
    }

    #[test]
    fn test_guard_new_returns_error_on_oob_index() {
        let (mut states, m_id) = setup_ledger(vec![10]);
        check_invariants(&states);

        // Action: Try to acquire index 99
        let result = StateGuard::new(&mut states, m_id, 99);

        // CHECK: Returns explicit Error, does not Panic
        assert!(result.is_err());
        match result.unwrap_err() {
            ChapatyError::System(SystemError::IndexOutOfBounds(_)) => {} // Expected
            e => panic!("Expected IndexOutOfBounds, got {e:?}"),
        }
        check_invariants(&states);
    }

    // ========================================================================
    // Part 2: Financial Metrics & Invariants
    // ========================================================================

    #[test]
    fn test_pnl_accumulation() {
        let (mut states, _) = setup_ledger(vec![]);

        // PRE-CHECK: Start at absolute zero
        assert_f64_eq!(states.step_reward, 0.0);
        assert_f64_eq!(states.cumulative_pnl, 0.0);
        check_invariants(&states);

        // Record first PnL change
        states.record_pnl_change(100.0);
        assert_f64_eq!(states.step_reward, 100.0);
        assert_f64_eq!(states.cumulative_pnl, 100.0);

        // Record second PnL change - both accumulate
        states.record_pnl_change(50.5);
        assert_f64_eq!(states.step_reward, 150.5);
        assert_f64_eq!(states.cumulative_pnl, 150.5);

        // Record negative PnL (loss)
        states.record_pnl_change(-30.0);
        assert_f64_eq!(states.step_reward, 120.5);
        assert_f64_eq!(states.cumulative_pnl, 120.5);

        check_invariants(&states);
    }

    #[test]
    fn test_pop_reward_resets_step_only_and_handles_rounding() {
        let (mut states, _) = setup_ledger(vec![]);

        // Setup: Accumulate 400.6 (Should round up to 401)
        states.record_pnl_change(400.6);

        // PRE-CHECK: Verify float state before pop
        assert_f64_eq!(states.step_reward, 400.6);
        assert_f64_eq!(states.cumulative_pnl, 400.6);
        check_invariants(&states);

        // Action: Pop the reward
        let reward = states.pop_reward();

        // CHECK 1: Rounding Logic (round() vs floor cast)
        // If implementation is `as i64` (truncate), this is 400.
        // If implementation is `round() as i64`, this is 401.
        assert_eq!(reward.0, 401, "Reward should round to nearest integer");

        // CHECK 2: Step Reset (Transient)
        assert_f64_eq!(states.step_reward, 0.0);

        // CHECK 3: Persistence (Cumulative is UNTOUCHED)
        assert_f64_eq!(states.cumulative_pnl, 400.6);

        // Action 2: Pop empty
        let reward2 = states.pop_reward();
        assert_eq!(reward2.0, 0);

        check_invariants(&states);
    }

    #[test]
    fn test_all_closed_logic_verifies_structural_emptiness() {
        let m_id = mock_market();

        // Case 1: Empty States
        let empty_states = States::with_capacity(&[m_id], 10);
        assert!(empty_states.all_closed());
        // STRUCTURAL CHECK:
        assert!(empty_states.live.get(&m_id).unwrap().is_empty());
        check_invariants(&empty_states);

        // Case 2: One active trade
        let (states_with_active, _) = setup_ledger(vec![10]);
        assert!(!states_with_active.all_closed());
        // STRUCTURAL CHECK:
        assert_eq!(states_with_active.live.get(&m_id).unwrap().len(), 1);
        check_invariants(&states_with_active);

        // Case 3: Only archived trades (The tricky one)
        let mut states = States::with_capacity(&[m_id], 10);
        states.archive_state(m_id, mock_canceled_trade(99));

        // Logic says true...
        assert!(states.all_closed(), "Should report closed");

        // ...But is it REALLY empty in the Hot Path?
        // This ensures archive_state didn't accidentally push to 'live'
        assert!(
            states.live.get(&m_id).unwrap().is_empty(),
            "Live vector must be strictly empty"
        );
        // And confirms Archive has data
        assert_eq!(states.archive.get(&m_id).unwrap().len(), 1);
        check_invariants(&states);
    }

    // ========================================================================
    // Part 3: Command Handlers (Business Logic)
    // ========================================================================

    #[test]
    fn test_handle_open_duplicate_prevention() {
        let m_id = mock_market();

        let mut states = States::with_capacity(&[m_id], 10);
        let fixture = MarketFixture::new(m_id, t0(), 90.0, 110.0, 100.0);
        let market = fixture.view();

        // First open with UID 42 (limit order to avoid price lookup)
        let cmd1 = OpenCmd {
            agent_id: AgentIdentifier::Random,
            trade_id: TradeId(42),
            trade_kind: TradeKind::Long,
            quantity: Quantity(1.0),
            entry_price: Some(Price(100.0)), // Limit order
            stop_loss: None,
            take_profit: None,
        };

        // PRE-CHECK: System is empty
        assert!(states.get_by_id(&TradeId(42)).is_none());
        check_invariants(&states);

        let result1 = states.open(m_id, cmd1, &market);
        assert!(result1.is_ok(), "First open should succeed");

        // PRE-CHECK 2: Confirm first trade is settled
        let trade = states.get_by_id(&TradeId(42)).unwrap();
        assert_f64_eq!(trade.quantity().0, 1.0);
        check_invariants(&states);

        // Second open with SAME UID 42 - should FAIL
        let cmd2 = OpenCmd {
            agent_id: AgentIdentifier::Random,
            trade_id: TradeId(42), // Duplicate!
            trade_kind: TradeKind::Long,
            quantity: Quantity(2.0),
            entry_price: Some(Price(110.0)),
            stop_loss: None,
            take_profit: None,
        };

        let result2 = states.open(m_id, cmd2, &market);
        assert!(result2.is_err(), "Duplicate UID should be rejected");

        // Verify original trade is untouched
        let trade_after = states.get_by_id(&TradeId(42)).unwrap();
        assert_f64_eq!(trade_after.quantity().0, 1.0);
        check_invariants(&states);
    }

    #[test]
    fn test_handle_open_routing_limit_to_pending() {
        let m_id = mock_market();
        let mut states = States::with_capacity(&[m_id], 10);
        let fixture = MarketFixture::new(m_id, t0(), 90.0, 110.0, 100.0);
        let market = fixture.view();

        // PRE-CHECK: Trade must not exist
        assert!(states.get_by_id(&TradeId(1)).is_none());
        check_invariants(&states);

        // Limit Order (has entry_price) -> should go to Pending
        let limit_cmd = OpenCmd {
            agent_id: AgentIdentifier::Random,
            trade_id: TradeId(1),
            trade_kind: TradeKind::Long,
            quantity: Quantity(1.0),
            entry_price: Some(Price(50000.0)), // Limit price
            stop_loss: Some(Price(49000.0)),
            take_profit: Some(Price(51000.0)),
        };

        let result = states.open(m_id, limit_cmd, &market);
        assert!(result.is_ok(), "Limit order open should succeed");

        // Verify it's in Pending state
        let trade = states.get_by_id(&TradeId(1)).unwrap();
        assert!(trade.is_pending(), "Limit order should be Pending");

        // Verify it's in Hot Path (live) - index exists
        let (_, idx) = states.get_index(TradeId(1)).unwrap();
        assert_eq!(idx, 0, "Should be at index 0");
        check_invariants(&states);
    }

    #[test]
    fn test_handle_modify_routing() {
        let (mut states, m_id) = setup_ledger(vec![10, 20]);

        // PRE-CHECK: Verify original entry price
        let original = states.get_by_id(&TradeId(10)).unwrap();
        assert_f64_eq!(original.anticipated_entry_price().0, 100.0); // Based on mock default
        check_invariants(&states);

        // Case 1: Modify existing Pending trade - should succeed
        let modify_cmd = ModifyCmd {
            agent_id: AgentIdentifier::Random,
            trade_id: TradeId(10),
            new_entry_price: Some(Price(105.0)), // Pending can modify entry
            new_stop_loss: None,
            new_take_profit: None,
        };

        let result = states.modify(&modify_cmd);
        assert!(result.is_ok(), "Modifying Pending trade should succeed");

        // Verify the entry price was updated
        let trade = states.get_by_id(&TradeId(10)).unwrap();
        assert_f64_eq!(trade.anticipated_entry_price().0, 105.0);

        // Case 2: Modify non-existent trade - should fail
        let bad_cmd = ModifyCmd {
            agent_id: AgentIdentifier::Random,
            trade_id: TradeId(99999), // Does not exist
            new_entry_price: None,
            new_stop_loss: Some(Price(50.0)),
            new_take_profit: None,
        };

        let result2 = states.modify(&bad_cmd);
        assert!(result2.is_err(), "Modifying non-existent trade should fail");

        // Case 3: Modify archived (Canceled) trade - should fail
        // First, archive a trade
        {
            // PRE-CHECK: Trade 10 is still Live before we archive it manually
            assert!(states.get_by_id(&TradeId(10)).is_some());
            let guard = StateGuard::new(&mut states, m_id, 0).unwrap();
            guard.commit(mock_canceled_trade(10));
            // Check manual archival worked
            assert!(states.get_by_id(&TradeId(10)).is_none());
            check_invariants(&states);
        }

        let archived_cmd = ModifyCmd {
            agent_id: AgentIdentifier::Random,
            trade_id: TradeId(10), // Now archived
            new_entry_price: None,
            new_stop_loss: Some(Price(50.0)),
            new_take_profit: None,
        };

        let result3 = states.modify(&archived_cmd);
        assert!(
            result3.is_err(),
            "Modifying archived (Canceled) trade should fail"
        );
        check_invariants(&states);
    }

    #[test]
    fn test_handle_cancel_moves_to_archive() {
        let (mut states, m_id) = setup_ledger(vec![10, 20, 30]);
        let fixture = MarketFixture::new(m_id, t0(), 90.0, 110.0, 100.0);
        let market = fixture.view();

        // PRE-CHECK 1: Verify initial state - 3 trades in Live
        assert_eq!(states.live.get(&m_id).unwrap().len(), 3);
        assert_eq!(states.archive.get(&m_id).unwrap().len(), 0);

        // PRE-CHECK 2: Verify target existence
        assert!(states.get_by_id(&TradeId(20)).is_some());
        check_invariants(&states);

        // Cancel trade 20
        let cancel_cmd = CancelCmd {
            agent_id: AgentIdentifier::Random,
            trade_id: TradeId(20),
        };

        let result = states.cancel(&cancel_cmd, &market);
        assert!(result.is_ok(), "Cancel should succeed");

        // Verify: Live should have 2, Archive should have 1
        assert_eq!(states.live.get(&m_id).unwrap().len(), 2);
        assert_eq!(states.archive.get(&m_id).unwrap().len(), 1);

        // Verify the canceled trade is in Archive (check directly, not via
        // index)
        let archive_vec = states.archive.get(&m_id).unwrap();
        assert!(
            archive_vec[0].is_canceled(),
            "Trade should be Canceled state"
        );
        assert_eq!(archive_vec[0].trade_id().0, 20);

        // Verify trade is NO LONGER indexed (archived trades are not indexed)
        assert!(states.get_index(TradeId(20)).is_err());

        check_invariants(&states);
    }

    #[test]
    fn test_handle_open_market_order_goes_immediately_to_active() {
        let m_id = mock_market();
        let mut states = States::with_capacity(&[m_id], 10);

        // SETUP: A valid market trading at 100.0
        let fixture = MarketFixture::new(m_id, t0(), 99.0, 101.0, 100.0);
        let market = fixture.view();

        // PRE-CHECK 1: Trade must not exist yet
        assert!(
            states.get_by_id(&TradeId(1)).is_none(),
            "Trade ID must be fresh"
        );

        // PRE-CHECK 2: Market vector should be empty
        assert!(states.live.get(&m_id).unwrap().is_empty());
        check_invariants(&states);

        // Market Order (No entry_price)
        let cmd = OpenCmd {
            agent_id: AgentIdentifier::Random,
            trade_id: TradeId(1),
            trade_kind: TradeKind::Long,
            quantity: Quantity(1.0),
            entry_price: None, // MARKET ORDER
            stop_loss: None,
            take_profit: None,
        };

        // Action
        let result = states.open(m_id, cmd, &market);
        assert!(
            result.is_ok(),
            "Market order should succeed with valid data"
        );

        // VERIFY
        // 1. Trade exists
        let trade = states.get_by_id(&TradeId(1)).unwrap();

        // 2. State is Active (Not Pending)
        assert!(trade.is_active(), "Market order must be Active immediately");

        // 3. Entry Price matches Market Close (100.0)
        let active_trade: Trade<Active> = trade.clone().try_into().unwrap();
        assert_f64_eq!(active_trade.state().entry_price().0, 100.0);

        // 4. Index is correct
        assert_eq!(states.get_index(TradeId(1)).unwrap().1, 0);
        check_invariants(&states);
    }

    #[test]
    fn test_handle_market_close_execution() {
        let m_id = mock_market();
        let mut states = States::with_capacity(&[m_id], 10);

        // SETUP: Market moves to 110.0 (Profit scenario)
        let fixture = MarketFixture::new(m_id, t0(), 109.0, 111.0, 110.0);
        let market = fixture.view();

        // 1. Insert Active Trade entered at 100.0 (Qty 1.0)
        states.insert_new_live(m_id, mock_active_trade(10, 1.0));

        // PRE-CHECK 1: Trade must be in Live
        assert!(states.get_by_id(&TradeId(10)).is_some());
        assert_eq!(states.live.get(&m_id).unwrap().len(), 1);

        // PRE-CHECK 2: Archive must be empty (Crucial!)
        assert!(
            states.archive.get(&m_id).unwrap_or(&vec![]).is_empty(),
            "Archive must start empty to prove the move happened"
        );

        // PRE-CHECK 3: PnL must be zero
        assert_f64_eq!(states.pnl(), 0.0, "PnL must start at zero");
        check_invariants(&states);

        // 2. Command: Close at Market
        let cmd = MarketCloseCmd {
            agent_id: AgentIdentifier::Random,
            trade_id: TradeId(10),
            quantity: None, // Full close
        };

        // Action
        let result = states.market_close(&cmd, &market);
        assert!(result.is_ok());

        // VERIFY
        // 1. Trade moved to Archive
        let archive = states.archive.get(&m_id).unwrap();
        assert_eq!(archive.len(), 1);
        let closed = &archive[0];

        // 2. Live is empty (since it was full close)
        assert!(states.live.get(&m_id).unwrap().is_empty());

        // 3. Exit Price matches Market (110.0)
        let close_trade: Trade<Closed> = closed.clone().try_into().unwrap();
        assert_f64_eq!(close_trade.state().exit_price().0, 110.0);

        // 4. PnL captured correctly (Long: 110 - 100 = 10)
        assert_f64_eq!(states.pnl(), 10.0);
        check_invariants(&states);
    }

    // ========================================================================
    // Part 4: The Critical Edge Case - Partial Close
    // ========================================================================

    #[test]
    fn test_handle_market_close_partial_split() {
        let m_id = mock_market();
        let mut states = States::with_capacity(&[m_id], 10);

        // SETUP: Market moves from 100 -> 110 (+10.0 per unit)
        let fixture = MarketFixture::new(m_id, t0(), 109.0, 111.0, 110.0);
        let market = fixture.view();

        // 1. Insert Active Trade (Qty 2.0, Entry 100.0)
        states.insert_new_live(m_id, mock_active_trade(10, 2.0));

        // PRE-CHECK: Verify baseline
        let initial = states.get_by_id(&TradeId(10)).unwrap();
        assert_f64_eq!(initial.quantity().0, 2.0);
        assert_f64_eq!(states.pnl(), 0.0);
        check_invariants(&states);

        // 2. Command: Close 0.5 Units (Partial)
        let cmd = MarketCloseCmd {
            agent_id: AgentIdentifier::Random,
            trade_id: TradeId(10),
            quantity: Some(Quantity(0.5)), // Explicit Partial Close
        };

        // Action
        let result = states.market_close(&cmd, &market);
        assert!(result.is_ok());

        // VERIFY 1: The Remainder stays in Live (Hot Path)
        // Original Qty 2.0 - Closed 0.5 = 1.5
        let live_trade = states.get_by_id(&TradeId(10)).unwrap();
        assert_f64_eq!(live_trade.quantity().0, 1.5, "Live trade should shrink");
        assert!(live_trade.is_active());

        // VERIFY 2: The Closed Portion goes to Archive (Cold Path)
        let archive = states.archive.get(&m_id).unwrap();
        assert_eq!(archive.len(), 1, "Archive should receive the split portion");
        let closed_portion = &archive[0];

        assert_eq!(closed_portion.trade_id().0, 10, "UIDs match");
        assert_f64_eq!(
            closed_portion.quantity().0,
            0.5,
            "Archived qty matches command"
        );

        // VERIFY 3: PnL Calculation
        // Profit = (Exit 110 - Entry 100) * Closed Qty 0.5 = 5.0
        assert_f64_eq!(
            states.pnl(),
            5.0,
            "PnL should only reflect the closed portion"
        );
        check_invariants(&states);
    }

    // ========================================================================
    // Part 5: Iteration Safety
    // ========================================================================

    #[test]
    fn test_update_all_live_trades_iterates_all_markets() {
        use crate::gym::trading::config::ExecutionBias;

        // 1. Define distinct markets
        let m1 = MarketId {
            exchange: Exchange::Binance,
            symbol: Symbol::Spot(SpotPair::BtcUsdt),
            broker: DataBroker::Binance,
        };
        let m2 = MarketId {
            exchange: Exchange::Binance,
            symbol: Symbol::Spot(SpotPair::EthUsdt),
            broker: DataBroker::Binance,
        };

        let mut states = States::with_capacity(&[m1, m2], 10);

        // 2. Insert trades
        states.insert_new_live(m1, mock_pending_trade(1));
        states.insert_new_live(m1, mock_pending_trade(2));
        states.insert_new_live(m2, mock_pending_trade(3));

        // PRE-CHECK 1: Verify exact population of Market 1
        let m1_vec = states.live.get(&m1).expect("Market 1 should exist");
        assert_eq!(m1_vec.len(), 2, "Market 1 must start with 2 trades");

        // PRE-CHECK 2: Verify exact population of Market 2
        let m2_vec = states.live.get(&m2).expect("Market 2 should exist");
        assert_eq!(m2_vec.len(), 1, "Market 2 must start with 1 trade");

        // PRE-CHECK 3: Total index count
        // This ensures no ID collisions or overwrites happened during insert
        assert_eq!(states.live_index.len(), 3);
        check_invariants(&states);

        // 3. Setup Context
        let m_id = mock_market(); // ID for the Context data (doesn't have to match m1/m2 for this test)
        let fixture = MarketFixture::new(m_id, t0(), 90.0, 110.0, 100.0);
        let market = fixture.view();
        let ctx = UpdateCtx {
            market: &market,
            bias: ExecutionBias::Pessimistic,
        };

        // 4. Action: Update Loop
        let mut seen_markets = Vec::new();
        let _ignored = states.update_all_live_trades(&ctx, |market_id, _result| {
            seen_markets.push(market_id);
            Ok(())
        });

        // 5. Verify Iteration Coverage
        let m1_count = seen_markets.iter().filter(|&&m| m == m1).count();
        let m2_count = seen_markets.iter().filter(|&&m| m == m2).count();

        // Exact Assertion: We expect exactly 2 visits for m1 and 1 for m2
        // because we have 2 and 1 trades respectively.
        assert_eq!(m1_count, 2, "Should visit Market 1 exactly twice");
        assert_eq!(m2_count, 1, "Should visit Market 2 exactly once");
        check_invariants(&states);
    }

    #[test]
    fn test_iterating_live_trades_handles_swap_remove_topology() {
        let m_id = mock_market();
        let mut states = States::with_capacity(&[m_id], 10);

        // SETUP:
        // We create a fixture where Price drops to 95.0.
        // We set High to 100.0 to simulate the drop starting from our entry.
        // We carefully set up 3 trades so that the 1st and 3rd SHOULD close.
        let fixture = MarketFixture::new(m_id, t0(), 94.0, 100.0, 95.0);
        let market = fixture.view();
        let ctx = UpdateCtx {
            market: &market,
            bias: ExecutionBias::Pessimistic,
        };

        // Trade 10: SL 99.0. Market 95.0 < 99.0. -> CLOSES.
        // Trade 20: SL 90.0. Market 95.0 > 90.0. -> STAYS.
        // Trade 30: SL 99.0. Market 95.0 < 99.0. -> CLOSES.
        states.insert_new_live(m_id, mock_active_trade_with_sl(10, 99.0));
        states.insert_new_live(m_id, mock_active_trade_with_sl(20, 90.0));
        states.insert_new_live(m_id, mock_active_trade_with_sl(30, 99.0));

        // PRE-CHECK 1: Verify Initial Topology [10, 20, 30]
        let vec = states.live.get(&m_id).unwrap();
        assert_eq!(vec.len(), 3);
        assert_eq!(vec[0].trade_id().0, 10);
        assert_eq!(vec[1].trade_id().0, 20);
        assert_eq!(vec[2].trade_id().0, 30);

        // PRE-CHECK 2: Verify Archives are empty
        assert!(states.archive.get(&m_id).unwrap_or(&vec![]).is_empty());
        check_invariants(&states);

        // Action: Update All
        let mut updates_count = 0;
        let result = states.update_all_live_trades(&ctx, |_mid, _res| {
            updates_count += 1;
            Ok(())
        });
        assert!(result.is_ok());

        // VERIFY TOPOLOGY
        let live = states.live.get(&m_id).unwrap();

        // 1. Only T20 should remain.
        // If the loop was buggy (incrementing index after swap), it would have
        // skipped T30.
        assert_eq!(live.len(), 1, "Only T20 should remain active");
        assert_eq!(live[0].trade_id().0, 20, "T20 should be at index 0");

        // 2. T10 and T30 should be in archive
        let archive = states.archive.get(&m_id).unwrap();
        assert_eq!(archive.len(), 2, "Two trades should be archived");

        // 3. Verify Visit Count
        // It should have visited index 0 three times:
        // 1st iter: T10 (Closes, T30 swaps in)
        // 2nd iter: T30 (Closes, T20 swaps in)
        // 3rd iter: T20 (Stays, idx increments)
        assert_eq!(
            updates_count, 3,
            "Should visit all 3 trades despite removals"
        );
        check_invariants(&states);
    }

    // ========================================================================
    // Part 6: Agent Queries per Market
    // ========================================================================

    fn eth_market() -> MarketId {
        MarketId {
            exchange: Exchange::Binance,
            symbol: Symbol::Spot(SpotPair::EthUsdt),
            broker: DataBroker::Binance,
        }
    }

    /// A market without any live trades, not even a slot in the repository.
    fn sol_market() -> MarketId {
        MarketId {
            exchange: Exchange::Binance,
            symbol: Symbol::Spot(SpotPair::SolUsdt),
            broker: DataBroker::Binance,
        }
    }

    fn named_agent(name: &str) -> AgentIdentifier {
        AgentIdentifier::Named(Arc::new(name.to_string()))
    }

    /// BTC and ETH with:
    /// - agent A: active trades 1 (BTC) and 2 (ETH), pending order 4 (BTC)
    /// - agent B: active trade 3 (BTC), pending order 5 (ETH)
    ///
    /// Agent C has no trades.
    fn setup_two_markets() -> States {
        let (a, b) = (named_agent("a"), named_agent("b"));
        let (btc, eth) = (mock_market(), eth_market());
        let mut states = States::with_capacity(&[btc, eth], 10);

        states.insert_new_live(btc, mock_active_trade_for(&a, 1, 1.0));
        states.insert_new_live(eth, mock_active_trade_for(&a, 2, 1.0));
        states.insert_new_live(btc, mock_active_trade_for(&b, 3, 1.0));
        states.insert_new_live(btc, mock_pending_trade_for(&a, 4));
        states.insert_new_live(eth, mock_pending_trade_for(&b, 5));

        // PRE-CHECK: every trade is indexed and the vectors hold what we set up
        assert_eq!(states.live_index.len(), 5);
        assert_eq!(states.get_live_trades(&btc).len(), 3);
        assert_eq!(states.get_live_trades(&eth).len(), 2);
        check_invariants(&states);
        states
    }

    fn trade_id_of(state: Option<&State>) -> Option<TradeId> {
        state.map(State::trade_id)
    }

    #[test]
    fn test_find_active_trade_for_agent_in_market_is_scoped_to_the_market() {
        let states = setup_two_markets();
        let (a, b, c) = (named_agent("a"), named_agent("b"), named_agent("c"));
        let (btc, eth, sol) = (mock_market(), eth_market(), sol_market());

        // Each agent gets its own trade of that market, never the other
        // market's trade and never another agent's trade.
        let find =
            |id, market| trade_id_of(states.find_active_trade_for_agent_in_market(id, market));
        assert_eq!(find(&a, &btc), Some(TradeId(1)));
        assert_eq!(find(&a, &eth), Some(TradeId(2)));
        assert_eq!(find(&b, &btc), Some(TradeId(3)));

        // Agent B only has a pending order in ETH, which is not a position.
        assert_eq!(find(&b, &eth), None);
        // No trades of this agent, and no live trades in this market.
        assert_eq!(find(&c, &btc), None);
        assert_eq!(find(&a, &sol), None);
        check_invariants(&states);
    }

    #[test]
    fn test_find_pending_trade_for_agent_in_market_is_scoped_to_the_market() {
        let states = setup_two_markets();
        let (a, b, c) = (named_agent("a"), named_agent("b"), named_agent("c"));
        let (btc, eth, sol) = (mock_market(), eth_market(), sol_market());

        let find =
            |id, market| trade_id_of(states.find_pending_trade_for_agent_in_market(id, market));
        assert_eq!(find(&a, &btc), Some(TradeId(4)));
        assert_eq!(find(&b, &eth), Some(TradeId(5)));

        // Active positions are ignored, and so are the other market's orders.
        assert_eq!(find(&a, &eth), None);
        assert_eq!(find(&b, &btc), None);
        assert_eq!(find(&c, &eth), None);
        assert_eq!(find(&b, &sol), None);
        check_invariants(&states);
    }

    #[test]
    fn test_any_in_market_variants_agree_with_find_in_market_variants() {
        let states = setup_two_markets();
        let agents = [named_agent("a"), named_agent("b"), named_agent("c")];
        let markets = [mock_market(), eth_market(), sol_market()];

        for id in &agents {
            for market in &markets {
                assert_eq!(
                    states.any_active_trade_for_agent_in_market(id, market),
                    states
                        .find_active_trade_for_agent_in_market(id, market)
                        .is_some(),
                    "active, agent {id:?}, market {market:?}"
                );
                assert_eq!(
                    states.any_pending_trade_for_agent_in_market(id, market),
                    states
                        .find_pending_trade_for_agent_in_market(id, market)
                        .is_some(),
                    "pending, agent {id:?}, market {market:?}"
                );
            }
        }
        check_invariants(&states);
    }

    #[test]
    fn test_cross_market_queries_see_the_other_market_but_in_market_queries_do_not() {
        // Agent D holds a position and agent E waits for a fill, both only in
        // ETH. This is the mistake the `*_in_market` variants exist to avoid.
        let (d, e) = (named_agent("d"), named_agent("e"));
        let (btc, eth) = (mock_market(), eth_market());
        let mut states = States::with_capacity(&[btc, eth], 10);
        states.insert_new_live(eth, mock_active_trade_for(&d, 1, 1.0));
        states.insert_new_live(eth, mock_pending_trade_for(&e, 2));
        check_invariants(&states);

        // Across all markets, the ETH trade answers the question.
        assert!(states.any_active_trade_for_agent(&d));
        assert!(states.any_pending_trade_for_agent(&e));
        let (market, found) = states.find_active_trade_for_agent(&d).unwrap();
        assert_eq!(market, eth);
        assert!(found.is_active() && found.agent_id() == &d);
        let (market, found) = states.find_pending_trade_for_agent(&e).unwrap();
        assert_eq!(market, eth);
        assert!(found.is_pending() && found.agent_id() == &e);

        // For BTC, there is nothing.
        assert!(!states.any_active_trade_for_agent_in_market(&d, &btc));
        assert!(!states.any_pending_trade_for_agent_in_market(&e, &btc));
        assert!(
            states
                .find_active_trade_for_agent_in_market(&d, &btc)
                .is_none()
        );
        assert!(
            states
                .find_pending_trade_for_agent_in_market(&e, &btc)
                .is_none()
        );

        // For ETH, they agree with the cross-market answer.
        assert!(states.any_active_trade_for_agent_in_market(&d, &eth));
        assert!(states.any_pending_trade_for_agent_in_market(&e, &eth));
        check_invariants(&states);
    }
}
