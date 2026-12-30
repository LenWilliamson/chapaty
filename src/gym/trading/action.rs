use serde::{Deserialize, Serialize};
use strum::{Display, EnumCount, EnumIter, EnumString};

use crate::{
    data::{
        domain::{Price, Quantity, TradeId},
        event::MarketId,
    },
    error::{AgentError, ChapatyResult},
    gym::trading::types::{AgentIdentifier, TradeKind},
    sorted_vec_map::SortedVecMap,
};

// ================================================================================================
// Command Trait
// ================================================================================================

/// Represents an executable instruction from an agent.
pub trait Command {
    /// Performs intrinsic validation (stateless checks).
    /// Returns `Ok(())` if the command parameters are self-consistent.
    ///
    /// # Errors
    /// Returns an error when command fields violate domain constraints.
    fn validate(&self) -> ChapatyResult<()>;
}

// ================================================================================================
// The Action Enum (The Command Wrapper)
// ================================================================================================

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    PartialOrd,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    EnumString,
    EnumIter,
    EnumCount,
    Display,
)]
#[strum(serialize_all = "lowercase")]
pub enum ActionKind {
    Open,
    Modify,
    MarketClose,
    Cancel,
}

impl From<&Action> for ActionKind {
    fn from(action: &Action) -> Self {
        match action {
            Action::Open(_) => Self::Open,
            Action::Modify(_) => Self::Modify,
            Action::MarketClose(_) => Self::MarketClose,
            Action::Cancel(_) => Self::Cancel,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub enum Action {
    Open(OpenCmd),
    Modify(ModifyCmd),
    MarketClose(MarketCloseCmd),
    Cancel(CancelCmd),
}

impl Command for Action {
    fn validate(&self) -> ChapatyResult<()> {
        match self {
            Self::Open(cmd) => cmd.validate(),
            Self::Modify(cmd) => cmd.validate(),
            Self::MarketClose(cmd) => cmd.validate(),
            Self::Cancel(cmd) => cmd.validate(),
        }
    }
}

impl Action {
    /// Helper to identify "Open" intent for filtering/sorting optimization.
    #[must_use]
    pub const fn is_open(&self) -> bool {
        matches!(self, Self::Open(_))
    }

    /// Returns the execution priority rank for deterministic sorting.
    ///
    /// Priority Order (Safe Margin Management):
    /// 1. Cancel (0) - Remove pending commitments first.
    /// 2. Close (1) - Exit active risk and free up margin.
    /// 3. Modify (2) - Adjust existing trades.
    /// 4. Open (3) - Enter new positions last (using freed resources).
    #[must_use]
    pub const fn execution_priority(&self) -> u8 {
        match self {
            Self::Cancel(_) => 0,
            Self::MarketClose(_) => 1,
            Self::Modify(_) => 2,
            Self::Open(_) => 3,
        }
    }

    #[must_use]
    pub fn kind(&self) -> ActionKind {
        self.into()
    }

    /// Extracts the Trade ID associated with this action.
    /// Useful for logging and routing without matching on the specific variant.
    #[must_use]
    pub const fn trade_id(&self) -> TradeId {
        match self {
            Self::Open(cmd) => cmd.trade_id,
            Self::Modify(cmd) => cmd.trade_id,
            Self::MarketClose(cmd) => cmd.trade_id,
            Self::Cancel(cmd) => cmd.trade_id,
        }
    }

    #[must_use]
    pub fn as_command(&self) -> &dyn Command {
        match self {
            Self::Open(cmd) => cmd,
            Self::Modify(cmd) => cmd,
            Self::MarketClose(cmd) => cmd,
            Self::Cancel(cmd) => cmd,
        }
    }

    /// Extracts the Agent ID associated with this action.
    #[must_use]
    pub fn agent_id(&self) -> AgentIdentifier {
        match self {
            Self::Open(cmd) => cmd.agent_id.clone(),
            Self::Modify(cmd) => cmd.agent_id.clone(),
            Self::MarketClose(cmd) => cmd.agent_id.clone(),
            Self::Cancel(cmd) => cmd.agent_id.clone(),
        }
    }
}

// ================================================================================================
// The Commands (PODs - Plain Old Data)
// ================================================================================================

/// Command to open a new trade (Market or Limit).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct OpenCmd {
    pub agent_id: AgentIdentifier,
    /// The unique ID assigned by the agent for this trade.
    pub trade_id: TradeId,
    pub trade_kind: TradeKind,
    pub quantity: Quantity,

    // Optional Parameters
    pub entry_price: Option<Price>,
    pub stop_loss: Option<Price>,
    pub take_profit: Option<Price>,
}

impl Command for OpenCmd {
    fn validate(&self) -> ChapatyResult<()> {
        if self.quantity <= Quantity(0.0) {
            return Err(AgentError::InvalidInput(format!(
                "Open quantity must be positive. Got: {:?}",
                self.quantity
            ))
            .into());
        }

        // Validate price ordering (SL < Entry < TP, etc.)
        self.trade_kind.price_ordering_validation(
            self.stop_loss,
            self.entry_price,
            self.take_profit,
        )?;

        Ok(())
    }
}

/// Command to modify an existing trade.
///
/// - For **Pending** orders: Can modify Entry (Limit) Price, Stop Loss, and
///   Take Profit.
/// - For **Active** trades: Can ONLY modify Stop Loss and Take Profit.
///   Attempting to modify Entry Price on an active trade will result in an
///   error.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ModifyCmd {
    pub agent_id: AgentIdentifier,
    pub trade_id: TradeId,
    pub new_entry_price: Option<Price>,
    pub new_stop_loss: Option<Price>,
    pub new_take_profit: Option<Price>,
}

impl Command for ModifyCmd {
    fn validate(&self) -> ChapatyResult<()> {
        // Guard against crossing SL/TP if both are provided in the same
        // modification
        if let (Some(sl), Some(tp)) = (self.new_stop_loss, self.new_take_profit)
            && (sl.0 - tp.0).abs() < f64::EPSILON
        {
            return Err(AgentError::InvalidInput(
                "Stop Loss and Take Profit cannot be equal.".to_string(),
            )
            .into());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct MarketCloseCmd {
    pub agent_id: AgentIdentifier,
    pub trade_id: TradeId,
    pub quantity: Option<Quantity>,
}

impl Command for MarketCloseCmd {
    fn validate(&self) -> ChapatyResult<()> {
        if let Some(qty) = self.quantity
            && qty <= Quantity(0.0)
        {
            return Err(AgentError::InvalidInput(format!(
                "Close quantity must be positive. Got: {qty:?}"
            ))
            .into());
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CancelCmd {
    pub agent_id: AgentIdentifier,
    pub trade_id: TradeId,
}

impl Command for CancelCmd {
    fn validate(&self) -> ChapatyResult<()> {
        // Trivial validation: A cancel command has no parameters to validate.
        // It's always valid structurally.
        Ok(())
    }
}

// ================================================================================================
// Action Sorting & Batching Logic
// ================================================================================================

/// How many markets an [`Actions`] batch stores inline.
///
/// `Actions` is moved several times on every step, even when it is empty, and
/// every move copies all inline slots.
pub(super) const ACTIONS_INLINE_MARKETS: usize = 2;

/// A batch of trading actions to be applied to the environment.
///
/// Holds up to two markets without a heap allocation.
#[derive(Debug, Clone)]
pub struct Actions(pub SortedVecMap<MarketId, Vec<Action>, ACTIONS_INLINE_MARKETS>);

impl Default for Actions {
    fn default() -> Self {
        Self::new()
    }
}

impl Actions {
    /// Returns an [`Actions`] instance that represents **no operations**.
    #[must_use]
    pub const fn no_op() -> Self {
        Self(SortedVecMap::new_inline())
    }

    #[must_use]
    pub const fn new() -> Self {
        Self::no_op()
    }

    /// Returns an empty batch with room for commands in `markets` markets.
    ///
    /// Use it for an agent that sends commands in several markets in one step,
    /// so that adding them does not reallocate. Up to two markets are stored
    /// inline, so asking for no more than that does not allocate at all.
    ///
    /// The capacity counts markets, not commands. The commands of one market
    /// share a list that grows as you add to it.
    #[must_use]
    pub fn with_capacity(markets: usize) -> Self {
        Self(SortedVecMap::with_capacity_inline(markets))
    }

    pub fn add(&mut self, spec: MarketId, action: Action) {
        self.0.entry(spec).or_default().push(action);
    }

    #[must_use]
    pub fn with_action(mut self, spec: MarketId, action: Action) -> Self {
        self.add(spec, action);
        self
    }

    #[must_use]
    pub fn any_open_action(&self, spec: &MarketId) -> bool {
        self.0
            .get(spec)
            .is_some_and(|actions| actions.iter().any(Action::is_open))
    }

    /// Consumes the batch and returns an iterator yielding actions sorted by
    /// execution priority.
    pub fn into_sorted_iter(self) -> impl Iterator<Item = (MarketId, Action)> {
        self.0
            .into_iter()
            .map(|(spec, mut actions)| {
                actions.sort_by_key(Action::execution_priority);
                (spec, actions)
            })
            .flat_map(|(spec, actions)| actions.into_iter().map(move |action| (spec, action)))
    }
}

impl From<(MarketId, Action)> for Actions {
    fn from((spec, action): (MarketId, Action)) -> Self {
        Self::new().with_action(spec, action)
    }
}

impl From<Vec<(MarketId, Action)>> for Actions {
    fn from(vec: Vec<(MarketId, Action)>) -> Self {
        vec.into_iter().collect()
    }
}

impl FromIterator<(MarketId, Action)> for Actions {
    fn from_iter<T: IntoIterator<Item = (MarketId, Action)>>(iter: T) -> Self {
        iter.into_iter()
            .fold(Self::new(), |mut acc, (market, action)| {
                acc.add(market, action);
                acc
            })
    }
}

impl Extend<(MarketId, Action)> for Actions {
    /// Appends each action to the list of its market. Actions for a market
    /// that already has some are added after the existing ones.
    fn extend<I: IntoIterator<Item = (MarketId, Action)>>(&mut self, iter: I) {
        for (market_id, action) in iter {
            self.add(market_id, action);
        }
    }
}

impl Extend<Self> for Actions {
    /// Appends all actions of each batch, in the execution-priority order
    /// of [`Actions::into_sorted_iter`].
    fn extend<I: IntoIterator<Item = Self>>(&mut self, iter: I) {
        for batch in iter {
            self.extend(batch.into_sorted_iter());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::domain::{DataBroker, Exchange, SpotPair, Symbol};

    fn market(symbol: SpotPair) -> MarketId {
        MarketId {
            exchange: Exchange::Binance,
            symbol: Symbol::Spot(symbol),
            broker: DataBroker::Binance,
        }
    }

    #[test]
    fn test_with_capacity_holds_all_markets_without_growing() {
        let markets = [
            market(SpotPair::BtcUsdt),
            market(SpotPair::EthUsdt),
            market(SpotPair::SolUsdt),
            market(SpotPair::XrpUsdt),
        ];

        let mut actions = Actions::with_capacity(markets.len());
        let capacity = actions.0.capacity();

        assert!(actions.0.is_empty());
        assert!(capacity >= markets.len());
        for market_id in markets {
            actions.add(
                market_id,
                Action::Cancel(CancelCmd {
                    agent_id: AgentIdentifier::default(),
                    trade_id: TradeId(1),
                }),
            );
        }
        assert_eq!(actions.0.len(), markets.len());
        assert_eq!(actions.0.capacity(), capacity);
    }
}
