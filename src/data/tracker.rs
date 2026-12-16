use crate::{
    data::view::{StreamView, ViewableId},
    gym::trading::Observation,
};

/// Follows the latest event of one stream that satisfies a predicate.
///
/// A stream can mix kinds of events, for example an economic calendar with NFP
/// and CPI releases. The tracker remembers the latest event it has looked at
/// and the latest one that passed `pred`.
///
/// Call [`update`](Self::update) on every step and [`reset`](Self::reset) from
/// the agent's `reset()`.
#[derive(Clone, Debug)]
pub struct EventTracker<V, Pred>
where
    V: ViewableId,
    Pred: Fn(&V::Event) -> bool,
    V::Event: Clone + PartialEq,
{
    id: V,
    pred: Pred,
    /// The latest event of the stream, whether or not it matches `pred`. Used
    /// to return early on steps without new events.
    last_seen: Option<V::Event>,
    /// The latest event that matched `pred`.
    last_tracked: Option<V::Event>,
}

impl<V, Pred> EventTracker<V, Pred>
where
    V: ViewableId,
    Pred: Fn(&V::Event) -> bool,
    V::Event: Clone + PartialEq,
{
    /// Creates a tracker for the stream `id` that keeps events matching `pred`.
    pub const fn new(id: V, pred: Pred) -> Self {
        Self {
            id,
            pred,
            last_seen: None,
            last_tracked: None,
        }
    }

    /// Looks for a matching event that arrived since the previous call.
    ///
    /// Returns the newest such event, or `None` when there is no new matching
    /// event.
    pub fn update<'env>(&mut self, obs: &Observation<'env>) -> Option<&'env V::Event> {
        let events = obs.market_view.view::<V>();
        let latest = events.last_event(&self.id);
        if self.last_seen.as_ref() == latest {
            return None;
        }

        let found = events
            .rev_iter(&self.id)?
            .take_while(|e| self.last_seen.as_ref() != Some(*e))
            .find(|e| (self.pred)(e));

        self.last_seen = latest.cloned();
        if let Some(event) = found {
            self.last_tracked = Some(event.clone());
        }
        found
    }

    /// Returns the latest event that matched, if any was found yet.
    pub const fn last_tracked(&self) -> Option<&V::Event> {
        self.last_tracked.as_ref()
    }

    /// Forgets all seen events.
    pub fn reset(&mut self) {
        self.last_seen = None;
        self.last_tracked = None;
    }
}
