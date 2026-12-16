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

#[cfg(test)]
mod tests {
    use chrono::{DateTime, Utc};

    use super::*;
    use crate::{
        data::{
            domain::{CountryCode, DataBroker, EconomicEventImpact, EconomicValue},
            episode::{Episode, EpisodeBuilder, EpisodeLength},
            event::{EconomicCalendarId, EconomicEvent},
            view::MarketView,
        },
        gym::trading::{config::EnvConfig, state::States},
        sim::{
            cursor_group::CursorGroup,
            data::{SimulationData, SimulationDataBuilder, Streams},
        },
        sorted_vec_map::SortedVecMap,
    };

    type NfpTracker = EventTracker<EconomicCalendarId, fn(&EconomicEvent) -> bool>;

    // ========================================================================
    // Test Setup & Helpers
    // ========================================================================

    /// A minute of the test day, 2025-06-06 12:00 UTC plus `minute`.
    fn ts(minute: u32) -> DateTime<Utc> {
        format!("2025-06-06T12:{minute:02}:00Z").parse().unwrap()
    }

    fn mock_calendar_id() -> EconomicCalendarId {
        EconomicCalendarId {
            broker: DataBroker::InvestingCom,
            data_source: None,
            country_code: Some(CountryCode::Us),
            category: None,
            importance: None,
        }
    }

    /// An event of the given kind. `actual` stays empty for a row that was
    /// listed before the release.
    fn mock_event(minute: u32, kind: &str, actual: Option<f64>) -> EconomicEvent {
        EconomicEvent {
            timestamp: ts(minute),
            data_source: "investingcom".to_string(),
            category: "Employment".to_string(),
            news_name: kind.to_string(),
            country_code: CountryCode::Us,
            currency_code: "USD".to_string(),
            economic_impact: EconomicEventImpact::High,
            news_type: Some(kind.to_string()),
            news_type_confidence: None,
            news_type_source: None,
            period: None,
            actual: actual.map(EconomicValue),
            forecast: Some(EconomicValue(1.0)),
            previous: Some(EconomicValue(1.0)),
        }
    }

    /// A tracker for finished NFP releases: kind NFP and `actual` is known.
    fn mock_nfp_tracker_for(id: EconomicCalendarId) -> NfpTracker {
        EventTracker::new(id, |e| {
            e.news_type.as_deref() == Some("NFP") && e.actual.is_some()
        })
    }

    fn mock_nfp_tracker() -> NfpTracker {
        mock_nfp_tracker_for(mock_calendar_id())
    }

    /// A lightweight wrapper around the heavy `SimulationData`.
    struct CalendarFixture {
        sim_data: SimulationData,
        cursor: CursorGroup,
        episode: Episode,
        states: States,
    }

    impl CalendarFixture {
        /// The cursor stands at the first event time.
        fn new(events: Vec<EconomicEvent>) -> Self {
            let mut map = SortedVecMap::new();
            map.insert(mock_calendar_id(), events.into_boxed_slice());

            let streams = Streams::default().with_economic_news(map);
            let sim_data = SimulationDataBuilder::new(streams)
                .build(&EnvConfig::default())
                .expect("Failed to build sim data");

            let cursor = CursorGroup::new(&sim_data);
            let episode = EpisodeBuilder::new()
                .with_start(sim_data.global_open_start())
                .with_length(EpisodeLength::Day)
                .build()
                .unwrap();

            Self {
                sim_data,
                cursor,
                episode,
                states: States::default(),
            }
        }

        /// Moves the cursor to the next event time. Panics if there is none,
        /// because then the test asks for a step the simulation cannot reach.
        fn step(&mut self) {
            let before = self.cursor.current_ts();
            self.cursor.step(&self.sim_data, self.episode);
            assert!(
                self.cursor.current_ts() > before,
                "Test setup error: the cursor cannot step any further"
            );
        }

        fn observation(&self) -> Observation<'_> {
            Observation {
                market_view: MarketView::new(&self.sim_data, &self.cursor),
                states: &self.states,
            }
        }
    }

    // ========================================================================
    // Part 1: Which events are returned
    // ========================================================================

    #[test]
    fn test_update_ignores_events_that_do_not_match() {
        let f = CalendarFixture::new(vec![mock_event(0, "CPI", Some(1.0))]);
        let mut tracker = mock_nfp_tracker();

        // PRE-CHECK: Nothing tracked yet
        assert!(tracker.last_tracked().is_none());

        // Action: The only event is a CPI row
        let found = tracker.update(&f.observation());

        // CHECK 1: Nothing matched
        assert_eq!(found, None);

        // CHECK 2: Nothing is tracked
        assert!(tracker.last_tracked().is_none());
    }

    #[test]
    fn test_update_returns_none_for_stream_without_events() {
        // Setup: The data holds a US calendar, the tracker follows the UK one
        let f = CalendarFixture::new(vec![mock_event(0, "NFP", Some(1.0))]);
        let uk = EconomicCalendarId {
            country_code: Some(CountryCode::Gb),
            ..mock_calendar_id()
        };
        let mut tracker = mock_nfp_tracker_for(uk);

        // Action
        let found = tracker.update(&f.observation());

        // CHECK 1: The stream has no events, so there is nothing to return
        assert_eq!(found, None);

        // CHECK 2: Nothing is tracked
        assert!(tracker.last_tracked().is_none());
    }

    #[test]
    fn test_update_returns_newest_match_among_events_of_one_step() {
        // Setup: NFP, CPI and NFP at the same time are visible in one step
        let f = CalendarFixture::new(vec![
            mock_event(1, "NFP", Some(1.0)),
            mock_event(1, "CPI", Some(1.0)),
            mock_event(1, "NFP", Some(2.0)),
        ]);
        let mut tracker = mock_nfp_tracker();

        // Action
        let found = tracker.update(&f.observation());

        // CHECK 1: The newest NFP wins. The CPI row in between is skipped
        assert_eq!(found, Some(&mock_event(1, "NFP", Some(2.0))));

        // CHECK 2: It is also the tracked event
        assert_eq!(
            tracker.last_tracked(),
            Some(&mock_event(1, "NFP", Some(2.0)))
        );
    }

    // ========================================================================
    // Part 2: Only new events are returned
    // ========================================================================

    #[test]
    fn test_update_returns_matching_event_only_once() {
        let f = CalendarFixture::new(vec![mock_event(1, "NFP", Some(1.0))]);
        let mut tracker = mock_nfp_tracker();

        // Action 1: First call in this step
        let first = tracker.update(&f.observation());

        // CHECK 1: The NFP is handed out
        assert_eq!(first, Some(&mock_event(1, "NFP", Some(1.0))));

        // Action 2: Second call, no new event arrived
        let second = tracker.update(&f.observation());

        // CHECK 2: Nothing new
        assert_eq!(second, None);

        // CHECK 3: The event is still available as the tracked one
        assert_eq!(
            tracker.last_tracked(),
            Some(&mock_event(1, "NFP", Some(1.0)))
        );
    }

    #[test]
    fn test_update_hands_out_identical_rows_only_once() {
        // Setup: The calendar lists the very same row twice
        let f = CalendarFixture::new(vec![
            mock_event(1, "NFP", Some(1.0)),
            mock_event(1, "NFP", Some(1.0)),
        ]);
        let mut tracker = mock_nfp_tracker();

        // Action 1
        let first = tracker.update(&f.observation());

        // CHECK 1: One release comes back, not two
        assert_eq!(first, Some(&mock_event(1, "NFP", Some(1.0))));

        // Action 2
        let second = tracker.update(&f.observation());

        // CHECK 2: The second copy is not a new event
        assert_eq!(second, None);
    }

    #[test]
    fn test_update_keeps_tracked_event_when_later_events_do_not_match() {
        let mut f = CalendarFixture::new(vec![
            mock_event(1, "NFP", Some(1.0)),
            mock_event(2, "CPI", Some(1.0)),
        ]);
        let mut tracker = mock_nfp_tracker();

        // PRE-CHECK: The NFP is found in the first step
        assert!(tracker.update(&f.observation()).is_some());

        // Action: A CPI row arrives
        f.step();
        let found = tracker.update(&f.observation());

        // CHECK 1: Nothing new matches
        assert_eq!(found, None);

        // CHECK 2: The NFP stays the tracked event
        assert_eq!(
            tracker.last_tracked(),
            Some(&mock_event(1, "NFP", Some(1.0)))
        );
    }

    #[test]
    fn test_update_returns_row_once_it_is_completed() {
        // Setup: The NFP row is listed before the release, without `actual`.
        // Later the calendar adds the finished row.
        let mut f = CalendarFixture::new(vec![
            mock_event(1, "NFP", None),
            mock_event(2, "NFP", Some(2.0)),
        ]);
        let mut tracker = mock_nfp_tracker();

        // CHECK 1: The row without `actual` does not match
        assert_eq!(tracker.update(&f.observation()), None);
        assert!(tracker.last_tracked().is_none());

        // Action: The finished row arrives
        f.step();
        let found = tracker.update(&f.observation());

        // CHECK 2: It matches now and is returned
        assert_eq!(found, Some(&mock_event(2, "NFP", Some(2.0))));
    }

    #[test]
    fn test_update_follows_mixed_events_across_steps() {
        let mut f = CalendarFixture::new(vec![
            mock_event(0, "CPI", Some(1.0)),
            mock_event(1, "NFP", Some(1.0)),
            mock_event(2, "CPI", Some(1.0)),
            mock_event(3, "NFP", None),
            mock_event(4, "NFP", Some(2.0)),
        ]);
        let mut tracker = mock_nfp_tracker();

        // CHECK 1: CPI does not match
        assert_eq!(tracker.update(&f.observation()), None);

        // CHECK 2: A finished NFP matches
        f.step();
        assert_eq!(
            tracker.update(&f.observation()),
            Some(&mock_event(1, "NFP", Some(1.0)))
        );

        // CHECK 3: A CPI row after it brings nothing new
        f.step();
        assert_eq!(tracker.update(&f.observation()), None);

        // CHECK 4: An NFP row without `actual` does not match
        f.step();
        assert_eq!(tracker.update(&f.observation()), None);

        // CHECK 5: The finished row matches once it arrives
        f.step();
        assert_eq!(
            tracker.update(&f.observation()),
            Some(&mock_event(4, "NFP", Some(2.0)))
        );
        assert_eq!(
            tracker.last_tracked(),
            Some(&mock_event(4, "NFP", Some(2.0)))
        );
    }

    // ========================================================================
    // Part 3: Reset
    // ========================================================================

    #[test]
    fn test_reset_forgets_seen_and_tracked_events() {
        let f = CalendarFixture::new(vec![mock_event(1, "NFP", Some(1.0))]);
        let mut tracker = mock_nfp_tracker();

        // PRE-CHECK: The NFP is tracked and not new anymore
        assert!(tracker.update(&f.observation()).is_some());
        assert!(tracker.last_tracked().is_some());
        assert_eq!(tracker.update(&f.observation()), None);

        // Action
        tracker.reset();

        // CHECK 1: Nothing is tracked
        assert!(tracker.last_tracked().is_none());

        // CHECK 2: The same NFP is new again
        assert_eq!(
            tracker.update(&f.observation()),
            Some(&mock_event(1, "NFP", Some(1.0)))
        );
    }
}
