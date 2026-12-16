use chrono::{DateTime, Utc};

use crate::{
    data::{
        domain::{Price, Symbol},
        event::{
            ClosePriceProvider, EconomicCalendarId, MarketEvent, MarketId, Ohlcv, OhlcvId,
            PriceReachable, StreamId, SymbolProvider, TpoId, TradesId, VolumeProfileId,
        },
    },
    error::{ChapatyError, ChapatyResult, DataError},
    gym::trading::types::TradeKind,
    indicator::batch::event::{
        AtrId, EmaId, OhlcvSessionId, OhlcvVwapId, RocId, RsiId, SmaId, TradesSessionId,
        TradesVwapId,
    },
    sim::{
        cursor::Cursor,
        cursor_group::CursorGroup,
        data::{EventMap, SimulationData},
    },
};

// ================================================================================================
// Market View
// ================================================================================================

pub trait StreamView<'env> {
    type Id: StreamId;
    type Event: MarketEvent + 'env;

    /// Returns the slice of events visible at the current time step.
    fn get_slice(&self, id: &Self::Id) -> Option<&'env [Self::Event]>;

    fn len(&self, id: &Self::Id) -> usize {
        self.get_slice(id).map_or(0, <[Self::Event]>::len)
    }

    fn last_event(&self, id: &Self::Id) -> Option<&'env Self::Event> {
        self.get_slice(id).and_then(|s| s.last())
    }

    /// Returns an iterator over events in reverse chronological order (Newest
    /// -> Oldest). This is the primary access pattern for RL agents
    /// reacting to recent news.
    fn rev_iter(
        &self,
        id: &Self::Id,
    ) -> Option<std::iter::Rev<std::slice::Iter<'env, Self::Event>>> {
        self.get_slice(id).map(|s| s.iter().rev())
    }

    /// Returns all events that arrived after `since_ts`, newest first.
    ///
    /// Pass `None` when there is no earlier step to compare against, for
    /// example on the first step of an episode. Returns `None` when the
    /// stream has no data, or when `since_ts` is `None`. In both cases
    /// there is nothing new to process.
    fn new_events_since(
        &self,
        id: &Self::Id,
        since_ts: Option<DateTime<Utc>>,
    ) -> Option<impl Iterator<Item = &'env Self::Event> + use<'env, Self>> {
        let since = since_ts?;
        self.rev_iter(id)
            .map(|iter| iter.take_while(move |e| e.point_in_time() > since))
    }
}

/// Trait for Views that contain events capable of checking if a price was hit.
pub trait PriceCheckableView {
    /// Checks if any *new* event (since `since_ts`) matching `target_symbol`
    /// hit the `price`.
    fn reached_price_since(
        &self,
        target_symbol: Symbol,
        price: Price,
        direction: TradeKind,
        since_ts: Option<DateTime<Utc>>,
    ) -> bool;
}

/// Trait for Views that contain events capable of providing a close price.
pub trait ClosePriceView {
    /// Finds the timestamp and price of the most recent event for the target
    /// symbol.
    fn latest_price_for_symbol(&self, target_symbol: Symbol) -> Option<(DateTime<Utc>, Price)>;
}

/// A strictly typed view into a slice of simulation data.
#[derive(Clone, Copy)]
pub struct View<'env, S: StreamId> {
    data: &'env EventMap<S>,
    cursor: &'env Cursor<S>,
}

pub type OhlcvView<'env> = View<'env, OhlcvId>;
pub type TradeView<'env> = View<'env, TradesId>;
pub type EconomicCalendarView<'env> = View<'env, EconomicCalendarId>;
pub type VolumeProfileView<'env> = View<'env, VolumeProfileId>;
pub type TpoView<'env> = View<'env, TpoId>;
pub type EmaView<'env> = View<'env, EmaId>;
pub type SmaView<'env> = View<'env, SmaId>;
pub type RsiView<'env> = View<'env, RsiId>;
pub type TradesVwapView<'env> = View<'env, TradesVwapId>;
pub type OhlcvVwapView<'env> = View<'env, OhlcvVwapId>;
pub type TradesSessionView<'env> = View<'env, TradesSessionId>;
pub type OhlcvSessionView<'env> = View<'env, OhlcvSessionId>;
pub type AtrView<'env> = View<'env, AtrId>;
pub type RocView<'env> = View<'env, RocId>;

/// A stream ID that [`MarketView`] can open a typed [`View`] for.
pub trait ViewableId: StreamId + 'static {
    /// Returns the view over all streams of this ID type.
    fn view<'env>(market_view: &MarketView<'env>) -> View<'env, Self>;
}

impl ViewableId for OhlcvId {
    fn view<'env>(market_view: &MarketView<'env>) -> View<'env, Self> {
        market_view.ohlcv()
    }
}

impl ViewableId for TradesId {
    fn view<'env>(market_view: &MarketView<'env>) -> View<'env, Self> {
        market_view.trades()
    }
}

impl ViewableId for EconomicCalendarId {
    fn view<'env>(market_view: &MarketView<'env>) -> View<'env, Self> {
        market_view.economic_calendar()
    }
}

impl ViewableId for VolumeProfileId {
    fn view<'env>(market_view: &MarketView<'env>) -> View<'env, Self> {
        market_view.volume_profile()
    }
}

impl ViewableId for TpoId {
    fn view<'env>(market_view: &MarketView<'env>) -> View<'env, Self> {
        market_view.tpo()
    }
}

impl ViewableId for EmaId {
    fn view<'env>(market_view: &MarketView<'env>) -> View<'env, Self> {
        market_view.ema()
    }
}

impl ViewableId for SmaId {
    fn view<'env>(market_view: &MarketView<'env>) -> View<'env, Self> {
        market_view.sma()
    }
}

impl ViewableId for RsiId {
    fn view<'env>(market_view: &MarketView<'env>) -> View<'env, Self> {
        market_view.rsi()
    }
}

impl ViewableId for TradesVwapId {
    fn view<'env>(market_view: &MarketView<'env>) -> View<'env, Self> {
        market_view.trades_vwap()
    }
}

impl ViewableId for OhlcvVwapId {
    fn view<'env>(market_view: &MarketView<'env>) -> View<'env, Self> {
        market_view.ohlcv_vwap()
    }
}

impl ViewableId for TradesSessionId {
    fn view<'env>(market_view: &MarketView<'env>) -> View<'env, Self> {
        market_view.trades_session()
    }
}

impl ViewableId for OhlcvSessionId {
    fn view<'env>(market_view: &MarketView<'env>) -> View<'env, Self> {
        market_view.ohlcv_session()
    }
}

impl ViewableId for AtrId {
    fn view<'env>(market_view: &MarketView<'env>) -> View<'env, Self> {
        market_view.atr()
    }
}

impl ViewableId for RocId {
    fn view<'env>(market_view: &MarketView<'env>) -> View<'env, Self> {
        market_view.roc()
    }
}

impl<'env, S: StreamId> View<'env, S> {
    /// Each stream with the events visible at the current step.
    ///
    /// OPTIMIZATION: Lockstep Iteration (Zip)
    /// We avoid looking up keys in `data` by relying on the construction
    /// invariant that `Cursor` and `EventMap` have identical keys in identical
    /// order.
    fn visible_streams(&self) -> impl Iterator<Item = (&'env S, &'env [S::Event])> {
        self.cursor
            .0
            .iter()
            .zip(self.data.iter())
            .map(|((id, range), (data_id, events))| {
                debug_assert_eq!(id, data_id, "Cursor desynchronized from Storage!");
                (id, &events[..range.end])
            })
    }
}

impl<'env, S: StreamId + 'env> StreamView<'env> for View<'env, S> {
    type Id = S;
    type Event = S::Event;

    fn get_slice(&self, id: &S) -> Option<&'env [S::Event]> {
        self.visible_streams()
            .find(|(stream_id, _)| *stream_id == id)
            .map(|(_, events)| events)
    }
}

impl<S> PriceCheckableView for View<'_, S>
where
    S: StreamId + SymbolProvider,
    S::Event: PriceReachable,
{
    fn reached_price_since(
        &self,
        target_symbol: Symbol,
        price: Price,
        direction: TradeKind,
        since_ts: Option<DateTime<Utc>>,
    ) -> bool {
        let Some(since) = since_ts else {
            return false;
        };
        // Linear scan of all streams in this view is cheap (M < 100).
        self.visible_streams()
            .filter(|(id, _)| id.symbol() == target_symbol)
            .any(|(_, events)| {
                // REVERSE ITERATION (Optimization):
                // We check the most recent events first.
                // We manually inline the logic of `new_events_since` to avoid
                // performing a second lookup for `id`.
                events
                    .iter()
                    .rev()
                    .take_while(|e| e.point_in_time() > since)
                    .any(|e| e.price_reached(price, direction))
            })
    }
}

impl<S> ClosePriceView for View<'_, S>
where
    S: StreamId + SymbolProvider,
    S::Event: ClosePriceProvider,
{
    fn latest_price_for_symbol(&self, target_symbol: Symbol) -> Option<(DateTime<Utc>, Price)> {
        self.visible_streams()
            .filter(|(id, _)| id.symbol() == target_symbol)
            .filter_map(|(_, events)| events.last())
            .map(|e| (e.close_timestamp(), e.close_price()))
            .max_by_key(|(ts, _)| *ts)
    }
}

#[derive(Clone, Copy)]
pub struct MarketView<'env> {
    data: &'env SimulationData,
    cursor: &'env CursorGroup,
}

impl<'env> MarketView<'env> {
    #[must_use]
    pub const fn ohlcv(&self) -> OhlcvView<'env> {
        View {
            data: self.data.ohlcv(),
            cursor: self.cursor.ohlcv(),
        }
    }
    #[must_use]
    pub const fn trades(&self) -> TradeView<'env> {
        View {
            data: self.data.trades(),
            cursor: self.cursor.trades(),
        }
    }
    #[must_use]
    pub const fn economic_calendar(&self) -> EconomicCalendarView<'env> {
        View {
            data: self.data.economic_cal(),
            cursor: self.cursor.economic_cal(),
        }
    }
    #[must_use]
    pub const fn volume_profile(&self) -> VolumeProfileView<'env> {
        View {
            data: self.data.volume_profile(),
            cursor: self.cursor.volume_profile(),
        }
    }
    /// Time Price Opportunity (TPO)
    #[must_use]
    pub const fn tpo(&self) -> TpoView<'env> {
        View {
            data: self.data.tpo(),
            cursor: self.cursor.tpo(),
        }
    }
    #[must_use]
    pub const fn ema(&self) -> EmaView<'env> {
        View {
            data: self.data.ema(),
            cursor: self.cursor.ema(),
        }
    }
    #[must_use]
    pub const fn sma(&self) -> SmaView<'env> {
        View {
            data: self.data.sma(),
            cursor: self.cursor.sma(),
        }
    }
    #[must_use]
    pub const fn rsi(&self) -> RsiView<'env> {
        View {
            data: self.data.rsi(),
            cursor: self.cursor.rsi(),
        }
    }
    #[must_use]
    pub const fn trades_vwap(&self) -> TradesVwapView<'env> {
        View {
            data: self.data.trades_vwap(),
            cursor: self.cursor.trades_vwap(),
        }
    }
    #[must_use]
    pub const fn ohlcv_vwap(&self) -> OhlcvVwapView<'env> {
        View {
            data: self.data.ohlcv_vwap(),
            cursor: self.cursor.ohlcv_vwap(),
        }
    }
    #[must_use]
    pub const fn trades_session(&self) -> TradesSessionView<'env> {
        View {
            data: self.data.trades_session(),
            cursor: self.cursor.trades_session(),
        }
    }
    #[must_use]
    pub const fn ohlcv_session(&self) -> OhlcvSessionView<'env> {
        View {
            data: self.data.ohlcv_session(),
            cursor: self.cursor.ohlcv_session(),
        }
    }
    #[must_use]
    pub const fn atr(&self) -> AtrView<'env> {
        View {
            data: self.data.atr(),
            cursor: self.cursor.atr(),
        }
    }
    /// Rate of Change (ROC)
    #[must_use]
    pub const fn roc(&self) -> RocView<'env> {
        View {
            data: self.data.roc(),
            cursor: self.cursor.roc(),
        }
    }

    /// Returns the view for the stream kind that `S` belongs to.
    ///
    /// This is the generic counterpart of the per-kind accessors such as
    /// [`MarketView::ohlcv`]: `market_view.view::<OhlcvId>()` equals
    /// `market_view.ohlcv()`.
    #[must_use]
    pub fn view<S: ViewableId>(&self) -> View<'env, S> {
        S::view(self)
    }

    #[must_use]
    pub const fn current_timestamp(&self) -> DateTime<Utc> {
        self.cursor.current_ts()
    }

    /// Returns the timestamp of the previous step, or `None` on the first step
    /// of an episode where no previous step exists.
    ///
    /// Pass the result straight into calls that take a lookback timestamp, such
    /// as [`StreamView::new_events_since`]. They treat `None` as an empty
    /// window, so nothing counts as new on that first step. This matters
    /// because the visible history is not cleared between episodes, and
    /// treating a missing timestamp as an open lower bound would replay the
    /// whole history as if it had just arrived.
    #[must_use]
    pub const fn previous_timestamp(&self) -> Option<DateTime<Utc>> {
        self.cursor.previous_ts()
    }

    #[must_use]
    pub fn market_ids(&self) -> &'env [MarketId] {
        self.data.market_ids()
    }

    /// Finds the candle active at the specific timestamp (Search: Newest to
    /// Oldest).
    ///
    /// The search stops at the first candle that closes at or before `ts`,
    /// because no older candle can contain `ts`. A miss therefore only looks at
    /// the candles newer than `ts` and does not scan the whole history.
    #[must_use]
    pub fn find_candle(&self, id: &OhlcvId, ts: DateTime<Utc>) -> Option<Ohlcv> {
        self.ohlcv()
            .new_events_since(id, Some(ts))?
            .find(|e| e.open_timestamp <= ts)
            .copied()
    }

    /// Returns `true` if `price` was reached by any *new* event since the last
    /// step.
    ///
    /// On the first step of an episode there is no previous step, so the window
    /// is empty and this returns `false`.
    #[must_use]
    pub fn reached_price(&self, price: Price, target_symbol: Symbol, direction: TradeKind) -> bool {
        let price_checkable_views: [&dyn PriceCheckableView; 7] = [
            &self.ohlcv(),
            &self.trades(),
            &self.ema(),
            &self.sma(),
            &self.rsi(),
            &self.trades_vwap(),
            &self.ohlcv_vwap(),
        ];
        price_checkable_views.into_iter().any(|view| {
            view.reached_price_since(target_symbol, price, direction, self.previous_timestamp())
        })
    }

    /// Resolves the most recent, non-leaky close price.
    ///
    /// # Errors
    ///
    /// Returns an error when no close-price-capable stream has data for
    /// `target_symbol` at or before the current cursor timestamp.
    pub fn try_resolved_close_price(&self, target_symbol: Symbol) -> ChapatyResult<Price> {
        let close_price_views: [&dyn ClosePriceView; 2] = [&self.ohlcv(), &self.trades()];
        let best_price = close_price_views
            .into_iter()
            .filter_map(|view| view.latest_price_for_symbol(target_symbol))
            .max_by_key(|(ts, _)| *ts)
            .map(|(_, price)| price);

        best_price.ok_or_else(|| {
            ChapatyError::Data(DataError::KeyNotFound(format!(
                "No price events found for symbol {target_symbol:?}"
            )))
        })
    }
}

impl<'env> MarketView<'env> {
    pub(crate) const fn new(sim_data: &'env SimulationData, cursor: &'env CursorGroup) -> Self {
        Self {
            data: sim_data,
            cursor,
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::{
        data::{
            domain::{DataBroker, Exchange, Period, Price, Quantity, SpotPair},
            episode::{Episode, EpisodeBuilder, EpisodeLength},
        },
        gym::trading::config::EnvConfig,
        sim::data::{SimulationDataBuilder, Streams},
        sorted_vec_map::SortedVecMap,
    };

    // ============================================================================
    // Test Helpers
    // ============================================================================

    /// Parse RFC3339 timestamp string to `DateTime`<Utc>.
    fn ts(s: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
    }

    /// Create an OHLCV event with full control over price levels.
    fn ohlcv(
        open_ts: DateTime<Utc>,
        close_ts: DateTime<Utc>,
        open: f64,
        high: f64,
        low: f64,
        close: f64,
    ) -> Ohlcv {
        Ohlcv {
            open_timestamp: open_ts,
            close_timestamp: close_ts,
            open: Price(open),
            high: Price(high),
            low: Price(low),
            close: Price(close),
            volume: Quantity(1000.0),
            quote_asset_volume: None,
            number_of_trades: None,
            taker_buy_base_asset_volume: None,
            taker_buy_quote_asset_volume: None,
        }
    }

    /// Create a simple OHLCV with default prices.
    fn ohlcv_simple(open_ts: DateTime<Utc>, close_ts: DateTime<Utc>) -> Ohlcv {
        ohlcv(open_ts, close_ts, 100.0, 110.0, 90.0, 105.0)
    }

    /// Create an `OhlcvId` for testing.
    fn ohlcv_id(symbol: SpotPair, period: Period) -> OhlcvId {
        OhlcvId {
            broker: DataBroker::Binance,
            exchange: Exchange::Binance,
            symbol: Symbol::Spot(symbol),
            period,
        }
    }

    /// Owns the simulation data and cursor that a test `MarketView` borrows.
    struct Fixture {
        sim_data: SimulationData,
        cursor: CursorGroup,
    }

    impl Fixture {
        fn view(&self) -> MarketView<'_> {
            MarketView::new(&self.sim_data, &self.cursor)
        }
    }

    impl Fixture {
        /// The first daily episode of the data.
        fn first_episode(&self) -> Episode {
            EpisodeBuilder::new()
                .with_start(self.sim_data.global_open_start())
                .with_length(EpisodeLength::Day)
                .build()
                .unwrap()
        }

        /// Steps the cursor through the real API. Panics if a step does not
        /// move the cursor, because then the test asks for a state the
        /// simulation can never reach.
        fn step(&mut self, ep: Episode, steps: usize) {
            for _ in 0..steps {
                let before = self.cursor.current_ts();
                self.cursor.step(&self.sim_data, ep);
                assert!(
                    self.cursor.current_ts() > before,
                    "Test setup error: the cursor cannot step any further"
                );
            }
        }
    }

    /// Builds a fixture from the given OHLCV data, then takes `steps` real
    /// cursor steps within the first episode.
    ///
    /// After `new` the cursor stands at the first event with no previous
    /// step. Each step moves it to the next event time and makes the old
    /// current time the previous one.
    fn market_view_with_ohlcv(
        ohlcv_data: SortedVecMap<OhlcvId, &[Ohlcv]>,
        steps: usize,
    ) -> Fixture {
        let ohlcv = ohlcv_data
            .into_iter()
            .map(|(id, events)| (id, events.to_vec().into_boxed_slice()))
            .collect();
        let streams = Streams::default().with_ohlcv(ohlcv);
        let sim_data = SimulationDataBuilder::new(streams)
            .build(&EnvConfig::default())
            .unwrap();
        let cursor = CursorGroup::new(&sim_data);
        let mut fixture = Fixture { sim_data, cursor };
        if steps > 0 {
            let ep = fixture.first_episode();
            fixture.step(ep, steps);
        }
        fixture
    }

    // ============================================================================
    // Part 2: view.rs Tests (Business Logic)
    // Focus: PriceCheckableView and ClosePriceView implementations
    // ============================================================================

    // ============================================================================
    // Test: reached_price (Reverse Iteration)
    // Constraint: Must iterate in reverse
    // The view checks if any NEW event (prev_ts < event_ts <= current_ts)
    // hit the price.
    // ============================================================================

    #[test]
    fn test_reached_price_basic_hit() {
        // Simple case: price is within high-low range of a new candle
        let id = ohlcv_id(SpotPair::BtcUsdt, Period::Minute(3));
        let symbol = Symbol::Spot(SpotPair::BtcUsdt);

        let events = vec![
            // Older candle, closes at 00:03. Gives the cursor a previous step.
            ohlcv(
                ts("2025-01-01T00:00:00Z"),
                ts("2025-01-01T00:03:00Z"),
                200.0,
                201.0,
                199.0,
                200.0,
            ),
            // Candle: opens 2025-01-01 00:03, closes 00:06 (available at 00:06)
            // Range: [90, 110]
            ohlcv(
                ts("2025-01-01T00:03:00Z"),
                ts("2025-01-01T00:06:00Z"),
                100.0,
                110.0,
                90.0,
                105.0,
            ),
        ];

        let mut view_data = SortedVecMap::new();
        view_data.insert(id, events.as_slice());

        // previous_ts = 00:03:00, current_ts = 00:06:00 (after one step)
        // The candle point_in_time (00:06) > previous_ts (00:03), so it's "new"
        let fixture = market_view_with_ohlcv(view_data, 1);
        let market_view = fixture.view();

        assert!(
            market_view.reached_price(Price(110.0), symbol, TradeKind::Long),
            "High (110.0) should be reached"
        );
        assert!(
            market_view.reached_price(Price(90.0), symbol, TradeKind::Long),
            "Low (90.0) should be reached"
        );
        assert!(
            market_view.reached_price(Price(100.0), symbol, TradeKind::Long),
            "Price in range (100.0) should be reached"
        );
        assert!(
            !market_view.reached_price(Price(120.0), symbol, TradeKind::Long),
            "Price above high (120.0) should NOT be reached"
        );
        assert!(
            !market_view.reached_price(Price(80.0), symbol, TradeKind::Long),
            "Price below low (80.0) should NOT be reached"
        );
    }

    #[test]
    fn test_reached_price_ignores_old_data() {
        // Edge Case: Old data (events <= last_close_ts) hitting the price must
        // be ignored. This tests the "reverse iteration" logic with
        // `since_ts` filtering.
        let id = ohlcv_id(SpotPair::BtcUsdt, Period::Minute(3));
        let symbol = Symbol::Spot(SpotPair::BtcUsdt);

        let events = vec![
            // OLD candle: available at 00:03:00, contains price 150
            ohlcv(
                ts("2025-02-01T00:00:00Z"),
                ts("2025-02-01T00:03:00Z"),
                100.0,
                150.0, // high = 150
                90.0,
                105.0,
            ),
            // NEW candle: available at 00:06:00, does NOT contain price 150
            ohlcv(
                ts("2025-02-01T00:03:00Z"),
                ts("2025-02-01T00:06:00Z"),
                105.0,
                115.0, // high = 115, low = 95, so 150 is NOT reached
                95.0,
                110.0,
            ),
        ];

        let mut view_data = SortedVecMap::new();
        view_data.insert(id, events.as_slice());

        // previous_ts = 00:03:00, current_ts = 00:06:00
        // Only the second candle (point_in_time 00:06) is "new" (00:06 > 00:03)
        // The first candle (point_in_time 00:03) is "old" (00:03 <= 00:03)
        let fixture = market_view_with_ohlcv(view_data, 1);
        let market_view = fixture.view();

        assert!(
            !market_view.reached_price(Price(150.0), symbol, TradeKind::Long),
            "Price 150 is in OLD candle (<=previous_ts), should be IGNORED"
        );
        assert!(
            market_view.reached_price(Price(115.0), symbol, TradeKind::Long),
            "Price 115 is in NEW candle, should be reached"
        );
    }

    #[test]
    fn test_reached_price_overlapping_candles_3m_vs_5m() {
        // Test: Multiple Timeframe Candles (3m vs 5m) Both Valid
        // Scenario: current_ts is 10:00. Previous was 09:57.
        //
        // 3m Candle: opens 09:57, closes 10:00 (available at 10:00)
        //            Since 10:00 > 09:57:00 (previous_ts), this candle IS new.
        //            Contains price 500.
        //
        // 5m Candle: opens 09:55, closes 10:00 (available at 10:00)
        //            Since 10:00 > 09:57:00 (previous_ts), this candle IS new.
        //            Contains price 200.
        //
        // Both candles have point_in_time <= current_ts, so both are visible.
        // Both candles have point_in_time > previous_ts, so both are "new".
        //
        // The cursor stops at every event time, so both candles are only new
        // in the same step if they close at the same time. An older 3m candle
        // (closes 09:57) gives the cursor its previous step.
        //
        // NOTE: Future data prevention is tested separately in
        // `test_get_slice_hides_future_events`.
        let id_3m = ohlcv_id(SpotPair::BtcUsdt, Period::Minute(3));
        let id_5m = ohlcv_id(SpotPair::BtcUsdt, Period::Minute(5));
        let symbol = Symbol::Spot(SpotPair::BtcUsdt);

        let events_3m = vec![
            // Older 3m candle: closes at 09:57, prices around 100 only
            ohlcv(
                ts("2025-03-01T09:54:00Z"),
                ts("2025-03-01T09:57:00Z"),
                100.0,
                101.0,
                99.0,
                100.0,
            ),
            // 3m candle: [09:57:00, 10:00:00) - half-open interval, 3 minute
            // duration point_in_time = close_timestamp = 10:00:00
            // Since previous_ts = 09:57 and point_in_time = 10:00:00 > 09:57,
            // it IS new Contains price 500
            ohlcv(
                ts("2025-03-01T09:57:00Z"),
                ts("2025-03-01T10:00:00Z"),
                100.0,
                500.0, // high = 500
                90.0,
                105.0,
            ),
        ];

        // 5m candle: [09:55:00, 10:00:00) - half-open interval, 5 minute
        // duration point_in_time = close_timestamp = 10:00:00
        // Since previous_ts = 09:57 and point_in_time = 10:00:00 > 09:57, it IS
        // new Contains price 200
        let events_5m = vec![ohlcv(
            ts("2025-03-01T09:55:00Z"),
            ts("2025-03-01T10:00:00Z"),
            100.0,
            200.0, // high = 200
            90.0,
            105.0,
        )];

        let mut view_data = SortedVecMap::new();
        view_data.insert(id_3m, events_3m.as_slice());
        view_data.insert(id_5m, events_5m.as_slice());

        // One step: previous_ts = 09:57, current_ts = 10:00 to include both
        // candles
        let fixture = market_view_with_ohlcv(view_data, 1);
        let market_view = fixture.view();

        // Both candles are "new" (point_in_time > previous_ts), so both should
        // be checked
        assert!(
            market_view.reached_price(Price(500.0), symbol, TradeKind::Long),
            "3m candle (new) contains 500, should be reached"
        );
        assert!(
            market_view.reached_price(Price(200.0), symbol, TradeKind::Long),
            "5m candle (new) contains 200, should be reached"
        );
    }

    #[test]
    fn test_reached_price_time_boundaries_exact() {
        // Test exact boundary conditions for `since_ts` comparison
        // The filter is: point_in_time() > since_ts (strictly greater)
        let id = ohlcv_id(SpotPair::EthUsdt, Period::Minute(1));
        let symbol = Symbol::Spot(SpotPair::EthUsdt);

        let events = vec![
            // Candle 1: available at EXACTLY previous_ts - should be IGNORED
            // (not strictly greater) Range: [90, 111] - contains price 111
            ohlcv(
                ts("2025-04-01T00:02:00Z"),
                ts("2025-04-01T00:03:00Z"), // point_in_time = 00:03:00
                100.0,
                111.0, // high = 111 (unique price only in this candle)
                90.0,
                105.0,
            ),
            // Candle 2: available at 1 second AFTER previous_ts - should be
            // included Range: [200, 250] - does NOT contain price 111, but
            // contains 222
            ohlcv(
                ts("2025-04-01T00:03:00Z"),
                ts("2025-04-01T00:03:01Z"), // point_in_time = 00:03:01
                210.0,
                250.0, // high = 250
                200.0, // low = 200 (so 111 is NOT in [200, 250])
                222.0,
            ),
        ];

        let mut view_data = SortedVecMap::new();
        view_data.insert(id, events.as_slice());

        // previous_ts = 00:03:00, current_ts = 00:03:01 (after one step)
        // Candle 1: point_in_time (00:03:00) > previous_ts (00:03:00)? NO ->
        // excluded Candle 2: point_in_time (00:03:01) > previous_ts
        // (00:03:00)? YES -> included
        let fixture = market_view_with_ohlcv(view_data, 1);
        let market_view = fixture.view();

        assert!(
            !market_view.reached_price(Price(111.0), symbol, TradeKind::Long),
            "Price 111 is in candle at EXACTLY previous_ts, should be EXCLUDED (not > since_ts)"
        );
        assert!(
            market_view.reached_price(Price(222.0), symbol, TradeKind::Long),
            "Price 222 is in candle 1 second after previous_ts, should be INCLUDED"
        );
    }

    // ==========================================================================
    // Test: try_resolved_close_price
    // Must prioritize recency of the close time, not granularity
    // ==========================================================================

    #[test]
    fn test_try_resolved_close_price_most_recent_wins() {
        // Scenario: 3m candle closes at 08:59. 5m candle closes at 09:59.
        // Current TS is 09:59. The function must return the 5m close
        // price (09:59), ignoring the 3m candle (08:59).
        let id_3m = ohlcv_id(SpotPair::BtcUsdt, Period::Minute(3));
        let id_5m = ohlcv_id(SpotPair::BtcUsdt, Period::Minute(5));
        let symbol = Symbol::Spot(SpotPair::BtcUsdt);

        // 3m closes at 08:59 with close price 950.0
        let events_3m = vec![ohlcv(
            ts("2025-05-01T08:56:00Z"),
            ts("2025-05-01T08:59:00Z"), // close_timestamp = 08:59
            100.0,
            110.0,
            90.0,
            950.0, // close = 950
        )];

        // 5m closes at 09:59 with close price 1000.0 (more recent)
        let events_5m = vec![ohlcv(
            ts("2025-05-01T09:54:00Z"),
            ts("2025-05-01T09:59:00Z"), // close_timestamp = 09:59
            100.0,
            110.0,
            90.0,
            1000.0, // close = 1000
        )];

        let mut view_data = SortedVecMap::new();
        view_data.insert(id_3m, events_3m.as_slice());
        view_data.insert(id_5m, events_5m.as_slice());

        let fixture = market_view_with_ohlcv(view_data, 1);
        let market_view = fixture.view();

        let price = market_view.try_resolved_close_price(symbol).unwrap();
        assert_eq!(
            price,
            Price(1000.0),
            "Should select 5m price (1000.0) because it closed more recently at 09:59"
        );
    }

    #[test]
    fn test_try_resolved_close_price_same_symbol_different_periods() {
        // Multiple candles for the same symbol, different periods, all visible
        // The one with the LATEST close_timestamp wins
        let id_1m = ohlcv_id(SpotPair::BtcUsdt, Period::Minute(1));
        let id_3m = ohlcv_id(SpotPair::BtcUsdt, Period::Minute(3));
        let id_5m = ohlcv_id(SpotPair::BtcUsdt, Period::Minute(5));
        let symbol = Symbol::Spot(SpotPair::BtcUsdt);

        // 1m closes at 09:57 with price 100
        let events_1m = vec![ohlcv(
            ts("2025-06-01T09:56:00Z"),
            ts("2025-06-01T09:57:00Z"),
            100.0,
            110.0,
            90.0,
            100.0,
        )];

        // 3m closes at 09:59 with price 300 (WINNER - most recent)
        let events_3m = vec![ohlcv(
            ts("2025-06-01T09:56:00Z"),
            ts("2025-06-01T09:59:00Z"),
            100.0,
            110.0,
            90.0,
            300.0,
        )];

        // 5m closes at 09:55 with price 500
        let events_5m = vec![ohlcv(
            ts("2025-06-01T09:50:00Z"),
            ts("2025-06-01T09:55:00Z"),
            100.0,
            110.0,
            90.0,
            500.0,
        )];

        let mut view_data = SortedVecMap::new();
        view_data.insert(id_1m, events_1m.as_slice());
        view_data.insert(id_3m, events_3m.as_slice());
        view_data.insert(id_5m, events_5m.as_slice());

        // Two steps: 09:55 -> 09:57 -> 09:59, so all three candles are visible.
        let fixture = market_view_with_ohlcv(view_data, 2);
        let market_view = fixture.view();

        let price = market_view.try_resolved_close_price(symbol).unwrap();
        assert_eq!(
            price,
            Price(300.0),
            "3m candle closing at 09:59 is most recent, should return 300.0"
        );
    }

    #[test]
    fn test_try_resolved_close_price_no_data_error() {
        // Test error when no data available for the symbol
        let symbol = Symbol::Spot(SpotPair::SolUsdt); // No data for this symbol

        let fixture = market_view_with_ohlcv(SortedVecMap::new(), 0);
        let market_view = fixture.view();

        assert!(
            market_view.try_resolved_close_price(symbol).is_err(),
            "Should error when no data available for the symbol"
        );
    }

    // ==========================================================================
    // Test: find_candle
    // ==========================================================================

    #[test]
    fn test_find_candle_exact_boundaries() {
        // Test finding candle with exact timestamp boundaries
        // Candle is [open, close) - open is inclusive, close is exclusive
        let id = ohlcv_id(SpotPair::BtcUsdt, Period::Minute(3));

        let events = vec![
            ohlcv(
                ts("2025-09-01T00:00:00Z"),
                ts("2025-09-01T00:03:00Z"),
                100.0,
                110.0,
                90.0,
                105.0,
            ),
            ohlcv(
                ts("2025-09-01T00:03:00Z"),
                ts("2025-09-01T00:06:00Z"),
                105.0,
                115.0,
                95.0,
                110.0,
            ),
            ohlcv(
                ts("2025-09-01T00:06:00Z"),
                ts("2025-09-01T00:09:00Z"),
                110.0,
                120.0,
                100.0,
                115.0,
            ),
        ];

        let mut view_data = SortedVecMap::new();
        view_data.insert(id, events.as_slice());

        let fixture = market_view_with_ohlcv(view_data, 2);
        let market_view = fixture.view();

        // Timestamp at open should find the candle
        let candle = market_view
            .find_candle(&id, ts("2025-09-01T00:03:00Z"))
            .unwrap();
        assert_eq!(
            candle.close,
            Price(110.0),
            "Should find second candle at open time"
        );

        // Timestamp in middle of candle
        let candle = market_view
            .find_candle(&id, ts("2025-09-01T00:04:30Z"))
            .unwrap();
        assert_eq!(
            candle.close,
            Price(110.0),
            "Should find second candle in middle"
        );

        // Timestamp at close-1ns should still find the candle
        let candle = market_view
            .find_candle(&id, ts("2025-09-01T00:05:59Z"))
            .unwrap();
        assert_eq!(
            candle.close,
            Price(110.0),
            "Should find second candle just before close"
        );

        // Timestamp exactly at close should find NEXT candle (close is
        // exclusive)
        let candle = market_view
            .find_candle(&id, ts("2025-09-01T00:06:00Z"))
            .unwrap();
        assert_eq!(
            candle.close,
            Price(115.0),
            "Close timestamp is exclusive, should find third candle"
        );
    }

    #[test]
    fn test_find_candle_no_match() {
        let id = ohlcv_id(SpotPair::BtcUsdt, Period::Minute(3));

        let events = vec![ohlcv(
            ts("2025-10-01T00:03:00Z"),
            ts("2025-10-01T00:06:00Z"),
            100.0,
            110.0,
            90.0,
            105.0,
        )];

        let mut view_data = SortedVecMap::new();
        view_data.insert(id, events.as_slice());

        let fixture = market_view_with_ohlcv(view_data, 0);
        let market_view = fixture.view();

        // Query before any candle
        let result = market_view.find_candle(&id, ts("2025-10-01T00:00:00Z"));
        assert!(
            result.is_none(),
            "Should return None when no candle covers the timestamp"
        );
    }

    #[test]
    fn test_find_candle_misses_when_candle_is_not_visible_yet_or_in_a_gap() {
        // A candle becomes visible when it closes, and the search must stop at
        // the first candle that ends at or before the timestamp, not scan the
        // whole history.
        let id = ohlcv_id(SpotPair::BtcUsdt, Period::Minute(3));

        let events = vec![
            ohlcv(
                ts("2025-09-01T00:00:00Z"),
                ts("2025-09-01T00:03:00Z"),
                100.0,
                110.0,
                90.0,
                105.0,
            ),
            // Gap: nothing covers 00:03 to 00:06.
            ohlcv(
                ts("2025-09-01T00:06:00Z"),
                ts("2025-09-01T00:09:00Z"),
                105.0,
                115.0,
                95.0,
                110.0,
            ),
            ohlcv(
                ts("2025-09-01T00:09:00Z"),
                ts("2025-09-01T00:12:00Z"),
                110.0,
                120.0,
                100.0,
                115.0,
            ),
        ];

        let mut view_data = SortedVecMap::new();
        view_data.insert(id, events.as_slice());

        // One step: the first two candles are visible, the third is not.
        let fixture = market_view_with_ohlcv(view_data, 1);
        let market_view = fixture.view();

        assert!(
            market_view
                .find_candle(&id, ts("2025-09-01T00:04:00Z"))
                .is_none(),
            "A timestamp in a gap between candles has no candle"
        );
        assert!(
            market_view
                .find_candle(&id, ts("2025-09-01T00:10:00Z"))
                .is_none(),
            "The candle containing the timestamp is not visible before it closes"
        );
        assert_eq!(
            market_view
                .find_candle(&id, ts("2025-09-01T00:01:00Z"))
                .unwrap()
                .close,
            Price(105.0),
            "An older candle is still found after the early stop"
        );
    }

    // ==========================================================================
    // Test: StreamView trait methods
    // ==========================================================================

    #[test]
    fn test_stream_view_last_event() {
        let id = ohlcv_id(SpotPair::BtcUsdt, Period::Minute(3));

        let events = vec![
            ohlcv_simple(ts("2025-11-01T00:00:00Z"), ts("2025-11-01T00:03:00Z")),
            ohlcv_simple(ts("2025-11-01T00:03:00Z"), ts("2025-11-01T00:06:00Z")),
            ohlcv(
                ts("2025-11-01T00:06:00Z"),
                ts("2025-11-01T00:09:00Z"),
                100.0,
                110.0,
                90.0,
                999.0, // unique close price
            ),
        ];

        let mut view_data = SortedVecMap::new();
        view_data.insert(id, events.as_slice());

        let fixture = market_view_with_ohlcv(view_data, 2);
        let market_view = fixture.view();

        let last = market_view.ohlcv().last_event(&id).unwrap();
        assert_eq!(
            last.close,
            Price(999.0),
            "Should return the last event in the slice"
        );
    }

    #[test]
    fn test_stream_view_rev_iter() {
        let id = ohlcv_id(SpotPair::BtcUsdt, Period::Minute(3));

        let events = vec![
            ohlcv(
                ts("2025-12-01T00:00:00Z"),
                ts("2025-12-01T00:03:00Z"),
                100.0,
                110.0,
                90.0,
                111.0,
            ),
            ohlcv(
                ts("2025-12-01T00:03:00Z"),
                ts("2025-12-01T00:06:00Z"),
                100.0,
                110.0,
                90.0,
                222.0,
            ),
            ohlcv(
                ts("2025-12-01T00:06:00Z"),
                ts("2025-12-01T00:09:00Z"),
                100.0,
                110.0,
                90.0,
                333.0,
            ),
        ];

        let mut view_data = SortedVecMap::new();
        view_data.insert(id, events.as_slice());

        let fixture = market_view_with_ohlcv(view_data, 2);
        let market_view = fixture.view();

        let close_prices = market_view
            .ohlcv()
            .rev_iter(&id)
            .unwrap()
            .map(|e| e.close.0)
            .collect::<Vec<f64>>();

        assert_eq!(
            close_prices,
            vec![333.0, 222.0, 111.0],
            "rev_iter should return events in reverse order (newest first)"
        );
    }

    #[test]
    fn test_new_events_since() {
        let id = ohlcv_id(SpotPair::BtcUsdt, Period::Minute(3));

        let events = vec![
            // Old: available at 00:03
            ohlcv(
                ts("2026-01-01T00:00:00Z"),
                ts("2026-01-01T00:03:00Z"),
                100.0,
                110.0,
                90.0,
                111.0,
            ),
            // New: available at 00:06
            ohlcv(
                ts("2026-01-01T00:03:00Z"),
                ts("2026-01-01T00:06:00Z"),
                100.0,
                110.0,
                90.0,
                222.0,
            ),
            // New: available at 00:09
            ohlcv(
                ts("2026-01-01T00:06:00Z"),
                ts("2026-01-01T00:09:00Z"),
                100.0,
                110.0,
                90.0,
                333.0,
            ),
        ];

        let mut view_data = SortedVecMap::new();
        view_data.insert(id, events.as_slice());

        let fixture = market_view_with_ohlcv(view_data, 2);
        let market_view = fixture.view();

        // Query events since 00:03:00 (should exclude the first candle)
        let new_events = market_view
            .ohlcv()
            .new_events_since(&id, Some(ts("2026-01-01T00:03:00Z")))
            .unwrap()
            .map(|e| e.close.0)
            .collect::<Vec<_>>();

        assert_eq!(
            new_events,
            vec![333.0, 222.0],
            "new_events_since should return only events with point_in_time > since_ts, in reverse"
        );
    }

    #[test]
    fn test_previous_timestamp_is_none_at_episode_start() {
        // Edge Case: `advance_to_next_episode` sets `previous_ts` to None, but
        // the visible history is kept, because slices always start at
        // index 0. If `previous_timestamp` handed out an open lower
        // bound instead of None, the first step of every episode would
        // replay the entire history as new events.
        let id = ohlcv_id(SpotPair::BtcUsdt, Period::Minute(3));

        let events = vec![
            // Day 1: the first episode
            ohlcv(
                ts("2026-02-01T00:00:00Z"),
                ts("2026-02-01T00:03:00Z"),
                100.0,
                110.0,
                90.0,
                111.0,
            ),
            ohlcv(
                ts("2026-02-01T00:03:00Z"),
                ts("2026-02-01T00:06:00Z"),
                100.0,
                110.0,
                90.0,
                222.0,
            ),
            // Day 2: the second episode
            ohlcv(
                ts("2026-02-02T00:00:00Z"),
                ts("2026-02-02T00:03:00Z"),
                100.0,
                110.0,
                90.0,
                333.0,
            ),
            ohlcv(
                ts("2026-02-02T00:03:00Z"),
                ts("2026-02-02T00:06:00Z"),
                100.0,
                110.0,
                90.0,
                444.0,
            ),
        ];

        let mut view_data = SortedVecMap::new();
        view_data.insert(id, events.as_slice());

        // Walk through day 1, then start the episode of day 2.
        // previous_ts = None is exactly what the cursor leaves behind on a new
        // episode.
        let mut fixture = market_view_with_ohlcv(view_data, 1);
        let first_ep = fixture.first_episode();
        let second_ep = fixture
            .cursor
            .advance_to_next_episode(&fixture.sim_data, first_ep)
            .unwrap()
            .unwrap();

        let market_view = fixture.view();
        assert_eq!(
            market_view.ohlcv().len(&id),
            3,
            "The history of day 1 stays visible in the new episode"
        );
        assert_eq!(
            market_view.previous_timestamp(),
            None,
            "Without a previous step, previous_timestamp must report None instead of a sentinel"
        );

        // An agent that guards on None correctly treats nothing as new, rather
        // than receiving the full history back.
        let new_events = market_view
            .previous_timestamp()
            .and_then(|prev| market_view.ohlcv().new_events_since(&id, Some(prev)))
            .map_or(0, Iterator::count);

        assert_eq!(
            new_events, 0,
            "On the first step of an episode no event is new, so the history must not be replayed"
        );

        // Once a previous step exists, only the genuinely newer event is
        // returned.
        fixture.step(second_ep, 1);
        let stepped = fixture.view();

        let stepped_events = stepped
            .previous_timestamp()
            .and_then(|prev| stepped.ohlcv().new_events_since(&id, Some(prev)))
            .map_or(0, Iterator::count);

        assert_eq!(
            stepped_events, 1,
            "With a previous step only the events after it are new"
        );
    }

    // ============================================================================
    // Test: No look-ahead
    // The data holds more events than the cursor has reached. The view must
    // only show events up to the current time, never later ones.
    // ============================================================================

    /// Three 3m candles. The cursor stands at the close of the second candle,
    /// so the third candle lies in the future.
    fn look_ahead_fixture() -> (OhlcvId, Fixture) {
        let id = ohlcv_id(SpotPair::BtcUsdt, Period::Minute(3));
        let events = vec![
            ohlcv(
                ts("2026-03-01T00:00:00Z"),
                ts("2026-03-01T00:03:00Z"),
                100.0,
                101.0,
                99.0,
                100.0,
            ),
            ohlcv(
                ts("2026-03-01T00:03:00Z"),
                ts("2026-03-01T00:06:00Z"),
                100.0,
                102.0,
                98.0,
                101.0,
            ),
            // Future candle: must stay hidden.
            ohlcv(
                ts("2026-03-01T00:06:00Z"),
                ts("2026-03-01T00:09:00Z"),
                101.0,
                150.0,
                50.0,
                140.0,
            ),
        ];
        let mut view_data = SortedVecMap::new();
        view_data.insert(id, events.as_slice());
        // One step: the cursor stands at 00:06, the third candle is ahead.
        let fixture = market_view_with_ohlcv(view_data, 1);
        (id, fixture)
    }

    #[test]
    fn test_get_slice_hides_future_events() {
        let (id, fixture) = look_ahead_fixture();
        let market_view = fixture.view();

        assert_eq!(market_view.ohlcv().len(&id), 2);
        assert_eq!(
            market_view.ohlcv().last_event(&id).unwrap().close,
            Price(101.0),
            "The last visible candle is the second one"
        );
    }

    #[test]
    fn test_try_resolved_close_price_ignores_future_events() {
        let (_, fixture) = look_ahead_fixture();
        let market_view = fixture.view();
        let symbol = Symbol::Spot(SpotPair::BtcUsdt);

        assert_eq!(
            market_view.try_resolved_close_price(symbol).unwrap(),
            Price(101.0),
            "Must use the latest visible close, not the future one (140.0)"
        );
    }

    #[test]
    fn test_reached_price_ignores_future_events() {
        let (_, fixture) = look_ahead_fixture();
        let market_view = fixture.view();
        let symbol = Symbol::Spot(SpotPair::BtcUsdt);

        assert!(
            market_view.reached_price(Price(102.0), symbol, TradeKind::Long),
            "The visible new candle reaches 102.0"
        );
        assert!(
            !market_view.reached_price(Price(150.0), symbol, TradeKind::Long),
            "Only the future candle reaches 150.0"
        );
        assert!(
            !market_view.reached_price(Price(50.0), symbol, TradeKind::Long),
            "Only the future candle reaches 50.0"
        );
    }
}
