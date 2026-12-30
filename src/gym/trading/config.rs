// ================================================================================================
// Domain Strong Types (NewTypes)
// ================================================================================================

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use strum::{Display, EnumCount, EnumIter, EnumString, IntoStaticStr};

use crate::{
    data::{
        common::{ProfileAggregation, RiskMetricsConfig},
        domain::{
            AggregatedPrice, ContractMonth, ContractYear, CountryCode, DataBroker,
            EconomicCategory, EconomicEventImpact, Exchange, FutureContract, FutureRoot, Period,
            SessionWindow, SpotPair, Symbol,
        },
        episode::EpisodeLength,
        filter::{EconomicCalendarPolicy, FilterConfig},
        query::{
            EconomicCalendarQuery, OhlcvFutureQuery, OhlcvSpotQuery, TpoFutureQuery, TpoSpotQuery,
            TradesSpotQuery, VolumeProfileSpotQuery,
        },
    },
    error::{ChapatyResult, EnvError},
    gym::InvalidActionPenalty,
    indicator::{
        batch::ohlcv::{BatchOhlcvIndicator, SessionCfg},
        config::SmaWindow,
    },
    transport::source::{DataSource, SourceGroup},
};

// ================================================================================================
// Bias
// ================================================================================================

/// Trade outcome evaluation strategy for ambiguous executions.
///
/// In some market scenarios (e.g., large candles, coarse time resolution),
/// it may be unclear which price level was hit first: entry, stop-loss, or
/// take-profit. `ExecutionBias` defines how such ambiguity should be resolved:
///
/// - `Optimistic`: Favors the agent's outcome (e.g., assumes take-profit was
///   hit first).
/// - `Pessimistic`: Favors conservative assumptions (e.g., assumes stop-loss
///   hit or no profit).
///
/// This is particularly relevant in environments where candles can contain
/// multiple trigger prices.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash, Default)]
pub enum ExecutionBias {
    /// Choose the most favorable outcome for the agent in ambiguous cases.
    Optimistic,

    /// Choose the least favorable outcome for the agent in ambiguous cases.
    ///
    /// This is the default mode to ensure conservative and risk-aware
    /// evaluation.
    #[default]
    Pessimistic,
}

// ================================================================================================
// Preset Environment Configurations
// ================================================================================================

/// Ready-made environment configurations for common trading setups.
///
/// Each variant encodes the exact data source IDs (broker, symbol, period,
/// etc.) required to reproduce the environment. The underlying datasets are
/// publicly available on [Hugging Face](https://huggingface.co/datasets/chapaty/environments) and are strictly
/// tied to your current `chapaty` crate version.
///
/// # Loading from Hugging Face
///
/// Every preset is pre-compiled and available to download directly from the
/// Hugging Face Hub. To load a preset, configure your I/O settings to use
/// `StorageLocation::HuggingFace`.
///
/// Because the dataset files on Hugging Face are named using the snake-case
/// representation of the preset variants, you can conveniently pass
/// `preset.to_string()` as the filename.
///
/// ```rust,no_run
/// # use anyhow::{Context, Result};
/// # use chapaty::prelude::*;
///
/// #[tokio::main]
/// async fn main() -> Result<()> {
///     let preset = EnvPreset::BinanceBtcUsdt1dSma20Sma50;
///
///     // The file on HF is named exactly after the preset (e.g., "binance_btc_usdt1d_sma20_sma50")
///     let file_stem = preset.to_string();
///
///     // Specify Hugging Face as the storage location.
///     // Setting version to `None` automatically binds to your current crate version.
///     let loc = StorageLocation::HuggingFace { version: None };
///     let cfg = IoConfig::new(loc).with_file_stem(&file_stem);
///
///     // Load the environment (downloads and caches locally on the first run)
///     let mut env = chapaty::load(preset, &cfg)
///         .await
///         .context("Failed to load trading environment")?;
///
///     println!("Successfully loaded environment for {}!", preset);
///
///     // env.evaluate_agent(&mut agent)?;
///
///     Ok(())
/// }
/// ```
///
/// # Starter Configurations & Customization
///
/// Presets also serve as excellent baseline configurations. If you want to
/// customize a preset (e.g., modifying the episode length or adding a new risk
/// metric), you can convert it into an [`EnvConfig`] using `.into()` and tweak
/// it to your liking:
///
/// ```rust
/// # use chapaty::prelude::*;
/// let mut config: EnvConfig = EnvPreset::BinanceBtcUsdt1d.into();
/// // Modify the config as needed
/// ```
///
/// **Futures contracts:** Futures presets do not encode a contract month or
/// year in their name. A preset always points to the **front-month** contract
/// (for example `6E` or `ES`), and the contract in its IDs is updated whenever
/// the data is rolled. Read the contract from the IDs listed in each variant's
/// docs.
///
/// **Future Roadmap:** Currently, building a customized `EnvConfig` from
/// scratch via `chapaty::make()` requires you to host your own Chapaty gRPC
/// server for the raw historical data. Once the managed Chapaty API is publicly
/// available, `chapaty::make()` will work out-of-the-box for customized presets
/// without requiring local infrastructure.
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
pub enum EnvPreset {
    /// **BTC/USDT Daily Spot (Binance)**
    ///
    /// A classic daily timeframe environment ideal for trend-following or swing
    /// trading strategies on Bitcoin spot markets.
    ///
    /// # Episode Length
    ///
    /// [`EpisodeLength::Infinite`] (Default)
    ///
    /// # Available IDs
    ///
    /// ```rust
    /// # use chapaty::prelude::*;
    /// let ohlcv_id = OhlcvId {
    ///     broker: DataBroker::Binance,
    ///     exchange: Exchange::Binance,
    ///     symbol: Symbol::Spot(SpotPair::BtcUsdt),
    ///     period: Period::Day(1),
    /// };
    /// ```
    BinanceBtcUsdt1d,

    /// **BTC/USDT + ETH/USDT Daily Spot (Binance)**
    ///
    /// A multi-market daily timeframe environment combining Bitcoin and
    /// Ethereum spot markets, ideal for trend-following or swing trading
    /// strategies across both assets.
    ///
    /// # Episode Length
    ///
    /// [`EpisodeLength::Infinite`] (Default)
    ///
    /// # Available IDs
    ///
    /// ```rust
    /// # use chapaty::prelude::*;
    /// let btc_ohlcv_id = OhlcvId {
    ///     broker: DataBroker::Binance,
    ///     exchange: Exchange::Binance,
    ///     symbol: Symbol::Spot(SpotPair::BtcUsdt),
    ///     period: Period::Day(1),
    /// };
    ///
    /// let eth_ohlcv_id = OhlcvId {
    ///     broker: DataBroker::Binance,
    ///     exchange: Exchange::Binance,
    ///     symbol: Symbol::Spot(SpotPair::EthUsdt),
    ///     period: Period::Day(1),
    /// };
    /// ```
    BinanceBtcUsdt1dEthUsdt1d,

    /// **BTC/USDT Daily Spot (Binance)**
    ///
    /// A classic daily timeframe environment ideal for trend-following or swing
    /// trading strategies on Bitcoin spot markets.
    ///
    /// # Episode Length
    ///
    /// [`EpisodeLength::Infinite`] (Default)
    ///
    /// # Available IDs
    ///
    /// ```rust
    /// # use chapaty::prelude::*;
    /// let ohlcv_id = OhlcvId {
    ///     broker: DataBroker::Binance,
    ///     exchange: Exchange::Binance,
    ///     symbol: Symbol::Spot(SpotPair::BtcUsdt),
    ///     period: Period::Hour(1),
    /// };
    /// ```
    BinanceBtcUsdt1h,

    /// **ETH/USDT Daily Spot (Binance)**
    ///
    /// A classic daily timeframe environment ideal for trend-following or swing
    /// trading strategies on Ethereum spot markets.
    ///
    /// # Episode Length
    ///
    /// [`EpisodeLength::Infinite`] (Default)
    ///
    /// # Available IDs
    ///
    /// ```rust
    /// # use chapaty::prelude::*;
    /// let ohlcv_id = OhlcvId {
    ///     broker: DataBroker::Binance,
    ///     exchange: Exchange::Binance,
    ///     symbol: Symbol::Spot(SpotPair::EthUsdt),
    ///     period: Period::Hour(1),
    /// };
    /// ```
    BinanceEthUsdt1h,

    /// **SOL/USDT Daily Spot (Binance)**
    ///
    /// A classic daily timeframe environment ideal for trend-following or swing
    /// trading strategies on Solana spot markets.
    ///
    /// # Episode Length
    ///
    /// [`EpisodeLength::Infinite`] (Default)
    ///
    /// # Available IDs
    ///
    /// ```rust
    /// # use chapaty::prelude::*;
    /// let ohlcv_id = OhlcvId {
    ///     broker: DataBroker::Binance,
    ///     exchange: Exchange::Binance,
    ///     symbol: Symbol::Spot(SpotPair::SolUsdt),
    ///     period: Period::Hour(1),
    /// };
    /// ```
    BinanceSolUsdt1h,

    /// **XRP/USDT Daily Spot (Binance)**
    ///
    /// A classic daily timeframe environment ideal for trend-following or swing
    /// trading strategies on Ripple spot markets.
    ///
    /// # Episode Length
    ///
    /// [`EpisodeLength::Infinite`] (Default)
    ///
    /// # Available IDs
    ///
    /// ```rust
    /// # use chapaty::prelude::*;
    /// let ohlcv_id = OhlcvId {
    ///     broker: DataBroker::Binance,
    ///     exchange: Exchange::Binance,
    ///     symbol: Symbol::Spot(SpotPair::XrpUsdt),
    ///     period: Period::Hour(1),
    /// };
    /// ```
    BinanceXrpUsdt1h,

    /// **BTC/USDT 1-Minute Spot (Binance)**
    ///
    /// A high-frequency intraday environment for scalping or short-term
    /// momentum strategies on Bitcoin spot markets. Each episode covers a
    /// single trading day.
    ///
    /// # Episode Length
    ///
    /// [`EpisodeLength::Infinite`] (Default)
    ///
    /// # Available IDs
    ///
    /// ```rust
    /// # use chapaty::prelude::*;
    /// let ohlcv_id = OhlcvId {
    ///     broker: DataBroker::Binance,
    ///     exchange: Exchange::Binance,
    ///     symbol: Symbol::Spot(SpotPair::BtcUsdt),
    ///     period: Period::Minute(1),
    /// };
    /// ```
    BinanceBtcUsdt1m,

    /// **BTC/USDT + ETH/USDT 1-Minute Spot (Binance)**
    ///
    /// A multi-market high-frequency intraday environment combining Bitcoin
    /// and Ethereum spot markets, for scalping or short-term momentum
    /// strategies across both assets.
    ///
    /// # Episode Length
    ///
    /// [`EpisodeLength::Infinite`] (Default)
    ///
    /// # Available IDs
    ///
    /// ```rust
    /// # use chapaty::prelude::*;
    /// let btc_ohlcv_id = OhlcvId {
    ///     broker: DataBroker::Binance,
    ///     exchange: Exchange::Binance,
    ///     symbol: Symbol::Spot(SpotPair::BtcUsdt),
    ///     period: Period::Minute(1),
    /// };
    ///
    /// let eth_ohlcv_id = OhlcvId {
    ///     broker: DataBroker::Binance,
    ///     exchange: Exchange::Binance,
    ///     symbol: Symbol::Spot(SpotPair::EthUsdt),
    ///     period: Period::Minute(1),
    /// };
    /// ```
    BinanceBtcUsdt1mEthUsdt1m,

    /// **BTC/USDT 1-Minute + 15-Minute Spot (Binance)**
    ///
    /// A multi-resolution intraday environment combining 1-minute and 15-minute
    /// BTC/USDT OHLCV data. The 15-minute timeframe provides trend context
    /// while the 1-minute timeframe is used for precise entry and exit
    /// timing. Each episode covers a single trading day.
    ///
    /// # Episode Length
    ///
    /// [`EpisodeLength::Infinite`] (Default)
    ///
    /// # Available IDs
    ///
    /// ```rust
    /// # use chapaty::prelude::*;
    /// let ohlcv_1m_id = OhlcvId {
    ///     broker: DataBroker::Binance,
    ///     exchange: Exchange::Binance,
    ///     symbol: Symbol::Spot(SpotPair::BtcUsdt),
    ///     period: Period::Minute(1),
    /// };
    ///
    /// let ohlcv_15m_id = OhlcvId {
    ///     broker: DataBroker::Binance,
    ///     exchange: Exchange::Binance,
    ///     symbol: Symbol::Spot(SpotPair::BtcUsdt),
    ///     period: Period::Minute(15),
    /// };
    /// ```
    BinanceBtcUsdt1m15m,

    /// **EUR/USD 1-Minute + 5-Minute Futures with US Employment News —
    /// Unrestricted (`NinjaTrader`, CME 6E)**
    ///
    /// A multi-resolution intraday environment with 1-minute and 5-minute
    /// EUR/USD futures and US high-impact employment calendar data. The
    /// economic calendar filter policy is
    /// [`EconomicCalendarPolicy::Unrestricted`], meaning **all trading days are
    /// included** regardless of whether an event occurs. The calendar data
    /// is still available to the agent for decision-making.
    ///
    /// # Episode Length
    ///
    /// [`EpisodeLength::Day`]
    ///
    /// # Available IDs
    ///
    /// ```rust
    /// # use chapaty::prelude::*;
    /// let ohlcv_1m_id = OhlcvId {
    ///     broker: DataBroker::NinjaTrader,
    ///     exchange: Exchange::Cme,
    ///     symbol: Symbol::Future(FutureContract {
    ///         root: FutureRoot::EurUsd,
    ///         month: ContractMonth::March,
    ///         year: ContractYear::Y7,
    ///     }),
    ///     period: Period::Minute(1),
    /// };
    ///
    /// let ohlcv_5m_id = OhlcvId {
    ///     broker: DataBroker::NinjaTrader,
    ///     exchange: Exchange::Cme,
    ///     symbol: Symbol::Future(FutureContract {
    ///         root: FutureRoot::EurUsd,
    ///         month: ContractMonth::March,
    ///         year: ContractYear::Y7,
    ///     }),
    ///     period: Period::Minute(5),
    /// };
    ///
    /// let cal_id = EconomicCalendarId {
    ///     broker: DataBroker::InvestingCom,
    ///     data_source: None,
    ///     country_code: Some(CountryCode::Us),
    ///     category: Some(EconomicCategory::Employment),
    ///     importance: Some(EconomicEventImpact::High),
    /// };
    /// ```
    ///
    /// # Filter Policy
    ///
    /// [`EconomicCalendarPolicy::Unrestricted`] — no day-level filtering. All
    /// days in `2008..=2027` are eligible for simulation. The economic
    /// calendar serves as contextual data only.
    NinjaTraderCme6e1m5mUsEmpHigh,

    /// **EUR/USD 1-Minute Futures with US Employment News — Events Only
    /// (`NinjaTrader`, CME 6E)**
    ///
    /// A high-frequency intraday environment for news-driven strategies on
    /// EUR/USD futures, such as breakout or fade entries around scheduled
    /// US employment releases. The economic calendar filter policy is
    /// [`EconomicCalendarPolicy::OnlyWithEvents`], meaning **only days that
    /// contain a matching economic event are simulated**.
    ///
    /// # Episode Length
    ///
    /// [`EpisodeLength::Day`]
    ///
    /// # Available IDs
    ///
    /// ```rust
    /// # use chapaty::prelude::*;
    /// let ohlcv_id = OhlcvId {
    ///     broker: DataBroker::NinjaTrader,
    ///     exchange: Exchange::Cme,
    ///     symbol: Symbol::Future(FutureContract {
    ///         root: FutureRoot::EurUsd,
    ///         month: ContractMonth::March,
    ///         year: ContractYear::Y7,
    ///     }),
    ///     period: Period::Minute(1),
    /// };
    ///
    /// let cal_id = EconomicCalendarId {
    ///     broker: DataBroker::InvestingCom,
    ///     data_source: None,
    ///     country_code: Some(CountryCode::Us),
    ///     category: Some(EconomicCategory::Employment),
    ///     importance: Some(EconomicEventImpact::High),
    /// };
    /// ```
    ///
    /// # Filter Policy
    ///
    /// [`EconomicCalendarPolicy::OnlyWithEvents`] — days without a matching US
    /// Employment (High impact) event are excluded from simulation.
    NinjaTraderCme6e1mUsEmpHighEventsOnly,

    /// **EUR/USD 1-Minute + 5-Minute Futures with US Employment News — Events
    /// Only (`NinjaTrader`, CME 6E)**
    ///
    /// A multi-resolution intraday environment combining 1-minute and 5-minute
    /// futures data for hybrid news strategies that use different
    /// timeframes for entry and confirmation. The economic calendar filter
    /// policy is [`EconomicCalendarPolicy::OnlyWithEvents`], meaning **only
    /// days that contain a matching economic event are simulated**.
    ///
    /// # Episode Length
    ///
    /// [`EpisodeLength::Day`]
    ///
    /// # Available IDs
    ///
    /// ```rust
    /// # use chapaty::prelude::*;
    /// let ohlcv_1m_id = OhlcvId {
    ///     broker: DataBroker::NinjaTrader,
    ///     exchange: Exchange::Cme,
    ///     symbol: Symbol::Future(FutureContract {
    ///         root: FutureRoot::EurUsd,
    ///         month: ContractMonth::March,
    ///         year: ContractYear::Y7,
    ///     }),
    ///     period: Period::Minute(1),
    /// };
    ///
    /// let ohlcv_5m_id = OhlcvId {
    ///     broker: DataBroker::NinjaTrader,
    ///     exchange: Exchange::Cme,
    ///     symbol: Symbol::Future(FutureContract {
    ///         root: FutureRoot::EurUsd,
    ///         month: ContractMonth::March,
    ///         year: ContractYear::Y7,
    ///     }),
    ///     period: Period::Minute(5),
    /// };
    ///
    /// let cal_id = EconomicCalendarId {
    ///     broker: DataBroker::InvestingCom,
    ///     data_source: None,
    ///     country_code: Some(CountryCode::Us),
    ///     category: Some(EconomicCategory::Employment),
    ///     importance: Some(EconomicEventImpact::High),
    /// };
    /// ```
    ///
    /// # Filter Policy
    ///
    /// [`EconomicCalendarPolicy::OnlyWithEvents`] — days without a matching US
    /// Employment (High impact) event are excluded from simulation.
    NinjaTraderCme6e1m5mUsEmpHighEventsOnly,

    /// **EUR/USD 15-Minute Futures (`NinjaTrader`, CME 6E)**
    ///
    /// A medium-frequency intraday environment for price-action strategies on
    /// EUR/USD futures, such as fair value gap setups on the 15-minute
    /// timeframe. All trading days in `2006..=2027` are eligible for
    /// simulation.
    ///
    /// # Episode Length
    ///
    /// [`EpisodeLength::Infinite`] (Default)
    ///
    /// # Available IDs
    ///
    /// ```rust
    /// # use chapaty::prelude::*;
    /// let ohlcv_id = OhlcvId {
    ///     broker: DataBroker::NinjaTrader,
    ///     exchange: Exchange::Cme,
    ///     symbol: Symbol::Future(FutureContract {
    ///         root: FutureRoot::EurUsd,
    ///         month: ContractMonth::March,
    ///         year: ContractYear::Y7,
    ///     }),
    ///     period: Period::Minute(15),
    /// };
    /// ```
    NinjaTraderCme6e15m,

    /// **E-mini S&P 500 1-Minute Futures with US Overnight Range
    /// (`NinjaTrader`, CME ES)**
    ///
    /// A high-frequency intraday environment for opening-range and reversal
    /// strategies on E-mini S&P 500 futures. The 1-minute OHLCV data carries
    /// the US overnight session range (16:00 to 09:30 New York time, priced
    /// with the `HLC3` aggregation), which is available to the agent as soon
    /// as the session closes. All trading days in `2006..=2027` are eligible
    /// for simulation.
    ///
    /// # Episode Length
    ///
    /// [`EpisodeLength::Day`]
    ///
    /// # Available IDs
    ///
    /// ```rust
    /// # use chapaty::prelude::*;
    /// let ohlcv_id = OhlcvId {
    ///     broker: DataBroker::NinjaTrader,
    ///     exchange: Exchange::Cme,
    ///     symbol: Symbol::Future(FutureContract {
    ///         root: FutureRoot::EminiSp500,
    ///         month: ContractMonth::March,
    ///         year: ContractYear::Y7,
    ///     }),
    ///     period: Period::Minute(1),
    /// };
    ///
    /// let session_id = OhlcvSessionId {
    ///     parent: ohlcv_id,
    ///     cfg: SessionCfg {
    ///         window: SessionWindow::us_overnight(),
    ///         price_aggregation: AggregatedPrice::Hlc3,
    ///     },
    /// };
    /// ```
    NinjaTraderCmeEs1mUsOvernightRange,

    /// **BTC/USDT Daily Spot with SMA Crossover (Binance)**
    ///
    /// A daily timeframe environment pre-configured with SMA(20) and SMA(50)
    /// indicators, tailored for moving-average crossover strategies.
    ///
    /// # Episode Length
    ///
    /// [`EpisodeLength::Infinite`] (Default)
    ///
    /// # Available IDs
    ///
    /// ```rust
    /// # use chapaty::prelude::*;
    /// let ohlcv_id = OhlcvId {
    ///     broker: DataBroker::Binance,
    ///     exchange: Exchange::Binance,
    ///     symbol: Symbol::Spot(SpotPair::BtcUsdt),
    ///     period: Period::Day(1),
    /// };
    ///
    /// let fast_sma_id = SmaId {
    ///     parent: ohlcv_id,
    ///     length: SmaWindow(20),
    /// };
    ///
    /// let slow_sma_id = SmaId {
    ///     parent: ohlcv_id,
    ///     length: SmaWindow(50),
    /// };
    /// ```
    BinanceBtcUsdt1dSma20Sma50,

    /// **BTC/USDT 1-Hour + 1-Minute Spot with Daily Volume Profile, 100 USDT
    /// bins (Binance)**
    ///
    /// A multi-resolution spot environment combining 1-hour and 1-minute
    /// BTC/USDT OHLCV data with a daily-aggregated Volume Profile using 100
    /// USDT bin size (10,000 ticks × $0.01 tick size).
    ///
    /// # Episode Length
    ///
    /// [`EpisodeLength::Day`]
    ///
    /// # Available IDs
    ///
    /// ```rust
    /// # use chapaty::prelude::*;
    /// let ohlcv_1h_id = OhlcvId {
    ///     broker: DataBroker::Binance,
    ///     exchange: Exchange::Binance,
    ///     symbol: Symbol::Spot(SpotPair::BtcUsdt),
    ///     period: Period::Hour(1),
    /// };
    ///
    /// let ohlcv_1m_id = OhlcvId {
    ///     broker: DataBroker::Binance,
    ///     exchange: Exchange::Binance,
    ///     symbol: Symbol::Spot(SpotPair::BtcUsdt),
    ///     period: Period::Minute(1),
    /// };
    ///
    /// let vp_id = VolumeProfileId {
    ///     broker: DataBroker::Binance,
    ///     exchange: Exchange::Binance,
    ///     symbol: Symbol::Spot(SpotPair::BtcUsdt),
    ///     aggregation: ProfileAggregation {
    ///         time_frame: Some(Period::Day(1)),
    ///         ticks_per_bin: Some(10_000), // 10,000 ticks × $0.01 = 100 USDT
    ///         ..ProfileAggregation::default()
    ///     },
    /// };
    /// ```
    BinanceBtcUsdt1h1mVolumeProfile1d100Usdt,

    /// **BTC/USDT 1-Hour + 1-Minute Spot with Daily TPO Profile, 1 USDT bins
    /// (Binance)**
    ///
    /// A multi-resolution spot environment combining 1-hour and 1-minute
    /// BTC/USDT OHLCV data with a daily-aggregated TPO (Market Profile)
    /// using 1 USDT bin size (100 ticks × $0.01 tick size).
    ///
    /// # Episode Length
    ///
    /// [`EpisodeLength::Day`]
    ///
    /// # Available IDs
    ///
    /// ```rust
    /// # use chapaty::prelude::*;
    /// let ohlcv_1h_id = OhlcvId {
    ///     broker: DataBroker::Binance,
    ///     exchange: Exchange::Binance,
    ///     symbol: Symbol::Spot(SpotPair::BtcUsdt),
    ///     period: Period::Hour(1),
    /// };
    ///
    /// let ohlcv_1m_id = OhlcvId {
    ///     broker: DataBroker::Binance,
    ///     exchange: Exchange::Binance,
    ///     symbol: Symbol::Spot(SpotPair::BtcUsdt),
    ///     period: Period::Minute(1),
    /// };
    ///
    /// let tpo_id = TpoId {
    ///     broker: DataBroker::Binance,
    ///     exchange: Exchange::Binance,
    ///     symbol: Symbol::Spot(SpotPair::BtcUsdt),
    ///     aggregation: ProfileAggregation {
    ///         time_frame: Some(Period::Day(1)),
    ///         ticks_per_bin: Some(100), // 100 ticks × $0.01 = 1 USDT
    ///         ..ProfileAggregation::default()
    ///     },
    /// };
    /// ```
    BinanceBtcUsdt1h1mTpo1d1Usdt,

    /// **EUR/USD 1-Minute Futures with Daily TPO Profile (`NinjaTrader`, CME
    /// 6E)**
    ///
    /// An intraday futures environment with 1-minute EUR/USD OHLCV data and a
    /// daily-aggregated TPO (Market Profile) using tick-level bin size
    /// (1 tick = 0.00005).
    ///
    /// # Episode Length
    ///
    /// [`EpisodeLength::Day`]
    ///
    /// # Available IDs
    ///
    /// ```rust
    /// # use chapaty::prelude::*;
    /// let ohlcv_id = OhlcvId {
    ///     broker: DataBroker::NinjaTrader,
    ///     exchange: Exchange::Cme,
    ///     symbol: Symbol::Future(FutureContract {
    ///         root: FutureRoot::EurUsd,
    ///         month: ContractMonth::March,
    ///         year: ContractYear::Y7,
    ///     }),
    ///     period: Period::Minute(1),
    /// };
    ///
    /// let tpo_id = TpoId {
    ///     broker: DataBroker::NinjaTrader,
    ///     exchange: Exchange::Cme,
    ///     symbol: Symbol::Future(FutureContract {
    ///         root: FutureRoot::EurUsd,
    ///         month: ContractMonth::March,
    ///         year: ContractYear::Y7,
    ///     }),
    ///     aggregation: ProfileAggregation {
    ///         time_frame: Some(Period::Day(1)),
    ///         ..ProfileAggregation::default()
    ///     },
    /// };
    /// ```
    NinjaTraderCme6e1mTpo1d,

    /// **Gold Daily Futures (`NinjaTrader`, CME GC)**
    ///
    /// A daily timeframe environment for trend-following and swing trading
    /// strategies on gold futures. All trading days in `2006..=2027` are
    /// eligible for simulation.
    ///
    /// # Episode Length
    ///
    /// [`EpisodeLength::Infinite`] (Default)
    ///
    /// # Available IDs
    ///
    /// ```rust
    /// # use chapaty::prelude::*;
    /// let ohlcv_id = OhlcvId {
    ///     broker: DataBroker::NinjaTrader,
    ///     exchange: Exchange::Cme,
    ///     symbol: Symbol::Future(FutureContract {
    ///         root: FutureRoot::Gold,
    ///         month: ContractMonth::February,
    ///         year: ContractYear::Y7,
    ///     }),
    ///     period: Period::Day(1),
    /// };
    /// ```
    NinjaTraderCmeGc1d,
}

impl From<EnvPreset> for EnvConfig {
    #[expect(
        clippy::similar_names,
        reason = "preset construction binds many closely related source and config variables that are clearer with their natural names"
    )]
    #[expect(
        clippy::too_many_lines,
        reason = "builds the full environment configuration for a preset in one declarative block"
    )]
    fn from(preset: EnvPreset) -> Self {
        let source = DataSource::Hosted;
        match preset {
            EnvPreset::BinanceBtcUsdt1d => {
                let market_config = OhlcvSpotQuery {
                    broker: DataBroker::Binance,
                    symbol: Symbol::Spot(SpotPair::BtcUsdt),
                    period: Period::Day(1),
                    batch_size: 1000,
                    exchange: Some(Exchange::Binance),
                    indicators: Vec::new(),
                };
                let allowed_years = (2017..=2027).collect::<BTreeSet<_>>();
                let filter = FilterConfig {
                    allowed_years: Some(allowed_years),
                    ..FilterConfig::default()
                };
                Self::default()
                    .add_ohlcv_spot(source, market_config)
                    .with_episode_length(EpisodeLength::Infinite)
                    .with_filter_config(filter)
            }
            EnvPreset::BinanceBtcUsdt1dEthUsdt1d => {
                let btc_config = OhlcvSpotQuery {
                    broker: DataBroker::Binance,
                    symbol: Symbol::Spot(SpotPair::BtcUsdt),
                    period: Period::Day(1),
                    batch_size: 1000,
                    exchange: Some(Exchange::Binance),
                    indicators: Vec::new(),
                };
                let eth_config = OhlcvSpotQuery {
                    broker: DataBroker::Binance,
                    symbol: Symbol::Spot(SpotPair::EthUsdt),
                    period: Period::Day(1),
                    batch_size: 1000,
                    exchange: Some(Exchange::Binance),
                    indicators: Vec::new(),
                };
                let allowed_years = (2017..=2027).collect::<BTreeSet<_>>();
                let filter = FilterConfig {
                    allowed_years: Some(allowed_years),
                    ..FilterConfig::default()
                };
                Self::default()
                    .add_ohlcv_spot(source.clone(), btc_config)
                    .add_ohlcv_spot(source, eth_config)
                    .with_episode_length(EpisodeLength::Infinite)
                    .with_filter_config(filter)
            }
            EnvPreset::BinanceBtcUsdt1h => {
                let market_config = OhlcvSpotQuery {
                    broker: DataBroker::Binance,
                    symbol: Symbol::Spot(SpotPair::BtcUsdt),
                    period: Period::Hour(1),
                    batch_size: 1000,
                    exchange: Some(Exchange::Binance),
                    indicators: Vec::new(),
                };
                let allowed_years = (2017..=2027).collect::<BTreeSet<_>>();
                let filter = FilterConfig {
                    allowed_years: Some(allowed_years),
                    ..FilterConfig::default()
                };
                Self::default()
                    .add_ohlcv_spot(source, market_config)
                    .with_episode_length(EpisodeLength::Infinite)
                    .with_filter_config(filter)
            }
            EnvPreset::BinanceEthUsdt1h => {
                let market_config = OhlcvSpotQuery {
                    broker: DataBroker::Binance,
                    symbol: Symbol::Spot(SpotPair::EthUsdt),
                    period: Period::Hour(1),
                    batch_size: 1000,
                    exchange: Some(Exchange::Binance),
                    indicators: Vec::new(),
                };
                let allowed_years = (2017..=2027).collect::<BTreeSet<_>>();
                let filter = FilterConfig {
                    allowed_years: Some(allowed_years),
                    ..FilterConfig::default()
                };
                Self::default()
                    .add_ohlcv_spot(source, market_config)
                    .with_episode_length(EpisodeLength::Infinite)
                    .with_filter_config(filter)
            }
            EnvPreset::BinanceSolUsdt1h => {
                let market_config = OhlcvSpotQuery {
                    broker: DataBroker::Binance,
                    symbol: Symbol::Spot(SpotPair::SolUsdt),
                    period: Period::Hour(1),
                    batch_size: 1000,
                    exchange: Some(Exchange::Binance),
                    indicators: Vec::new(),
                };
                let allowed_years = (2017..=2027).collect::<BTreeSet<_>>();
                let filter = FilterConfig {
                    allowed_years: Some(allowed_years),
                    ..FilterConfig::default()
                };
                Self::default()
                    .add_ohlcv_spot(source, market_config)
                    .with_episode_length(EpisodeLength::Infinite)
                    .with_filter_config(filter)
            }
            EnvPreset::BinanceXrpUsdt1h => {
                let market_config = OhlcvSpotQuery {
                    broker: DataBroker::Binance,
                    symbol: Symbol::Spot(SpotPair::XrpUsdt),
                    period: Period::Hour(1),
                    batch_size: 1000,
                    exchange: Some(Exchange::Binance),
                    indicators: Vec::new(),
                };
                let allowed_years = (2017..=2027).collect::<BTreeSet<_>>();
                let filter = FilterConfig {
                    allowed_years: Some(allowed_years),
                    ..FilterConfig::default()
                };
                Self::default()
                    .add_ohlcv_spot(source, market_config)
                    .with_episode_length(EpisodeLength::Infinite)
                    .with_filter_config(filter)
            }
            EnvPreset::BinanceBtcUsdt1m => {
                let market_config = OhlcvSpotQuery {
                    broker: DataBroker::Binance,
                    symbol: Symbol::Spot(SpotPair::BtcUsdt),
                    period: Period::Minute(1),
                    batch_size: 1000,
                    exchange: Some(Exchange::Binance),
                    indicators: Vec::new(),
                };
                let filter = FilterConfig {
                    allowed_years: Some((2017..=2027).collect::<BTreeSet<_>>()),
                    ..FilterConfig::default()
                };
                Self::default()
                    .add_ohlcv_spot(source, market_config)
                    .with_episode_length(EpisodeLength::Infinite)
                    .with_filter_config(filter)
            }
            EnvPreset::BinanceBtcUsdt1mEthUsdt1m => {
                let btc_config = OhlcvSpotQuery {
                    broker: DataBroker::Binance,
                    symbol: Symbol::Spot(SpotPair::BtcUsdt),
                    period: Period::Minute(1),
                    batch_size: 1000,
                    exchange: Some(Exchange::Binance),
                    indicators: Vec::new(),
                };
                let eth_config = OhlcvSpotQuery {
                    broker: DataBroker::Binance,
                    symbol: Symbol::Spot(SpotPair::EthUsdt),
                    period: Period::Minute(1),
                    batch_size: 1000,
                    exchange: Some(Exchange::Binance),
                    indicators: Vec::new(),
                };
                let filter = FilterConfig {
                    allowed_years: Some((2017..=2027).collect::<BTreeSet<_>>()),
                    ..FilterConfig::default()
                };
                Self::default()
                    .add_ohlcv_spot(source.clone(), btc_config)
                    .add_ohlcv_spot(source, eth_config)
                    .with_episode_length(EpisodeLength::Infinite)
                    .with_filter_config(filter)
            }
            EnvPreset::BinanceBtcUsdt1m15m => {
                let ohlcv_1m = OhlcvSpotQuery {
                    broker: DataBroker::Binance,
                    symbol: Symbol::Spot(SpotPair::BtcUsdt),
                    exchange: Some(Exchange::Binance),
                    period: Period::Minute(1),
                    batch_size: 1000,
                    indicators: Vec::new(),
                };
                let ohlcv_15m = OhlcvSpotQuery {
                    broker: DataBroker::Binance,
                    symbol: Symbol::Spot(SpotPair::BtcUsdt),
                    exchange: Some(Exchange::Binance),
                    period: Period::Minute(15),
                    batch_size: 1000,
                    indicators: Vec::new(),
                };
                let filter = FilterConfig {
                    allowed_years: Some((2017..=2027).collect::<BTreeSet<_>>()),
                    ..FilterConfig::default()
                };
                Self::default()
                    .add_ohlcv_spot(source.clone(), ohlcv_1m)
                    .add_ohlcv_spot(source, ohlcv_15m)
                    .with_episode_length(EpisodeLength::Infinite)
                    .with_filter_config(filter)
            }
            EnvPreset::NinjaTraderCme6e1m5mUsEmpHigh => {
                let ohlcv_1m = OhlcvFutureQuery {
                    broker: DataBroker::NinjaTrader,
                    symbol: Symbol::Future(FutureContract {
                        root: FutureRoot::EurUsd,
                        month: ContractMonth::March,
                        year: ContractYear::Y7,
                    }),
                    exchange: Some(Exchange::Cme),
                    period: Period::Minute(1),
                    batch_size: 1000,
                    indicators: vec![],
                };
                let ohlcv_5m = OhlcvFutureQuery {
                    broker: DataBroker::NinjaTrader,
                    symbol: Symbol::Future(FutureContract {
                        root: FutureRoot::EurUsd,
                        month: ContractMonth::March,
                        year: ContractYear::Y7,
                    }),
                    exchange: Some(Exchange::Cme),
                    period: Period::Minute(5),
                    batch_size: 1000,
                    indicators: vec![],
                };
                let calendar = EconomicCalendarQuery {
                    broker: DataBroker::InvestingCom,
                    data_source: None,
                    country_code: Some(CountryCode::Us),
                    category: Some(EconomicCategory::Employment),
                    importance: Some(EconomicEventImpact::High),
                    batch_size: 1000,
                };
                let filter = FilterConfig {
                    allowed_years: Some((2008..=2027).collect::<BTreeSet<_>>()),
                    ..FilterConfig::default()
                };
                Self::default()
                    .add_ohlcv_future(source.clone(), ohlcv_1m)
                    .add_ohlcv_future(source.clone(), ohlcv_5m)
                    .with_episode_length(EpisodeLength::Day)
                    .with_filter_config(filter)
                    .add_economic_calendar(source, calendar)
                    .with_trade_hint(4)
            }
            EnvPreset::NinjaTraderCme6e1mUsEmpHighEventsOnly => {
                let ohlcv = OhlcvFutureQuery {
                    broker: DataBroker::NinjaTrader,
                    symbol: Symbol::Future(FutureContract {
                        root: FutureRoot::EurUsd,
                        month: ContractMonth::March,
                        year: ContractYear::Y7,
                    }),
                    exchange: Some(Exchange::Cme),
                    period: Period::Minute(1),
                    batch_size: 1000,
                    indicators: vec![],
                };
                let calendar = EconomicCalendarQuery {
                    broker: DataBroker::InvestingCom,
                    data_source: None,
                    country_code: Some(CountryCode::Us),
                    category: Some(EconomicCategory::Employment),
                    importance: Some(EconomicEventImpact::High),
                    batch_size: 1000,
                };
                let filter = FilterConfig {
                    allowed_years: Some((2008..=2027).collect::<BTreeSet<_>>()),
                    economic_news_policy: Some(EconomicCalendarPolicy::OnlyWithEvents),
                    ..FilterConfig::default()
                };
                Self::default()
                    .add_ohlcv_future(source.clone(), ohlcv)
                    .with_episode_length(EpisodeLength::Day)
                    .with_filter_config(filter)
                    .add_economic_calendar(source, calendar)
                    .with_trade_hint(2)
            }
            EnvPreset::NinjaTraderCme6e1m5mUsEmpHighEventsOnly => {
                let ohlcv_1m = OhlcvFutureQuery {
                    broker: DataBroker::NinjaTrader,
                    symbol: Symbol::Future(FutureContract {
                        root: FutureRoot::EurUsd,
                        month: ContractMonth::March,
                        year: ContractYear::Y7,
                    }),
                    exchange: Some(Exchange::Cme),
                    period: Period::Minute(1),
                    batch_size: 1000,
                    indicators: vec![],
                };
                let ohlcv_5m = OhlcvFutureQuery {
                    broker: DataBroker::NinjaTrader,
                    symbol: Symbol::Future(FutureContract {
                        root: FutureRoot::EurUsd,
                        month: ContractMonth::March,
                        year: ContractYear::Y7,
                    }),
                    exchange: Some(Exchange::Cme),
                    period: Period::Minute(5),
                    batch_size: 1000,
                    indicators: vec![],
                };
                let calendar = EconomicCalendarQuery {
                    broker: DataBroker::InvestingCom,
                    data_source: None,
                    country_code: Some(CountryCode::Us),
                    category: Some(EconomicCategory::Employment),
                    importance: Some(EconomicEventImpact::High),
                    batch_size: 1000,
                };
                let filter = FilterConfig {
                    allowed_years: Some((2008..=2027).collect::<BTreeSet<_>>()),
                    economic_news_policy: Some(EconomicCalendarPolicy::OnlyWithEvents),
                    ..FilterConfig::default()
                };
                Self::default()
                    .add_ohlcv_future(source.clone(), ohlcv_1m)
                    .add_ohlcv_future(source.clone(), ohlcv_5m)
                    .with_episode_length(EpisodeLength::Day)
                    .with_filter_config(filter)
                    .add_economic_calendar(source, calendar)
                    .with_trade_hint(4)
            }
            EnvPreset::NinjaTraderCme6e15m => {
                let ohlcv = OhlcvFutureQuery {
                    broker: DataBroker::NinjaTrader,
                    symbol: Symbol::Future(FutureContract {
                        root: FutureRoot::EurUsd,
                        month: ContractMonth::March,
                        year: ContractYear::Y7,
                    }),
                    exchange: Some(Exchange::Cme),
                    period: Period::Minute(15),
                    batch_size: 1000,
                    indicators: vec![],
                };
                let filter = FilterConfig {
                    allowed_years: Some((2006..=2027).collect::<BTreeSet<_>>()),
                    ..FilterConfig::default()
                };
                Self::default()
                    .add_ohlcv_future(source, ohlcv)
                    .with_episode_length(EpisodeLength::Infinite)
                    .with_filter_config(filter)
                    .with_trade_hint(1)
            }
            EnvPreset::NinjaTraderCmeEs1mUsOvernightRange => {
                let session = SessionCfg {
                    window: SessionWindow::us_overnight(),
                    price_aggregation: AggregatedPrice::Hlc3,
                };
                let ohlcv = OhlcvFutureQuery {
                    broker: DataBroker::NinjaTrader,
                    symbol: Symbol::Future(FutureContract {
                        root: FutureRoot::EminiSp500,
                        month: ContractMonth::March,
                        year: ContractYear::Y7,
                    }),
                    exchange: Some(Exchange::Cme),
                    period: Period::Minute(1),
                    batch_size: 1000,
                    indicators: vec![BatchOhlcvIndicator::OvernightRange(session)],
                };
                let filter = FilterConfig {
                    allowed_years: Some((2006..=2027).collect::<BTreeSet<_>>()),
                    ..FilterConfig::default()
                };
                Self::default()
                    .add_ohlcv_future(source, ohlcv)
                    .with_episode_length(EpisodeLength::Day)
                    .with_filter_config(filter)
                    .with_trade_hint(2)
            }
            EnvPreset::BinanceBtcUsdt1dSma20Sma50 => {
                let market_config = OhlcvSpotQuery {
                    broker: DataBroker::Binance,
                    symbol: Symbol::Spot(SpotPair::BtcUsdt),
                    exchange: Some(Exchange::Binance),
                    period: Period::Day(1),
                    batch_size: 1000,
                    indicators: vec![
                        BatchOhlcvIndicator::Sma(SmaWindow(20)),
                        BatchOhlcvIndicator::Sma(SmaWindow(50)),
                    ],
                };
                let filter = FilterConfig {
                    allowed_years: Some((2017..=2027).collect::<BTreeSet<_>>()),
                    ..FilterConfig::default()
                };
                Self::default()
                    .add_ohlcv_spot(source, market_config)
                    .with_episode_length(EpisodeLength::Infinite)
                    .with_filter_config(filter)
            }
            EnvPreset::BinanceBtcUsdt1h1mVolumeProfile1d100Usdt => {
                let ohlcv_1h = OhlcvSpotQuery {
                    broker: DataBroker::Binance,
                    symbol: Symbol::Spot(SpotPair::BtcUsdt),
                    exchange: Some(Exchange::Binance),
                    period: Period::Hour(1),
                    batch_size: 1000,
                    indicators: vec![],
                };
                let ohlcv_1m = OhlcvSpotQuery {
                    broker: DataBroker::Binance,
                    symbol: Symbol::Spot(SpotPair::BtcUsdt),
                    exchange: Some(Exchange::Binance),
                    period: Period::Minute(1),
                    batch_size: 1000,
                    indicators: vec![],
                };
                let vp = VolumeProfileSpotQuery {
                    broker: DataBroker::Binance,
                    symbol: Symbol::Spot(SpotPair::BtcUsdt),
                    exchange: Some(Exchange::Binance),
                    aggregation: Some(ProfileAggregation {
                        time_frame: Some(Period::Day(1)),
                        ticks_per_bin: Some(10_000),
                        ..ProfileAggregation::default()
                    }),
                    batch_size: 1000,
                };
                let filter = FilterConfig {
                    allowed_years: Some((2017..=2027).collect::<BTreeSet<_>>()),
                    ..FilterConfig::default()
                };
                Self::default()
                    .add_ohlcv_spot(source.clone(), ohlcv_1h)
                    .add_ohlcv_spot(source.clone(), ohlcv_1m)
                    .add_volume_profile_spot(source, vp)
                    .with_episode_length(EpisodeLength::Day)
                    .with_filter_config(filter)
            }
            EnvPreset::BinanceBtcUsdt1h1mTpo1d1Usdt => {
                let ohlcv_1h = OhlcvSpotQuery {
                    broker: DataBroker::Binance,
                    symbol: Symbol::Spot(SpotPair::BtcUsdt),
                    exchange: Some(Exchange::Binance),
                    period: Period::Hour(1),
                    batch_size: 1000,
                    indicators: vec![],
                };
                let ohlcv_1m = OhlcvSpotQuery {
                    broker: DataBroker::Binance,
                    symbol: Symbol::Spot(SpotPair::BtcUsdt),
                    exchange: Some(Exchange::Binance),
                    period: Period::Minute(1),
                    batch_size: 1000,
                    indicators: vec![],
                };
                let tpo = TpoSpotQuery {
                    broker: DataBroker::Binance,
                    symbol: Symbol::Spot(SpotPair::BtcUsdt),
                    exchange: Some(Exchange::Binance),
                    aggregation: Some(ProfileAggregation {
                        time_frame: Some(Period::Day(1)),
                        ticks_per_bin: Some(100),
                        ..ProfileAggregation::default()
                    }),
                    batch_size: 1000,
                };
                let filter = FilterConfig {
                    allowed_years: Some((2017..=2027).collect::<BTreeSet<_>>()),
                    ..FilterConfig::default()
                };
                Self::default()
                    .add_ohlcv_spot(source.clone(), ohlcv_1h)
                    .add_ohlcv_spot(source.clone(), ohlcv_1m)
                    .add_tpo_spot(source, tpo)
                    .with_episode_length(EpisodeLength::Day)
                    .with_filter_config(filter)
            }
            EnvPreset::NinjaTraderCme6e1mTpo1d => {
                let ohlcv = OhlcvFutureQuery {
                    broker: DataBroker::NinjaTrader,
                    symbol: Symbol::Future(FutureContract {
                        root: FutureRoot::EurUsd,
                        month: ContractMonth::March,
                        year: ContractYear::Y7,
                    }),
                    exchange: Some(Exchange::Cme),
                    period: Period::Minute(1),
                    batch_size: 1000,
                    indicators: vec![],
                };
                let tpo = TpoFutureQuery {
                    broker: DataBroker::NinjaTrader,
                    symbol: Symbol::Future(FutureContract {
                        root: FutureRoot::EurUsd,
                        month: ContractMonth::March,
                        year: ContractYear::Y7,
                    }),
                    exchange: Some(Exchange::Cme),
                    aggregation: Some(ProfileAggregation {
                        time_frame: Some(Period::Day(1)),
                        ..ProfileAggregation::default()
                    }),
                    batch_size: 1000,
                };
                let filter = FilterConfig {
                    allowed_years: Some((2006..=2027).collect::<BTreeSet<_>>()),
                    ..FilterConfig::default()
                };
                Self::default()
                    .add_ohlcv_future(source.clone(), ohlcv)
                    .add_tpo_future(source, tpo)
                    .with_episode_length(EpisodeLength::Day)
                    .with_filter_config(filter)
            }
            EnvPreset::NinjaTraderCmeGc1d => {
                let ohlcv = OhlcvFutureQuery {
                    broker: DataBroker::NinjaTrader,
                    symbol: Symbol::Future(FutureContract {
                        root: FutureRoot::Gold,
                        month: ContractMonth::February,
                        year: ContractYear::Y7,
                    }),
                    exchange: Some(Exchange::Cme),
                    period: Period::Day(1),
                    batch_size: 1000,
                    indicators: vec![],
                };
                let filter = FilterConfig {
                    allowed_years: Some((2006..=2027).collect::<BTreeSet<_>>()),
                    ..FilterConfig::default()
                };
                Self::default()
                    .add_ohlcv_future(source, ohlcv)
                    .with_episode_length(EpisodeLength::Infinite)
                    .with_filter_config(filter)
                    .with_trade_hint(1)
            }
        }
    }
}

/// Configuration blueprint for building a trading environment.
///
/// Specifies market data streams, technical indicators, economic events,
/// and simulation parameters needed to construct an Environment.
///
/// # Core Components
///
/// **Market Data (with optional indicators):**
/// - `ohlcv_spot`, `ohlcv_future`: Candlestick data with attached technical
///   indicators
/// - `trade_spot`: Trade-level execution data
///
/// **Profile Data (external):**
/// - `tpo_spot`, `tpo_future`: Time Price Opportunity / Market Profile
/// - `volume_profile_spot`: Volume distribution by price level
///
/// **External Data:**
/// - `economic_calendar`: Economic events and news releases
///
/// **Processing Pipelines:**
/// - `filter_config`: Pre-filter raw data
///
/// **Simulation Settings:**
/// - `episode_length`: Maximum trade duration
/// - `trade_hint`: Buffer size optimization
/// - `risk_metrics_cfg`: Sharpe ratio and risk calculations
/// - `invalid_action_penalty`: Penalty for invalid actions
#[derive(Clone, Serialize)]
pub struct EnvConfig {
    // ========================================================================
    // Market Data (RPC) + Computed Indicators
    // ========================================================================
    /// OHLCV data from spot markets, optionally with technical indicators.
    ohlcv_spot: Vec<SourceGroup<OhlcvSpotQuery>>,

    /// OHLCV data from futures markets, optionally with technical indicators.
    ohlcv_future: Vec<SourceGroup<OhlcvFutureQuery>>,

    /// Trade-level trade execution data.
    trades_spot: Vec<SourceGroup<TradesSpotQuery>>,

    // ========================================================================
    // Profile Data (External RPC)
    // ========================================================================
    /// Time Price Opportunity (Market Profile) data for spot markets.
    tpo_spot: Vec<SourceGroup<TpoSpotQuery>>,

    /// Time Price Opportunity (Market Profile) data for futures markets.
    tpo_future: Vec<SourceGroup<TpoFutureQuery>>,

    /// Volume Profile data for spot markets.
    volume_profile_spot: Vec<SourceGroup<VolumeProfileSpotQuery>>,

    // ========================================================================
    // External Event Data
    // ========================================================================
    /// Economic calendar events and news releases.
    economic_calendar: Vec<SourceGroup<EconomicCalendarQuery>>,

    // ========================================================================
    // Processing Pipelines
    // ========================================================================
    /// Optional data filtering configuration.
    filter_config: Option<FilterConfig>,

    // ========================================================================
    // Simulation Parameters
    // ========================================================================
    /// How long an episode lasts, see [`EpisodeLength`].
    episode_length: EpisodeLength,

    /// Risk metrics calculation settings.
    risk_metrics_cfg: RiskMetricsConfig,

    // === Invariants ===
    /// Expected trades per episode for buffer preallocation (max: 32).
    trade_hint: usize,

    /// Penalty applied for invalid actions (must be <= 0 and defaults to
    /// -100.0).
    invalid_action_penalty: InvalidActionPenalty,
}

impl Default for EnvConfig {
    fn default() -> Self {
        Self {
            ohlcv_spot: Vec::new(),
            ohlcv_future: Vec::new(),
            trades_spot: Vec::new(),
            tpo_spot: Vec::new(),
            tpo_future: Vec::new(),
            volume_profile_spot: Vec::new(),
            economic_calendar: Vec::new(),
            filter_config: None,

            episode_length: EpisodeLength::default(),
            risk_metrics_cfg: RiskMetricsConfig::default(),
            trade_hint: 2,
            invalid_action_penalty: InvalidActionPenalty::default(),
        }
    }
}

// ================================================================================================
// Builder Methods - Market Data
// ================================================================================================

impl EnvConfig {
    /// Adds OHLCV spot market data from a specific source.
    #[must_use]
    pub fn add_ohlcv_spot(self, source: DataSource, config: OhlcvSpotQuery) -> Self {
        Self {
            ohlcv_spot: update_source_group(self.ohlcv_spot, source, config),
            ..self
        }
    }

    /// Adds OHLCV futures market data from a specific source.
    #[must_use]
    pub fn add_ohlcv_future(self, source: DataSource, config: OhlcvFutureQuery) -> Self {
        Self {
            ohlcv_future: update_source_group(self.ohlcv_future, source, config),
            ..self
        }
    }

    /// Adds trade-level spot market data from a specific source.
    #[must_use]
    pub fn add_trades_spot(self, source: DataSource, config: TradesSpotQuery) -> Self {
        Self {
            trades_spot: update_source_group(self.trades_spot, source, config),
            ..self
        }
    }

    /// Adds TPO (Market Profile) spot data from a specific source.
    #[must_use]
    pub fn add_tpo_spot(self, source: DataSource, config: TpoSpotQuery) -> Self {
        Self {
            tpo_spot: update_source_group(self.tpo_spot, source, config),
            ..self
        }
    }

    /// Adds TPO (Market Profile) futures data from a specific source.
    #[must_use]
    pub fn add_tpo_future(self, source: DataSource, config: TpoFutureQuery) -> Self {
        Self {
            tpo_future: update_source_group(self.tpo_future, source, config),
            ..self
        }
    }

    /// Adds Volume Profile spot data from a specific source.
    #[must_use]
    pub fn add_volume_profile_spot(
        self,
        source: DataSource,
        config: VolumeProfileSpotQuery,
    ) -> Self {
        Self {
            volume_profile_spot: update_source_group(self.volume_profile_spot, source, config),
            ..self
        }
    }

    /// Adds economic calendar events from a specific source.
    #[must_use]
    pub fn add_economic_calendar(self, source: DataSource, config: EconomicCalendarQuery) -> Self {
        Self {
            economic_calendar: update_source_group(self.economic_calendar, source, config),
            ..self
        }
    }
}

// ================================================================================================
// Builder Methods - Processing & Simulation
// ================================================================================================

impl EnvConfig {
    /// Sets the data filter configuration.
    #[must_use]
    pub fn with_filter_config(self, filter_config: FilterConfig) -> Self {
        Self {
            filter_config: Some(filter_config),
            ..self
        }
    }

    /// Sets the maximum trade duration.
    #[must_use]
    pub fn with_episode_length(self, episode_length: EpisodeLength) -> Self {
        Self {
            episode_length,
            ..self
        }
    }

    /// Sets the risk metrics calculation configuration.
    #[must_use]
    pub fn with_risk_metrics_cfg(self, risk_metrics_cfg: RiskMetricsConfig) -> Self {
        Self {
            risk_metrics_cfg,
            ..self
        }
    }

    /// Sets the expected trades per episode.
    ///
    /// # Behavior
    /// Automatically clamps the value to a maximum of 32 to prevent excessive
    /// buffer pre-allocation.
    #[must_use]
    pub fn with_trade_hint(self, trade_hint: u32) -> Self {
        Self {
            trade_hint: trade_hint.min(32) as usize,
            ..self
        }
    }

    /// Sets the penalty for invalid actions.
    ///
    /// # Panics
    /// Panics if the penalty is positive (> 0).
    #[must_use]
    pub fn with_invalid_action_penalty(self, penalty: InvalidActionPenalty) -> Self {
        assert!(
            penalty.0.0 <= 0,
            "Invalid action penalty must be <= 0, got {}",
            penalty.0.0
        );
        Self {
            invalid_action_penalty: penalty,
            ..self
        }
    }
}

// ================================================================================================
// Accessor Methods
// ================================================================================================

impl EnvConfig {
    #[must_use]
    pub fn ohlcv_spot(&self) -> &[SourceGroup<OhlcvSpotQuery>] {
        &self.ohlcv_spot
    }

    #[must_use]
    pub fn ohlcv_future(&self) -> &[SourceGroup<OhlcvFutureQuery>] {
        &self.ohlcv_future
    }

    #[must_use]
    pub fn trades_spot(&self) -> &[SourceGroup<TradesSpotQuery>] {
        &self.trades_spot
    }

    #[must_use]
    pub fn tpo_spot(&self) -> &[SourceGroup<TpoSpotQuery>] {
        &self.tpo_spot
    }

    #[must_use]
    pub fn tpo_future(&self) -> &[SourceGroup<TpoFutureQuery>] {
        &self.tpo_future
    }

    #[must_use]
    pub fn volume_profile_spot(&self) -> &[SourceGroup<VolumeProfileSpotQuery>] {
        &self.volume_profile_spot
    }

    #[must_use]
    pub fn economic_calendar(&self) -> &[SourceGroup<EconomicCalendarQuery>] {
        &self.economic_calendar
    }

    #[must_use]
    pub const fn filter_config(&self) -> Option<&FilterConfig> {
        self.filter_config.as_ref()
    }

    #[must_use]
    pub const fn episode_length(&self) -> EpisodeLength {
        self.episode_length
    }

    #[must_use]
    pub const fn risk_metrics_cfg(&self) -> RiskMetricsConfig {
        self.risk_metrics_cfg
    }

    #[must_use]
    pub const fn trade_hint(&self) -> usize {
        self.trade_hint
    }

    #[must_use]
    pub const fn invalid_action_penalty(&self) -> InvalidActionPenalty {
        self.invalid_action_penalty
    }

    /// Resolves the effective list of years allowed by this configuration.
    ///
    /// If specific years are configured in the filter, returns that list.
    /// Otherwise, returns the default simulation range (1990..=2040).
    #[must_use]
    pub fn allowed_years(&self) -> Vec<u16> {
        if let Some(years_set) = self
            .filter_config()
            .as_ref()
            .and_then(|c| c.allowed_years.as_ref())
        {
            let mut y = years_set.iter().copied().collect::<Vec<_>>();
            y.sort_unstable();
            return y;
        }

        // Default broad range if unrestricted
        (1990..=2040).collect()
    }

    /// Calculates the maximum expected capacity (e.g., total episodes or steps)
    /// based on the configured episode length and allowed years.
    ///
    /// Used to pre-allocate the Ledger.
    #[must_use]
    pub fn max_episode_capacity(&self) -> usize {
        let max_episodes_per_year = self.episode_length().max_episodes();
        let number_of_years = self.allowed_years().len();

        // Ensure we allocate at least 1 to avoid zero-capacity edge cases
        (max_episodes_per_year * number_of_years).max(1)
    }
}

// ================================================================================================
// Internal Helper
// ================================================================================================

/// Update a list of source groups.
///
/// Takes ownership of the vector, modifies it in place, and returns it.
fn update_source_group<T>(
    mut groups: Vec<SourceGroup<T>>,
    source: DataSource,
    config: T,
) -> Vec<SourceGroup<T>> {
    if let Some(group) = groups.iter_mut().find(|g| g.source == source) {
        group.items.push(config);
    } else {
        groups.push(SourceGroup {
            source,
            items: vec![config],
        });
    }
    groups
}

// ================================================================================================
// Environment Construction
// ================================================================================================

impl EnvConfig {
    /// Computes a deterministic hash of this configuration.
    ///
    /// Used for caching and versioning environment configs.
    ///
    /// # Errors
    /// Returns an error if the configuration cannot be serialized for hashing.
    pub fn hash(&self) -> ChapatyResult<String> {
        let mut hasher = blake3::Hasher::new();
        let bytes = postcard::to_stdvec(self).map_err(EnvError::Encoding)?;
        hasher.update(&bytes);
        Ok(format!("{}", hasher.finalize()))
    }

    /// Validates that at least one market data source is configured.
    #[must_use]
    pub const fn is_valid(&self) -> bool {
        !self.ohlcv_spot.is_empty() || !self.ohlcv_future.is_empty() || !self.trades_spot.is_empty()
    }
}
