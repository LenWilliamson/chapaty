use std::{collections::HashMap, fmt::Debug, sync::Arc, thread::JoinHandle};

use crossbeam_channel::Receiver;
use indicatif::{ParallelProgressIterator, ProgressBar, ProgressStyle};
use rayon::iter::{IntoParallelIterator, ParallelIterator};
use serde::Serialize;
use strum::{EnumCount, IntoEnumIterator};
use tracing::warn;

use crate::{
    data::{common::RiskMetricsConfig, episode::Episode, view::MarketView},
    error::{ChapatyError, ChapatyResult, EnvError, SystemError},
    gym::{
        EnvStatus, InvalidActionPenalty, Reward, StepOutcome,
        trading::{
            Env,
            action::Actions,
            agent::Agent,
            config::ExecutionBias,
            context::{ActionCtx, ActionSummary, UpdateCtx},
            ledger::{JournalSoA, Ledger},
            observation::Observation,
            state::States,
        },
    },
    io::IoConfig,
    report::{
        equity_curve::EquityCurveReport,
        grouped::GroupCol,
        io::Report,
        journal::Journal,
        leaderboard::{AgentLeaderboard, Leaderboard, LeaderboardEntry},
        portfolio_performance::PortfolioPerformanceCol,
    },
    sim::{cursor_group::CursorGroup, data::SimulationData},
};

#[derive(Clone, Debug)]
pub struct Environment {
    // === Public (configurable) ===
    /// Determines how ambiguous trade outcomes are resolved during evaluation.
    ///
    /// In edge cases where a trade could both hit stop-loss and take-profit
    /// within the same timeframe, this mode selects the evaluation strategy:
    ///
    /// - [`ExecutionBias::Optimistic`] chooses the most favorable result for
    ///   the agent.
    /// - [`ExecutionBias::Pessimistic`] chooses the least favorable outcome.
    ///
    /// Defaults to [`ExecutionBias::Pessimistic`] for conservative evaluation.
    bias: ExecutionBias,

    /// Penalty applied when an agent submits an **invalid action**.
    ///
    /// Invalid actions are ignored, but the environment still advances time
    /// and returns this penalty as the reward for the step.
    ///
    /// Defaults to `Reward(0)` but can be tuned per environment to control
    /// exploration pressure.
    invalid_action_penalty: InvalidActionPenalty,

    /// Configuration for risk metrics calculations, such as Sharpe ratio.
    risk_metrics_cfg: RiskMetricsConfig,

    // === Internal only ===
    /// Shared simulation data backing the environment.
    sim_data: Arc<SimulationData>,

    /// Current states of the environment within an epoch, organized per market.
    ledger: Ledger,

    /// Cursor group tracking current simulation position.
    cursor: CursorGroup,

    /// Current Episode
    ep: Episode,

    /// Snapshot of the episode at the initial simulation state, used for
    /// resetting the environment.
    initial_ep: Episode,

    /// Current status of the environment (e.g. running, done).
    env_status: EnvStatus,
}

impl Environment {
    #[must_use]
    pub fn with_execution_bias(self, bias: ExecutionBias) -> Self {
        Self { bias, ..self }
    }

    #[must_use]
    pub fn with_invalid_action_penalty(self, invalid_action_penalty: InvalidActionPenalty) -> Self {
        Self {
            invalid_action_penalty,
            ..self
        }
    }

    #[must_use]
    pub fn with_risk_metrics_cfg(self, cfg: RiskMetricsConfig) -> Self {
        Self {
            risk_metrics_cfg: cfg,
            ..self
        }
    }

    /// Caches the heavy static simulation data (OHLCV, events) to storage.
    ///
    /// This allows subsequent runs to use `chapaty::load` with the same
    /// configuration to skip the expensive data fetching and building
    /// steps.
    ///
    /// # Errors
    ///
    /// Returns an error if serialization or storage I/O fails.
    pub async fn cache(&self, cfg: &IoConfig<'_>) -> ChapatyResult<()> {
        Arc::clone(&self.sim_data).write(cfg).await
    }

    /// Runs one full episode for `agent` and returns its trading journal.
    ///
    /// # Errors
    ///
    /// Returns an error if reset, stepping, or report materialization fails.
    pub fn evaluate_agent<T: Agent>(&mut self, agent: &mut T) -> ChapatyResult<Journal> {
        self.reset()?;
        self.eval(agent)?;
        self.journal()
    }

    /// Evaluates a batch of agents in parallel, returning a leaderboard of the
    /// top performers.
    ///
    /// This method uses `rayon` to distribute agent evaluation across all
    /// available CPU cores. It maintains a min-heap of the top `top_k`
    /// results to minimize memory usage, allowing for the evaluation of
    /// large batches (e.g., 1M+ agents) with constant RAM overhead.
    ///
    /// # Arguments
    ///
    /// * `agents` - A vector of `(usize, Agent)`. The `usize` is treated as the
    ///   **unique Agent UID**. This is typically created by calling
    ///   `.enumerate()` on your configuration of the agent grid.
    /// * `top_k` - The maximum number of agents to retain in the leaderboard.
    ///
    /// # Runtime Estimation
    ///
    /// Before launching a grid search (e.g., 1M+ agents), it is
    /// recommended to benchmark a single representative agent first.
    ///
    /// You can use [`Environment::evaluate_agent`] to run one agent
    /// sequentially:
    ///
    /// 1. Pick a random configuration from your grid.
    /// 2. Measure the time it takes to run `env.evaluate_agent(&mut agent)`.
    /// 3. Estimate your total wait time: `(Single Time * Total Agents) / CPU
    ///    Cores`.
    ///
    /// This simple check prevents surprises like discovering a 1M run will take
    /// 2 weeks instead of 2 hours.
    ///
    /// # Errors
    ///
    /// Returns an error when any worker fails to evaluate, aggregate, or
    /// convert intermediate results into the final leaderboard.
    pub fn evaluate_agents<T>(
        &mut self,
        agents: Vec<(usize, T)>,
        top_k: usize,
    ) -> ChapatyResult<Leaderboard>
    where
        T: Agent + Send + Serialize + 'static,
    {
        self.reset()?;
        let pb = progress_bar(agents.len() as u64)?;
        pb.set_message("Running evaluation...");

        let (tx, rx) = crossbeam_channel::bounded::<(u64, T, JournalSoA)>(SCORING_CHANNEL_CAPACITY);
        let join_handles = spawn_scorers(top_k, self.risk_metrics_cfg, rx)?;

        agents
            .into_par_iter()
            .progress_with(pb.clone())
            .try_for_each(|(uid, mut agent)| -> ChapatyResult<()> {
                let uid = u64::try_from(uid).map_err(|e| {
                    SystemError::InvariantViolation(format!(
                        "Agent uid {uid} does not fit u64: {e}"
                    ))
                })?;
                let journal_soa = self.worker(&mut agent, uid)?;
                tx.send((uid, agent, journal_soa)).map_err(|e| {
                    SystemError::InvariantViolation(format!(
                        "Evaluation consumers stopped before all agents were scored: {e}"
                    ))
                    .into()
                })
            })?;
        drop(tx);

        pb.finish_with_message("Evaluation complete. Finalizing leaderboard...");

        join_handles
            .into_iter()
            .try_fold(AgentLeaderboard::new(top_k), |acc, handle| {
                let board = handle.join().map_err(|_| {
                    SystemError::Generic(
                        "Worker thread paniced while processing grid search results.".to_string(),
                    )
                })??;
                Ok::<_, ChapatyError>(acc.merge(board))
            })?
            .try_into()
    }

    #[must_use]
    pub const fn episode(&self) -> Episode {
        self.ep
    }

    /// Returns cumulative `PnL` for the given episode.
    ///
    /// # Errors
    ///
    /// Returns an error if the episode does not exist in the ledger.
    pub fn episode_pnl(&self, ep: &Episode) -> ChapatyResult<f64> {
        self.ledger.episode_pnl(ep)
    }

    #[must_use]
    pub const fn status(&self) -> EnvStatus {
        self.env_status
    }

    /// Materializes the journal report for all completed and active trades.
    ///
    /// # Errors
    ///
    /// Returns an error if ledger extraction or journal construction fails.
    pub fn journal(&self) -> ChapatyResult<Journal> {
        let df = self.ledger.journal_df(None)?;
        Journal::new(&df, self.risk_metrics_cfg)
    }

    /// Materializes the equity-curve report from the ledger.
    ///
    /// # Errors
    ///
    /// Returns an error if ledger extraction or report construction fails.
    pub fn equity_curve_report(&self) -> ChapatyResult<EquityCurveReport> {
        let df = self.ledger.equity_curve_df()?;
        EquityCurveReport::new(&df, self.risk_metrics_cfg)
    }
}

impl Env for Environment {
    #[tracing::instrument(skip(self), fields(ep_id = %self.ep.id().0))]
    fn reset(&mut self) -> ChapatyResult<(Observation<'_>, Reward, StepOutcome)> {
        use EnvStatus::{Done, EpisodeDone, Ready, Running};

        match self.env_status {
            EpisodeDone => {
                // This is the only state where we should try to advance.
                if let Some(next_ep) = self
                    .cursor
                    .advance_to_next_episode(&self.sim_data, self.ep)?
                {
                    // If an episode WAS found, the cursor is now correctly
                    // positioned, and we simply fall
                    // through to the common logic below.
                    self.ep = next_ep;
                    tracing::info!(
                        episode_id = %self.ep.id().0,
                        start_time = %self.ep.start(),
                        "Episode Starting (Next Sequence)"
                    );
                } else {
                    // No more episodes were found. As per the lifecycle,
                    // this triggers a full restart of the entire run.
                    self.restart();
                    tracing::info!("End of Data Reached. Performing Full Environment Reset.");
                }
            }
            Ready | Done | Running => {
                // For any other state, the lifecycle dictates that reset()
                // is a full restart of the entire run.
                self.restart();
                tracing::info!("Environment Reset Initiated.");
            }
        }

        // Per lifecycle, the state is ALWAYS Running after a reset.
        self.env_status = EnvStatus::Running;

        let obs = Observation {
            market_view: MarketView::new(&self.sim_data, &self.cursor),
            states: self.states(&self.ep)?,
        };

        // Per lifecycle, the outcome is ALWAYS InProgress after a reset.
        Ok((obs, Reward(0), StepOutcome::InProgress))
    }

    fn step(&mut self, actions: Actions) -> ChapatyResult<(Observation<'_>, Reward, StepOutcome)> {
        self.check_step_status()?;
        let episode = self.episode();

        // 1. Snapshot S(t)
        let market_before = MarketView::new(&self.sim_data, &self.cursor);

        // 2. Apply Actions A(t) -> S'(t)
        // (Validation & Execution at current prices)
        let action_ctx = ActionCtx {
            actions,
            market: market_before,
        };
        let summary = self.ledger.apply_actions(&episode, action_ctx)?;

        // 3. Transition Dynamics (Time passes: t -> t+1)
        let (outcome, total_reward) = self.transition(&episode, summary)?;

        // 4. Update Status
        self.update_env_status(outcome);

        // 5. Observe S(t+1)
        let market_final = MarketView::new(&self.sim_data, &self.cursor);
        let obs = Observation {
            market_view: market_final,
            states: self.states(&episode)?,
        };

        Ok((obs, total_reward, outcome))
    }
}

impl Environment {
    fn restart(&mut self) {
        self.cursor.reset(&self.sim_data);
        self.ledger.clear();
        self.ep = self.initial_ep;
    }

    fn transition(
        &mut self,
        ep: &Episode,
        summary: ActionSummary,
    ) -> ChapatyResult<(StepOutcome, Reward)> {
        self.advance_market();
        let market_after = MarketView::new(&self.sim_data, &self.cursor);

        let update_ctx = UpdateCtx {
            market: &market_after,
            bias: self.bias,
        };
        self.ledger.apply_updates(ep, &update_ctx)?;

        let reward_delta = self.ledger.pop_step_reward(ep)?;
        let penalty = self.penalty(summary);
        let total = reward_delta + penalty;

        let outcome = self.evaluate_outcome(ep)?;

        Ok((outcome, total))
    }

    fn eval<T: Agent>(&mut self, agent: &mut T) -> ChapatyResult<()> {
        while !self.env_status.is_done() {
            self.run_episode(agent)?;
        }
        Ok(())
    }

    fn run_episode<T: Agent>(&mut self, agent: &mut T) -> ChapatyResult<()> {
        let (mut obs, _, mut outcome) = self.reset()?;

        while !outcome.is_terminal() {
            let actions = agent.act(obs)?;
            (obs, _, outcome) = self.step(actions)?;
        }

        agent.reset();
        Ok(())
    }

    fn worker<T>(&self, agent: &mut T, uid: u64) -> ChapatyResult<JournalSoA>
    where
        T: Agent,
    {
        let mut thread_env = self.clone();
        thread_env.eval(agent)?;
        thread_env.ledger.journal_soa(Some(uid))
    }

    fn states(&self, ep: &Episode) -> ChapatyResult<&States> {
        self.ledger.states(ep)
    }

    fn penalty(&self, report: ActionSummary) -> Reward {
        Reward(i64::from(report.rejected) * self.invalid_action_penalty.0.0)
    }

    fn check_step_status(&self) -> ChapatyResult<()> {
        use EnvStatus::{Done, EpisodeDone, Ready, Running};
        match self.env_status {
            Running => Ok(()),
            Ready => Err(EnvError::InvalidState(
                "Environment is not started. Call `reset()` before stepping.".to_string(),
            )
            .into()),
            EpisodeDone => Err(EnvError::InvalidState(
                "Episode is done. Call `reset()` before stepping.".to_string(),
            )
            .into()),
            Done => Err(EnvError::InvalidState(
                "Simulation is finished. No further steps allowed. Call `reset()` to restart."
                    .to_string(),
            )
            .into()),
        }
    }

    fn advance_market(&mut self) {
        self.cursor.step(&self.sim_data, self.ep);
    }

    fn evaluate_outcome(&self, ep: &Episode) -> ChapatyResult<StepOutcome> {
        if self.ep.is_episode_end(self.cursor.current_ts()) || self.cursor.is_end_of_data() {
            if self.ledger.is_terminal(ep)? {
                Ok(StepOutcome::Terminated)
            } else {
                Ok(StepOutcome::Truncated)
            }
        } else {
            Ok(StepOutcome::InProgress)
        }
    }

    const fn update_env_status(&mut self, outcome: StepOutcome) {
        if outcome.is_terminal() {
            self.env_status = if self.cursor.is_end_of_data() {
                EnvStatus::Done
            } else {
                EnvStatus::EpisodeDone
            };
        }
    }
}

// ================================================================================================
// Building
// ================================================================================================

impl Environment {
    pub(super) fn new(
        cursor: CursorGroup,
        sim_data: Arc<SimulationData>,
        ledger: Ledger,
        ep: Episode,
    ) -> Self {
        Self {
            sim_data,
            ledger,
            cursor,
            initial_ep: ep,
            ep,
            bias: ExecutionBias::Pessimistic,
            invalid_action_penalty: InvalidActionPenalty::default(),
            env_status: EnvStatus::Ready,
            risk_metrics_cfg: RiskMetricsConfig::default(),
        }
    }
}

// ================================================================================================
// Helper Functions
// ================================================================================================

fn progress_bar(capacity: u64) -> ChapatyResult<ProgressBar> {
    let bar = ProgressBar::new(capacity);
    bar.set_style(
        ProgressStyle::default_bar()
            .template("{spinner:.green} [{elapsed_precise}] [{bar:40.cyan/blue}] {pos}/{len} ({eta_precise}) {msg}")
            .map_err(EnvError::ProgressBar)?
            .progress_chars("#>-"));
    Ok(bar)
}

/// How many finished agents may wait between the workers and the scorers.
const SCORING_CHANNEL_CAPACITY: usize = 64;

/// A scorer stacks journals until they hold at least this many trade rows,
/// then grades them in one polars query.
///
/// Agents with few trades share one query, which saves the per-query planning
/// cost. Agents with many trades end up in small batches, which bounds memory.
/// This is a soft limit: the journal that crosses it is still added, so a batch
/// holds at most this many rows plus one journal.
const SCORING_ROW_BUDGET: usize = 1_000_000;

/// Result produced by a single scorer thread.
type ScorerResult<T> = Result<AgentLeaderboard<T>, ChapatyError>;

/// Handle to a running scorer thread.
type ScorerHandle<T> = JoinHandle<ScorerResult<T>>;

#[expect(
    clippy::needless_pass_by_value,
    reason = "rx is taken by value on purpose: the original receiver is dropped when this function returns. Only the worker clones keep the channel alive. If all workers finish or die, `tx.send` fails instead of blocking forever on the bounded channel."
)]
#[tracing::instrument(skip_all)]
fn spawn_scorers<T>(
    top_k: usize,
    risk_cfg: RiskMetricsConfig,
    rx: Receiver<(u64, T, JournalSoA)>,
) -> ChapatyResult<Vec<ScorerHandle<T>>>
where
    T: Send + 'static,
{
    let num_workers = std::thread::available_parallelism()
        .map_err(|e| {
            SystemError::Generic(format!("Failed to fetch cpu cores to build scorers: {e}"))
        })?
        .get()
        .div_ceil(4);

    let mut join_handles = Vec::with_capacity(num_workers);
    for i in 0..num_workers {
        let rx_i = rx.clone();
        let handler = std::thread::Builder::new()
            .name(format!("scorer-{i}"))
            .spawn(move || {
                let mut board = AgentLeaderboard::new(top_k);

                let mut batch = Vec::new();
                let mut rows = 0;

                // Collect journals until the batch holds enough rows, then
                // grade them together. When the channel closes, grade what is
                // left.
                while let Ok(item) = rx_i.recv() {
                    rows += item.2.len();
                    batch.push(item);
                    if rows >= SCORING_ROW_BUDGET {
                        score_batch(&mut board, std::mem::take(&mut batch), risk_cfg)?;
                        rows = 0;
                    }
                }
                if !batch.is_empty() {
                    score_batch(&mut board, batch, risk_cfg)?;
                }

                Ok::<_, ChapatyError>(board)
            })
            .map_err(|e| SystemError::Generic(format!("Failed to spawn scorer thread {i}: {e}")))?;
        join_handles.push(handler);
    }
    Ok(join_handles)
}

/// Grades a batch of agents with one grouped polars query and feeds the results
/// into the leaderboard.
///
/// Agents without trades have no result row. The leaderboard ignores agents
/// without metrics anyway, so they are simply dropped.
fn score_batch<T>(
    board: &mut AgentLeaderboard<T>,
    batch: Vec<(u64, T, JournalSoA)>,
    risk_cfg: RiskMetricsConfig,
) -> ChapatyResult<()> {
    let mut agents = HashMap::with_capacity(batch.len());
    let mut stacked = JournalSoA::default();
    for (agent_uid, agent, journal_soa) in batch {
        if agents.insert(agent_uid, agent).is_some() {
            return Err(SystemError::InvariantViolation(format!(
                "Agent uid {agent_uid} is not unique, every agent needs its own uid"
            ))
            .into());
        }
        stacked.extend([journal_soa]);
    }

    let df = stacked.try_into()?;
    let journal = Journal::new(&df, risk_cfg)?;
    let pp = journal
        .group_by([GroupCol::AgentUid])
        .portfolio_performance()?;

    let uids = pp
        .as_df()
        .column(GroupCol::AgentUid.as_str())
        .and_then(|c| c.u64())
        .map_err(|e| SystemError::InvariantViolation(format!("Missing agent uid column: {e}")))?;

    for (row, agent_uid) in uids.iter().enumerate() {
        let agent_uid = agent_uid.ok_or_else(|| {
            SystemError::InvariantViolation(format!(
                "Agent uid is null in result row {row}, every journal row has a uid"
            ))
        })?;
        let agent = agents.remove(&agent_uid).ok_or_else(|| {
            SystemError::InvariantViolation(format!(
                "Result row for agent uid {agent_uid} has no agent in this batch"
            ))
        })?;

        let mut entries = Vec::with_capacity(PortfolioPerformanceCol::COUNT);
        for metric in PortfolioPerformanceCol::iter() {
            if let Some(value) = pp.get(metric, row) {
                entries.push(LeaderboardEntry {
                    agent_uid,
                    metric,
                    reward: metric.to_heap_score(value).into(),
                });
            } else {
                warn!(?agent_uid, ?metric, "Metric produced null value");
            }
        }

        board.update(&entries, agent);
    }

    Ok(())
}

#[cfg(test)]
mod test {
    use chrono::{DateTime, Duration, Utc};

    use super::*;
    use crate::{
        data::{
            domain::{DataBroker, Exchange, Period, Price, Quantity, SpotPair, Symbol, TradeId},
            episode::{EpisodeBuilder, EpisodeLength},
            event::{Ohlcv, OhlcvId},
        },
        gym::{
            AgentIdentifier,
            trading::{
                TradeKind,
                action::{Action, OpenCmd},
                config::EnvConfig,
                ledger::LedgerCapacityHint,
                types::StateKind,
            },
        },
        report::journal::JournalCol,
        sim::data::{SimulationDataBuilder, Streams},
        sorted_vec_map::SortedVecMap,
    };

    fn ts(s: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
    }

    /// An environment with daily episodes over hourly candles that close at
    /// the given prices.
    fn daily_env(candles: &[(&str, f64)]) -> (Environment, OhlcvId) {
        let id = OhlcvId {
            broker: DataBroker::Binance,
            exchange: Exchange::Binance,
            symbol: Symbol::Spot(SpotPair::BtcUsdt),
            period: Period::Hour(1),
        };
        let candles = candles
            .iter()
            .map(|&(open, close)| Ohlcv {
                open_timestamp: ts(open),
                close_timestamp: ts(open) + Duration::hours(1),
                open: Price(close),
                high: Price(close),
                low: Price(close),
                close: Price(close),
                volume: Quantity(1.0),
                quote_asset_volume: None,
                number_of_trades: None,
                taker_buy_base_asset_volume: None,
                taker_buy_quote_asset_volume: None,
            })
            .collect::<Box<[_]>>();
        let mut ohlcv = SortedVecMap::new();
        ohlcv.insert(id, candles);

        let sim_data = Arc::new(
            SimulationDataBuilder::new(Streams::default().with_ohlcv(ohlcv))
                .build(&EnvConfig::default())
                .unwrap(),
        );
        let ledger = Ledger::with_capacity(LedgerCapacityHint {
            expected_episodes: 2,
            prototype_states: States::with_capacity(sim_data.market_ids(), 1),
            equity_curve_length: sim_data.max_capacity_hint(),
        });
        let episode = EpisodeBuilder::new()
            .with_start(sim_data.global_open_start())
            .with_length(EpisodeLength::Day)
            .build()
            .unwrap();
        let env = Environment::new(CursorGroup::new(&sim_data), sim_data, ledger, episode);

        (env, id)
    }

    #[test]
    fn test_trade_without_exit_stays_active_after_its_episode() {
        let (mut env, id) = daily_env(&[
            ("2026-01-05T10:00:00Z", 100.0),
            ("2026-01-05T11:00:00Z", 110.0),
            ("2026-01-05T12:00:00Z", 120.0),
            ("2026-01-06T10:00:00Z", 500.0),
            ("2026-01-06T11:00:00Z", 600.0),
        ]);
        let mut open = Actions::new();
        open.add(
            id.into(),
            Action::Open(OpenCmd {
                agent_id: AgentIdentifier::Random,
                trade_id: TradeId(1),
                trade_kind: TradeKind::Long,
                quantity: Quantity(1.0),
                entry_price: None,
                stop_loss: None,
                take_profit: None,
            }),
        );

        // Open a trade in the first episode, then only wait until it ends.
        env.reset().unwrap();
        let mut outcome = env.step(open).unwrap().2;
        while !outcome.is_terminal() {
            outcome = env.step(Actions::new()).unwrap().2;
        }
        // Run the next episode too, which must not touch the trade.
        let mut outcome = env.reset().unwrap().2;
        while !outcome.is_terminal() {
            outcome = env.step(Actions::new()).unwrap().2;
        }

        let journal = env.journal().unwrap();
        let df = journal.as_df();
        let column = |col: JournalCol| df.column(col.as_str()).unwrap();
        assert_eq!(df.height(), 1);
        assert_eq!(
            column(JournalCol::TradeState).str().unwrap().get(0),
            Some(StateKind::Active.as_str())
        );
        assert_eq!(column(JournalCol::ExitTimestamp).null_count(), 1);
        // Valued at the end of the first episode, at the last price known then.
        assert_eq!(
            column(JournalCol::ValuationTimestamp)
                .datetime()
                .unwrap()
                .physical()
                .get(0),
            Some(ts("2026-01-06T00:00:00Z").timestamp_micros())
        );
        assert_eq!(
            column(JournalCol::RealizedReturnDollars)
                .f64()
                .unwrap()
                .get(0),
            Some(20.0)
        );
    }

    #[test]
    fn test_score_batch_accepts_agents_without_trades() {
        // If no agent in a batch traded (e.g. an agent that never trades, as in
        // the quickstart), the stacked journal is empty and scoring must still
        // succeed.
        let mut board = AgentLeaderboard::new(5);
        let batch = vec![
            (0, (), JournalSoA::default()),
            (1, (), JournalSoA::default()),
        ];

        let result = score_batch(&mut board, batch, RiskMetricsConfig::default());

        assert!(result.is_ok(), "Scoring failed: {result:?}");
    }
}
