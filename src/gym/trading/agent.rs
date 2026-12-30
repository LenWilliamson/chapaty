use crate::{
    error::ChapatyResult,
    gym::trading::{action::Actions, observation::Observation, types::AgentIdentifier},
};

pub trait Agent {
    /// Decide on actions based on the current observation.
    ///
    /// # Errors
    /// Returns an error when the agent cannot produce a valid action set for
    /// `obs`.
    fn act(&mut self, obs: Observation) -> ChapatyResult<Actions>;

    /// Optional agent name for logging/debugging.
    fn identifier(&self) -> AgentIdentifier {
        AgentIdentifier::default()
    }

    /// Reset internal state at the end of an episode. Default is no-op.
    fn reset(&mut self) {}
}

impl Agent for Box<dyn Agent> {
    fn act(&mut self, obs: Observation) -> ChapatyResult<Actions> {
        (**self).act(obs)
    }

    fn identifier(&self) -> AgentIdentifier {
        (**self).identifier()
    }

    fn reset(&mut self) {
        (**self).reset();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct UnnamedAgent;

    impl Agent for UnnamedAgent {
        fn act(&mut self, _obs: Observation) -> ChapatyResult<Actions> {
            Ok(Actions::default())
        }
    }

    #[test]
    fn default_identifier_is_a_valid_agent_name() {
        assert_eq!(
            UnnamedAgent.identifier().to_string(),
            "UnnamedAgent: override Agent::identifier()"
        );
    }
}
