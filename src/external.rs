//! Typed external input at paused boundaries. The host polls external devices
//! between calls to [crate::external::External::advance] and supplies the inputs in stable order.
use crate::{Error, NodeId, Port, Session, Tick};
use std::collections::BTreeMap;

/// Timing contract of one external input port.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Replay,
    Causal { min_delay: Tick },
    Live,
}

/// Maximum progress before the host must poll this port again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Sync {
    /// Host guarantees no missing input in the next n ticks at each poll.
    Lookahead(Tick),
    /// Synchronize at multiples of n ticks, measured from tick zero.
    Window(Tick),
    Lockstep,
    /// All replay inputs have been queued before advancing.
    Preloaded,
}

/// One accepted input. Replay the records in submission order, including ties.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Input<M> {
    pub dst: NodeId,
    pub input: Port,
    pub cause: Option<Tick>,
    pub at: Tick,
    pub payload: M,
}

impl<M: Send + Clone> Input<M> {
    /// Apply the exact recorded timestamp, even when the original source was live.
    pub fn replay(&self, session: &mut Session<M>) -> Result<(), Error> {
        session.inject(self.dst, self.input, self.at, self.payload.clone())
    }
}

/// One in-memory adapter per run. Only recorded inputs require Clone.
pub struct External<M> {
    ports: BTreeMap<(NodeId, Port), (Mode, Sync)>,
    records: Vec<Input<M>>,
}

impl<M> Default for External<M> {
    fn default() -> Self {
        Self {
            ports: BTreeMap::new(),
            records: Vec::new(),
        }
    }
}

impl<M: Send> External<M> {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(
        &mut self,
        dst: NodeId,
        input: Port,
        mode: Mode,
        sync: Sync,
    ) -> Result<(), Error> {
        if matches!(sync, Sync::Window(0) | Sync::Lookahead(0)) {
            return Err(Error::Invalid(
                "zero external interval, use Lockstep".into(),
            ));
        }
        if sync == Sync::Preloaded && mode != Mode::Replay {
            return Err(Error::Invalid("only replay can be preloaded".into()));
        }
        if self.ports.contains_key(&(dst, input)) {
            return Err(Error::Invalid(format!(
                "duplicate external port {dst}:{input}"
            )));
        }
        self.ports.insert((dst, input), (mode, sync));
        Ok(())
    }

    pub fn records(&self) -> &[Input<M>] {
        &self.records
    }

    /// Stop at the earliest synchronization boundary. The caller must poll
    /// every device before calling again, including when the simulation is idle.
    pub fn advance(&self, session: &mut Session<M>, target: Tick) -> Result<Tick, Error> {
        let now = session.now();
        let mut end = target;
        for (&(dst, _), &(mode, sync)) in &self.ports {
            if session.node(dst).is_none() {
                return Err(Error::Invalid(format!("unknown external input node {dst}")));
            }
            let mut width = match sync {
                Sync::Lookahead(n) => n,
                Sync::Window(n) => n - now % n,
                Sync::Lockstep => 1,
                Sync::Preloaded => continue,
            };
            if let Mode::Causal { min_delay } = mode {
                // A new request in this interval could cause a reply at its end.
                width = width.min(min_delay.max(1));
            }
            end = end.min(now.saturating_add(width));
        }
        session.run_until(end)?;
        Ok(end)
    }
}

impl<M: Send + Clone> External<M> {
    /// Strict timestamp. An input in the past fails, without retiming.
    pub fn replay(
        &mut self,
        session: &mut Session<M>,
        dst: NodeId,
        input: Port,
        at: Tick,
        payload: M,
    ) -> Result<(), Error> {
        self.submit(session, dst, input, None, Some(at), payload)
    }

    /// Record a response to an observed request. The caller supplies both ticks.
    pub fn causal(
        &mut self,
        session: &mut Session<M>,
        dst: NodeId,
        input: Port,
        cause: Tick,
        at: Tick,
        payload: M,
    ) -> Result<(), Error> {
        self.submit(session, dst, input, Some(cause), Some(at), payload)
    }

    /// Stamp a newly polled live input at the first unexecuted tick.
    pub fn live(
        &mut self,
        session: &mut Session<M>,
        dst: NodeId,
        input: Port,
        payload: M,
    ) -> Result<(), Error> {
        self.submit(session, dst, input, None, None, payload)
    }

    fn submit(
        &mut self,
        session: &mut Session<M>,
        dst: NodeId,
        input: Port,
        cause: Option<Tick>,
        at: Option<Tick>,
        payload: M,
    ) -> Result<(), Error> {
        let Some(&(mode, _)) = self.ports.get(&(dst, input)) else {
            return Err(Error::Invalid(format!(
                "unregistered external port {dst}:{input}"
            )));
        };
        let at = match (mode, cause, at) {
            (Mode::Replay, None, Some(t)) => t,
            (Mode::Live, None, None) => session.now(),
            (Mode::Causal { min_delay }, Some(start), Some(t)) => {
                if start > session.now()
                    || t < start.checked_add(min_delay).ok_or(Error::Overflow)?
                {
                    return Err(Error::Invalid(format!(
                        "invalid causal timing {start} -> {t}"
                    )));
                }
                t
            }
            _ => {
                return Err(Error::Invalid(format!(
                    "wrong external mode for {dst}:{input}"
                )));
            }
        };
        let record = Input {
            dst,
            input,
            cause,
            at,
            payload,
        };
        record.replay(session)?;
        self.records.push(record);
        Ok(())
    }
}
