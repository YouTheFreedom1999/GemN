#![doc = include_str!("../README.md")]
//! GemN — deterministic, conservative discrete-event simulation.
//! Models share no simulator state. Each callback receives a complete batch for
//! one (tick, delta round, destination), independent of host scheduling.
#![forbid(unsafe_code)]

use std::{collections::BTreeMap, fmt};
#[cfg(feature = "config")]
pub mod config;
mod link;
mod plan;
mod runtime;
pub use link::{Context, Link};
pub use plan::{Options, Partition, Placement, Plan};
pub use runtime::{Report, WorkerStats};

pub type NodeId = usize;
pub type Port = u16;
pub type Tick = u64;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Event<M> {
    pub at: Tick,
    pub round: u32,
    pub dst: NodeId,
    pub input: Port,
    /// None for initial stimuli, Some(self) for a local timer.
    pub src: Option<NodeId>,
    pub out: Port,
    pub seq: u64,
    pub payload: M,
}

impl<M> Event<M> {
    fn key(&self) -> (Tick, u32, NodeId, Option<NodeId>, Port, u64, Port) {
        (
            self.at, self.round, self.dst, self.src, self.out, self.seq, self.input,
        )
    }
}

/// The kernel calls each model exclusively. Use Context for all simulated I/O.
/// Callbacks must return and must not depend on wall time or host thread order.
pub trait Model<M>: Send {
    fn on_event(&mut self, ctx: &mut Context<'_, M>, batch: &[Event<M>]) -> Result<(), Error>;

    /// Check application invariants after *all* event queues and outboxes drain.
    fn finish(&self) -> Result<(), Error> {
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Invalid(String),
    Model(String),
    Overflow,
    Limit(String),
    Worker(String),
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(s) => write!(f, "invalid simulation: {s}"),
            Self::Model(s) => write!(f, "model: {s}"),
            Self::Overflow => write!(f, "simulation time or sequence overflow"),
            Self::Limit(s) => write!(f, "simulation limit: {s}"),
            Self::Worker(s) => write!(f, "worker: {s}"),
        }
    }
}
impl std::error::Error for Error {}

struct Node<M> {
    name: String,
    placement: Placement,
    model: Box<dyn Model<M>>,
    outputs: BTreeMap<Port, link::Route>,
    seq: u64,
}

/// Build once per run. Registration order supplies stable IDs before partitioning.
pub struct Simulation<M> {
    nodes: Vec<Node<M>>,
    initial: Vec<Event<M>>,
}

impl<M> Default for Simulation<M> {
    fn default() -> Self {
        Self {
            nodes: Vec::new(),
            initial: Vec::new(),
        }
    }
}

impl<M> Simulation<M> {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add(
        &mut self,
        name: impl Into<String>,
        placement: Placement,
        model: impl Model<M> + 'static,
    ) -> NodeId {
        self.add_boxed(name.into(), placement, Box::new(model))
    }

    fn add_boxed(
        &mut self,
        name: String,
        placement: Placement,
        model: Box<dyn Model<M>>,
    ) -> NodeId {
        let id = self.nodes.len();
        self.nodes.push(Node {
            name,
            placement,
            model,
            outputs: BTreeMap::new(),
            seq: 0,
        });
        id
    }

    /// One directed link per output. Multiple senders may share a destination.
    pub fn connect(
        &mut self,
        src: NodeId,
        out: Port,
        dst: NodeId,
        input: Port,
        link: Link,
    ) -> Result<(), Error> {
        if src >= self.nodes.len() || dst >= self.nodes.len() {
            return Err(Error::Invalid(format!(
                "unknown endpoint {src}:{out} -> {dst}:{input}"
            )));
        }
        let route = link::Route::new(dst, input, link)?;
        match self.nodes[src].outputs.entry(out) {
            std::collections::btree_map::Entry::Vacant(e) => {
                e.insert(route);
                Ok(())
            }
            _ => Err(Error::Invalid(format!(
                "output {src}:{out} already connected"
            ))),
        }
    }

    pub fn inject(&mut self, dst: NodeId, input: Port, at: Tick, payload: M) -> Result<(), Error> {
        if dst >= self.nodes.len() {
            return Err(Error::Invalid(format!("unknown destination {dst}")));
        }
        self.initial.push(Event {
            at,
            round: 0,
            dst,
            input,
            src: None,
            out: 0,
            seq: self.initial.len() as u64,
            payload,
        });
        Ok(())
    }

    pub fn plan(&self, options: &Options) -> Result<Plan, Error> {
        Plan::build(&self.nodes, options)
    }
}

impl<M: Send> Simulation<M> {
    pub fn run(self, options: Options) -> Result<Report<M>, Error> {
        let plan = self.plan(&options)?;
        runtime::run(self, plan, options)
    }
}
