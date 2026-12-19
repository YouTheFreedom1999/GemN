//! Clocked model declarations and signal-level dependency analysis.
use crate::{Error, Node, NodeId, Port, Simulation, Tick};
use std::collections::{BTreeMap, BTreeSet};

/// A synchronous register. List the fields once with `registers!(a, b);`
/// in the Model implementation. Reads see the old state through the entire edge.
#[derive(Debug, Default, Clone)]
pub struct Reg<T> {
    current: T,
    pending: Option<T>,
}

impl<T> Reg<T> {
    pub fn new(initial: T) -> Self {
        Self {
            current: initial,
            pending: None,
        }
    }
    pub fn get(&self) -> &T {
        &self.current
    }
    pub fn read(&self) -> T
    where
        T: Copy,
    {
        self.current
    }
    /// For multiple writes within one model, the last assignment wins.
    pub fn write(&mut self, v: T) {
        self.pending = Some(v);
    }
    #[doc(hidden)]
    pub fn commit(&mut self) {
        if let Some(v) = self.pending.take() {
            self.current = v
        }
    }
}

/// Register the fields that the kernel commits after the model's clock edge.
#[macro_export]
macro_rules! registers {
    ($($reg:tt),+ $(,)?) => {
        fn commit(&mut self) {
            $(self.$reg.commit();)+
        }
    };
}

#[derive(Default)]
pub struct Setup {
    pub(crate) period: Option<Tick>,
    pub(crate) start: bool,
    pub(crate) outputs: BTreeMap<Port, Vec<Port>>,
    pub(crate) watch: BTreeSet<Port>,
    pub(crate) sensitive: BTreeSet<Port>,
    duplicate: bool,
}
impl Setup {
    /// Tick on edges at 0, period, 2 * period, ... when there is work to do.
    pub fn clock(&mut self, period: Tick) {
        self.duplicate |= self.period.replace(period).is_some();
    }
    /// Start at tick 0 without requiring an external stimulus.
    pub fn start(&mut self) {
        self.start = true;
    }
    /// Declare the combinational inputs read by the specified output.
    pub fn output(&mut self, out: Port, depends_on: &[Port]) {
        self.duplicate |= self.outputs.insert(out, depends_on.to_vec()).is_some();
    }
    /// Request a clock evaluation on initialization or change of this wire.
    pub fn sensitive(&mut self, input: Port) {
        self.sensitive.insert(input);
    }
    /// Wake on the first edge on which the output link becomes free again.
    pub fn watch_link(&mut self, out: Port) {
        self.watch.insert(out);
    }
}

/// Read-only wire inputs of one combinational expression. A wire carries
/// a 64-bit word. Wider payloads go through typed events.
pub struct Pins<'a> {
    pub(crate) values: &'a BTreeMap<Port, u64>,
    pub(crate) allowed: &'a [Port],
}
impl Pins<'_> {
    pub fn get(&self, port: Port) -> Result<u64, Error> {
        if !self.allowed.contains(&port) {
            return Err(Error::Invalid(format!(
                "undeclared combinational dependency on input {port}"
            )));
        }
        self.values
            .get(&port)
            .copied()
            .ok_or_else(|| Error::Invalid(format!("missing wire input {port}")))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WireEdge {
    pub src: NodeId,
    pub out: Port,
    pub dst: NodeId,
    pub input: Port,
}

impl<M> Simulation<M> {
    /// Add a same-edge dependency. A wire has one driver, possibly many readers.
    pub fn wire(&mut self, src: NodeId, out: Port, dst: NodeId, input: Port) -> Result<(), Error> {
        if src >= self.nodes.len() || dst >= self.nodes.len() {
            return Err(Error::Invalid(format!(
                "unknown wire endpoint {src}:{out} -> {dst}:{input}"
            )));
        }
        self.wires.push(WireEdge {
            src,
            out,
            dst,
            input,
        });
        Ok(())
    }
}

type Signal = (NodeId, Port);
pub(crate) struct Gate {
    pub source: Signal,
    pub targets: Vec<Signal>,
}

/// Kahn on *outputs*, so a valid/ready pair is legal unless the actual
/// expressions form a cycle. Keep unprocessed dependencies for diagnostics.
pub(crate) fn compile<M>(nodes: &[Node<M>], wires: &[WireEdge]) -> Result<Vec<Gate>, Error> {
    let mut drivers = BTreeMap::new();
    let mut fanout = BTreeMap::<_, Vec<_>>::new();
    for &WireEdge {
        src,
        out,
        dst,
        input,
    } in wires
    {
        let (a, b) = (&nodes[src], &nodes[dst]);
        if !a.setup.outputs.contains_key(&out) {
            return Err(Error::Invalid(format!(
                "undeclared wire output {}:{out}",
                a.name
            )));
        }
        if a.setup.period.is_none() || a.setup.period != b.setup.period {
            return Err(Error::Invalid(format!(
                "wire {}:{out} -> {}:{input} requires the same clock",
                a.name, b.name
            )));
        }
        if drivers.insert((dst, input), (src, out)).is_some() {
            return Err(Error::Invalid(format!(
                "multiple drivers for {}:{input}",
                b.name
            )));
        }
        fanout.entry((src, out)).or_default().push((dst, input));
    }
    let mut deps = BTreeMap::<Signal, BTreeSet<Signal>>::new();
    let mut users = BTreeMap::<Signal, Vec<Signal>>::new();
    let mut ready = BTreeSet::new();
    for (i, node) in nodes.iter().enumerate() {
        let s = &node.setup;
        if s.period == Some(0)
            || s.duplicate
            || (s.period.is_none()
                && (s.start
                    || !s.watch.is_empty()
                    || !s.sensitive.is_empty()
                    || !s.outputs.is_empty()))
        {
            return Err(Error::Invalid(format!(
                "invalid clock or duplicate declaration on {}",
                node.name
            )));
        }
        for port in &s.watch {
            if !node.outputs.contains_key(port) {
                return Err(Error::Invalid(format!(
                    "unconnected watched link {}:{port}",
                    node.name
                )));
            }
        }
        if s.period.is_some() && node.outputs.values().any(|r| r.minimum() == 0) {
            return Err(Error::Invalid(format!(
                "{} has zero-delay clocked output, use a wire for same-edge signals",
                node.name
            )));
        }
        let driver = |p: &Port| {
            drivers
                .get(&(i, *p))
                .copied()
                .ok_or_else(|| Error::Invalid(format!("unconnected wire input {}:{p}", node.name)))
        };
        for p in &s.sensitive {
            driver(p)?;
        }
        for (&out, inputs) in &s.outputs {
            let key = (i, out);
            let needs = deps.entry(key).or_default();
            for p in inputs {
                let from = driver(p)?;
                if needs.insert(from) {
                    users.entry(from).or_default().push(key);
                }
            }
            if needs.is_empty() {
                ready.insert(key);
            }
        }
    }
    let mut gates = Vec::new();
    while let Some(source) = ready.pop_first() {
        deps.remove(&source);
        gates.push(Gate {
            source,
            targets: fanout.remove(&source).unwrap_or_default(),
        });
        for key in users.remove(&source).unwrap_or_default() {
            let needs = deps.get_mut(&key).unwrap();
            needs.remove(&source);
            if needs.is_empty() {
                ready.insert(key);
            }
        }
    }
    if let Some(mut current) = deps.keys().next().copied() {
        let mut path = Vec::new();
        let mut visited = BTreeMap::new();
        loop {
            if let Some(first) = visited.insert(current, path.len()) {
                path.push(current);
                let names = path[first..]
                    .iter()
                    .rev()
                    .map(|&(i, p)| format!("{}:{p}", nodes[i].name))
                    .collect::<Vec<_>>();
                return Err(Error::Invalid(format!(
                    "combinational cycle: {}",
                    names.join(" -> ")
                )));
            }
            path.push(current);
            current = *deps[&current].first().unwrap();
        }
    }
    Ok(gates)
}

pub(crate) fn edge(at: Tick, period: Tick) -> Result<Tick, Error> {
    at.div_ceil(period)
        .checked_mul(period)
        .ok_or(Error::Overflow)
}
