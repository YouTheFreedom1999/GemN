use super::{Error, Node, NodeId, Port, Tick};
use std::collections::BTreeMap;

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct Placement {
    pub chip: u32,
    pub core: u32,
}
impl Placement {
    pub const fn new(chip: u32, core: u32) -> Self {
        Self { chip, core }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Partition {
    Single,
    Chip,
    Core,
}

#[derive(Debug, Clone)]
pub struct Options {
    pub partition: Partition,
    pub workers: usize,
    /// Reject zero-delay edges between requested domains instead of merging.
    pub strict: bool,
    /// Retain a canonical log of all delivered events (including timers).
    pub trace: bool,
    pub max_rounds: u32,
    pub max_events: u64,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            partition: Partition::Chip,
            workers: 1,
            strict: false,
            trace: false,
            max_rounds: 1024,
            max_events: u64::MAX,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Plan {
    pub names: Vec<String>,
    /// Domain of each node in registration order.
    pub domains: Vec<usize>,
    /// Worker of each domain. A domain never migrates during a run.
    pub assignment: Vec<usize>,
    pub workers: usize,
    /// None when no message can cross a domain boundary.
    pub window: Option<Tick>,
    /// (source, output, target, input) edges responsible for automatic merges.
    pub merges: Vec<(NodeId, Port, NodeId, Port)>,
}

// Resolve all mandatory unions before numbering domains, including indirect
// dependencies such as Chip0 -> Chip1 -> Chip2.
fn root(parent: &mut [usize], mut i: usize) -> usize {
    while i != parent[i] {
        parent[i] = parent[parent[i]];
        i = parent[i];
    }
    i
}

impl Plan {
    pub(super) fn build<M>(nodes: &[Node<M>], opts: &Options) -> Result<Self, Error> {
        if opts.workers == 0 || opts.max_rounds == 0 {
            return Err(Error::Invalid(
                "workers and max_rounds must be positive".into(),
            ));
        }
        let mut groups = BTreeMap::new();
        let mut parent = Vec::with_capacity(nodes.len());
        for (id, node) in nodes.iter().enumerate() {
            let p = node.placement;
            let group = match opts.partition {
                Partition::Single => (0, 0),
                Partition::Chip => (p.chip, 0),
                Partition::Core => (p.chip, p.core),
            };
            parent.push(*groups.entry(group).or_insert(id));
        }

        let mut merges = Vec::new();
        for (src, node) in nodes.iter().enumerate() {
            for (&out, r) in &node.outputs {
                if r.minimum() > 0 {
                    continue;
                }
                let a = root(&mut parent, src);
                let b = root(&mut parent, r.dst);
                if a == b {
                    continue;
                }
                if opts.strict {
                    return Err(Error::Invalid(format!(
                        "zero delay across domains on {}:{out} -> {}:{}",
                        node.name, nodes[r.dst].name, r.input
                    )));
                }
                parent[b] = a;
                merges.push((src, out, r.dst, r.input));
            }
        }
        let mut numbering = BTreeMap::new();
        let domains: Vec<_> = (0..nodes.len())
            .map(|id| {
                let next = numbering.len();
                *numbering.entry(root(&mut parent, id)).or_insert(next)
            })
            .collect();
        let mut window = None;
        for (src, node) in nodes.iter().enumerate() {
            for r in node.outputs.values() {
                if domains[src] != domains[r.dst] {
                    let d = r.minimum();
                    window = Some(window.map_or(d, |old: Tick| old.min(d)));
                }
            }
        }
        let workers = opts.workers.min(numbering.len().max(1));
        Ok(Self {
            names: nodes.iter().map(|n| n.name.clone()).collect(),
            domains,
            workers,
            assignment: (0..numbering.len()).map(|d| d % workers).collect(),
            window,
            merges,
        })
    }
}
