use super::{Error, Node, NodeId, Port, Report, Synchronizer, Tick, Transport, WireEdge};
use std::{cmp::Reverse, collections::BTreeMap};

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

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum Partition {
    Single,
    Chip,
    Core,
    /// Group instances by the first n dot-separated path components.
    /// A shorter path (such as a shared memory) remains a separate domain.
    Depth(usize),
}

/// Placement is fixed between pauses. Changing a mapping never changes node IDs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Mapper {
    RoundRobin,
    Balanced,
    /// Worker ID for every domain, in final (post-merge) domain order.
    Manual(Vec<usize>),
}

/// Optional weights, keyed by stable instance paths and directed outputs.
/// An unmeasured node or link counts as one. The scale of work and traffic
/// can differ, because affinity only breaks ties within a load budget.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Profile {
    pub work: BTreeMap<String, u64>,
    pub traffic: BTreeMap<(String, Port), u64>,
}

impl Profile {
    /// Use delivery counts as an estimate of work, never wall-clock order.
    /// Local timers count toward work but not toward cross-node traffic.
    pub fn from_trace<M>(report: &Report<M>) -> Result<Self, Error> {
        if report.trace.len() as u64 != report.events {
            return Err(Error::Invalid(
                "collect the complete trace with trace: true".into(),
            ));
        }
        let names = &report.plan.names;
        let mut profile = Self::default();
        for name in names {
            if profile.work.insert(name.clone(), 0).is_some() {
                return Err(Error::Invalid(format!("ambiguous profile path {name}")));
            }
        }
        for event in &report.trace {
            let dst = names
                .get(event.dst)
                .ok_or_else(|| Error::Invalid("unknown trace destination".into()))?;
            *profile.work.get_mut(dst).unwrap() += 1;
            if let Some(src) = event.src.filter(|&s| s != event.dst) {
                let name = names
                    .get(src)
                    .ok_or_else(|| Error::Invalid("unknown trace source".into()))?;
                *profile
                    .traffic
                    .entry((name.clone(), event.out))
                    .or_default() += 1;
            }
        }
        Ok(profile)
    }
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
    pub transport: Transport,
    pub synchronizer: Synchronizer,
    pub mapper: Mapper,
    pub profile: Profile,
    /// Each list forms one domain, overriding the default partition for its
    /// members. A selector matches an instance or subtree at dot boundaries.
    pub groups: Vec<Vec<String>>,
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
            transport: Transport::Direct,
            synchronizer: Synchronizer::Hierarchical,
            mapper: Mapper::Balanced,
            profile: Profile::default(),
            groups: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Plan {
    pub names: Vec<String>,
    /// Domain of each node in registration order.
    pub domains: Vec<usize>,
    /// Worker of each domain. A session can migrate whole domains at a pause.
    pub assignment: Vec<usize>,
    pub workers: usize,
    /// None when no message can cross a domain boundary.
    pub window: Option<Tick>,
    /// (source, output, target, input) edges responsible for automatic merges.
    pub merges: Vec<(NodeId, Port, NodeId, Port)>,
    /// Synchronization group of each domain. Domains touching the same chip
    /// always share one group, including domains that span several chips.
    pub groups: Vec<usize>,
    /// Directed inter-domain links as (source, destination, minimum delay).
    pub edges: Vec<(usize, usize, Tick)>,
}

// Both domains and synchronization groups are equivalence classes. Number
// them densely in registration order, independent of the order of unions.
struct Classes(Vec<usize>);
impl Classes {
    fn new(n: usize) -> Self {
        Self((0..n).collect())
    }
    fn root(&mut self, mut i: usize) -> usize {
        while i != self.0[i] {
            self.0[i] = self.0[self.0[i]];
            i = self.0[i];
        }
        i
    }
    fn join(&mut self, i: usize, j: usize) -> bool {
        let a = self.root(i);
        let b = self.root(j);
        self.0[b] = a;
        a != b
    }
    fn number(mut self) -> (Vec<usize>, usize) {
        let mut ids = BTreeMap::new();
        let numbers = (0..self.0.len())
            .map(|i| {
                let next = ids.len();
                *ids.entry(self.root(i)).or_insert(next)
            })
            .collect();
        (numbers, ids.len())
    }
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Group<'a> {
    Fixed(u32, u32),
    Subtree(&'a str),
    Override(usize),
}

fn requested_domains<M>(nodes: &[Node<M>], opts: &Options) -> Result<Classes, Error> {
    if opts.partition == Partition::Depth(0) {
        return Err(Error::Invalid("partition depth must be positive".into()));
    }
    let mut overrides = vec![None; nodes.len()];
    for (index, paths) in opts.groups.iter().enumerate() {
        if paths.is_empty() {
            return Err(Error::Invalid(format!("empty group {index}")));
        }
        for prefix in paths {
            let mut matched = false;
            for (i, n) in nodes.iter().enumerate() {
                if n.name == *prefix
                    || n.name
                        .strip_prefix(prefix)
                        .is_some_and(|s| s.starts_with('.'))
                {
                    matched = true;
                    if let Some(earlier) = overrides[i].replace(index) {
                        return Err(Error::Invalid(format!(
                            "{} selected twice in groups {earlier} and {index}",
                            n.name
                        )));
                    }
                }
            }
            if !matched {
                return Err(Error::Invalid(format!(
                    "no instance matches group selector '{prefix}'"
                )));
            }
        }
    }

    let mut domains = Classes::new(nodes.len());
    let mut representatives = BTreeMap::new();
    for (i, n) in nodes.iter().enumerate() {
        let p = n.placement;
        let key = match (opts.partition, overrides[i]) {
            (Partition::Single, _) => Group::Fixed(0, 0),
            (_, Some(index)) => Group::Override(index),
            (Partition::Chip, _) => Group::Fixed(p.chip, 0),
            (Partition::Core, _) => Group::Fixed(p.chip, p.core),
            (Partition::Depth(depth), _) => {
                let end = n
                    .name
                    .match_indices('.')
                    .nth(depth - 1)
                    .map_or(n.name.len(), |(pos, _)| pos);
                Group::Subtree(&n.name[..end])
            }
        };
        domains.join(*representatives.entry(key).or_insert(i), i);
    }
    Ok(domains)
}

impl Plan {
    pub(super) fn build<M>(
        nodes: &[Node<M>],
        opts: &Options,
        wires: &[WireEdge],
    ) -> Result<Self, Error> {
        if opts.workers == 0 || opts.max_rounds == 0 {
            return Err(Error::Invalid(
                "workers and max_rounds must be positive".into(),
            ));
        }
        let mut paths = BTreeMap::new();
        for (i, n) in nodes.iter().enumerate() {
            if n.name.split('.').any(|s| s.trim().is_empty())
                || paths.insert(n.name.as_str(), i).is_some()
            {
                return Err(Error::Invalid(format!(
                    "invalid or duplicate instance path '{}'",
                    n.name
                )));
            }
        }
        for name in opts.profile.work.keys() {
            if !paths.contains_key(name.as_str()) {
                return Err(Error::Invalid(format!("unknown profile node {name}")));
            }
        }
        for (name, out) in opts.profile.traffic.keys() {
            if !paths
                .get(name.as_str())
                .is_some_and(|&i| nodes[i].outputs.contains_key(out))
            {
                return Err(Error::Invalid(format!(
                    "unknown profile output {name}:{out}"
                )));
            }
        }
        let mut requested = requested_domains(nodes, opts)?;
        let mut merges = Vec::new();
        let zero = nodes.iter().enumerate().flat_map(|(src, node)| {
            node.outputs
                .iter()
                .filter(|(_, r)| r.minimum() == 0)
                .map(move |(&out, r)| (src, out, r.dst, r.input))
        });
        for (src, out, dst, input) in
            zero.chain(wires.iter().map(|w| (w.src, w.out, w.dst, w.input)))
        {
            if src >= nodes.len() || dst >= nodes.len() {
                return Err(Error::Invalid(format!(
                    "unknown wire endpoint {src}:{out} -> {dst}:{input}"
                )));
            }
            if requested.join(src, dst) {
                if opts.strict {
                    return Err(Error::Invalid(format!(
                        "zero delay across domains on {}:{out} -> {}:{input}",
                        nodes[src].name, nodes[dst].name
                    )));
                }
                merges.push((src, out, dst, input));
            }
        }
        let (domains, count) = requested.number();
        let workers = opts.workers.min(count.max(1));
        let mut groups = Classes::new(count);
        let mut chips = BTreeMap::new();
        let mut edges = Vec::new();
        for (node, &src) in nodes.iter().zip(&domains) {
            groups.join(*chips.entry(node.placement.chip).or_insert(src), src);
            for r in node.outputs.values() {
                let dst = domains[r.dst];
                if src != dst {
                    edges.push((src, dst, r.minimum()));
                }
            }
        }
        let assignment =
            opts.mapper
                .assign_nodes(workers, count, nodes.iter(), &domains, &opts.profile)?;
        Ok(Self {
            names: nodes.iter().map(|n| n.name.clone()).collect(),
            domains,
            workers,
            assignment,
            window: edges.iter().map(|e| e.2).min(),
            merges,
            groups: groups.number().0,
            edges,
        })
    }
}

impl Mapper {
    // Reuse the original profile on resize. The lookup is by stable node ID,
    // regardless of the worker currently holding each domain.
    pub(crate) fn assign_nodes<'a, M: 'a>(
        &self,
        workers: usize,
        count: usize,
        nodes: impl Iterator<Item = &'a Node<M>>,
        domains: &[usize],
        profile: &Profile,
    ) -> Result<Vec<usize>, Error> {
        match self {
            Self::RoundRobin => return Ok((0..count).map(|d| d % workers).collect()),
            Self::Manual(ids) => {
                if ids.len() != count || ids.iter().any(|&id| id >= workers) {
                    return Err(Error::Invalid(format!(
                        "manual mapping needs {count} entries in 0..{workers}"
                    )));
                }
                return Ok(ids.clone());
            }
            Self::Balanced if workers == 1 => return Ok(vec![0; count]),
            Self::Balanced => {}
        }

        let mut work = vec![0u128; count];
        let mut affinity = vec![Vec::new(); count];
        for (node, &src) in nodes.zip(domains) {
            work[src] += u128::from(*profile.work.get(&node.name).unwrap_or(&1));
            for (&out, r) in &node.outputs {
                let dst = domains[r.dst];
                if src == dst {
                    continue;
                }
                let traffic = profile
                    .traffic
                    .get(&(node.name.clone(), out))
                    .copied()
                    .unwrap_or(1);
                affinity[src].push((dst, traffic));
                affinity[dst].push((src, traffic));
            }
        }

        // Largest work first. Prefer links to a worker that fits the target
        // load. Stable ID ties make a saved profile reproducible.
        let target = work.iter().sum::<u128>().div_ceil(workers as u128);
        let mut order: Vec<_> = (0..count).collect();
        order.sort_unstable_by_key(|&i| (Reverse(work[i]), i));
        let mut ids = vec![usize::MAX; count];
        let mut load = vec![0u128; workers];
        let mut members = vec![0usize; workers];
        let mut idle = workers;
        let mut local = vec![0u128; workers];
        for (step, d) in order.into_iter().enumerate() {
            local.fill(0);
            for &(peer, weight) in &affinity[d] {
                if ids[peer] != usize::MAX {
                    local[ids[peer]] += u128::from(weight)
                }
            }
            let owner = (0..workers)
                .filter(|&i| count - step > idle || members[i] == 0)
                .min_by_key(|&i| {
                    (
                        (load[i] + work[d]).saturating_sub(target),
                        Reverse(local[i]),
                        load[i],
                        members[i],
                        i,
                    )
                })
                .unwrap();
            ids[d] = owner;
            idle -= usize::from(members[owner] == 0);
            members[owner] += 1;
            load[owner] += work[d];
        }
        Ok(ids)
    }
}
