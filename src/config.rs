//! TOML front end for the same system description a Rust builder constructs.
pub use crate::assembly::{LinkSpec, NodeSpec, System as Topology, WireSpec};
use crate::{Error, Mapper, Options, Partition, Port, Profile, Synchronizer, Tick, Transport};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    grid: Option<Grid>,
    nodes: Vec<Instance>,
    #[serde(default)]
    links: Vec<Connection>,
    #[serde(default)]
    wires: Vec<WireSpec>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Grid {
    chips: u32,
    cores: u32,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Instance {
    name: String,
    kind: String,
    chip: Option<u32>,
    core: Option<u32>,
    #[serde(default)]
    params: BTreeMap<String, u64>,
}

#[derive(Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum Pattern {
    #[default]
    Pair,
    Ring,
    Mesh,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Connection {
    from: String,
    out: Port,
    to: String,
    input: Port,
    latency: Tick,
    bytes_per_tick: Option<u64>,
    #[serde(default)]
    topology: Pattern,
    columns: Option<u32>,
    #[serde(default)]
    replace: bool,
}

fn name(s: &str, chip: u32, core: u32) -> String {
    s.replace("{chip}", &chip.to_string())
        .replace("{core}", &core.to_string())
}

fn shape(paths: &[&str], grid: Option<&Grid>) -> Result<(u32, u32), Error> {
    let (mut chips, mut cores) = (1, 1);
    for path in paths {
        if name(path, 0, 0).contains(['{', '}']) {
            return Err(Error::Invalid(format!("unknown placeholder in '{path}'")));
        }
        for (key, size) in [("{chip}", &mut chips), ("{core}", &mut cores)] {
            if path.contains(key) {
                let g =
                    grid.ok_or_else(|| Error::Invalid(format!("missing [grid] for '{path}'")))?;
                *size = if key == "{chip}" { g.chips } else { g.cores };
            }
        }
    }
    Ok((chips, cores))
}

impl Connection {
    // Return (target chip, output offset, input offset) in fixed port order.
    fn neighbors(&self, i: u32, n: u32) -> Result<Vec<(u32, Port, Port)>, Error> {
        if self.topology != Pattern::Mesh && self.columns.is_some() {
            return Err(Error::Invalid("columns applies only to mesh".into()));
        }
        if self.topology != Pattern::Pair
            && (!self.from.contains("{chip}") || !self.to.contains("{chip}"))
        {
            return Err(Error::Invalid(
                "ring and mesh need {chip} in both endpoints".into(),
            ));
        }
        match self.topology {
            Pattern::Pair => Ok(vec![(i, 0, 0)]),
            Pattern::Ring => Ok(vec![((i + 1) % n, 0, 0)]),
            Pattern::Mesh => {
                let cols = self.columns.unwrap_or(0);
                if cols == 0 || !n.is_multiple_of(cols) {
                    return Err(Error::Invalid(format!(
                        "invalid mesh width {cols} for {n} chips"
                    )));
                }
                // East, west, south and north. Do not wrap at row boundaries.
                let mut targets = Vec::new();
                if i % cols + 1 < cols {
                    targets.push((i + 1, 0, 1))
                }
                if !i.is_multiple_of(cols) {
                    targets.push((i - 1, 1, 0))
                }
                if i < n - cols {
                    targets.push((i + cols, 2, 3))
                }
                if i >= cols {
                    targets.push((i - cols, 3, 2))
                }
                Ok(targets)
            }
        }
    }
}

impl Topology {
    pub fn parse(text: &str) -> Result<Self, Error> {
        Self::parse_with_limit(text, 1_000_000)
    }

    /// Bound accidental wildcard expansion before constructing models.
    /// The limit counts all expanded nodes, links, overrides and wires.
    pub fn parse_with_limit(text: &str, mut limit: usize) -> Result<Self, Error> {
        let File {
            grid,
            nodes,
            links,
            wires,
        } = toml::from_str(text).map_err(|e| Error::Invalid(e.to_string()))?;
        let grid = grid.as_ref();
        if grid.is_some_and(|g| g.chips == 0 || g.cores == 0) {
            return Err(Error::Invalid("grid dimensions must be positive".into()));
        }
        let mut charge = || {
            limit = limit
                .checked_sub(1)
                .ok_or_else(|| Error::Invalid("TOML expansion limit exceeded".into()))?;
            Ok::<_, Error>(())
        };
        let mut system = Self::default();
        for node in nodes {
            let (chips, cores) = shape(&[&node.name], grid)?;
            if (node.name.contains("{chip}") && node.chip.is_some())
                || (node.name.contains("{core}") && node.core.is_some())
            {
                return Err(Error::Invalid(format!(
                    "ambiguous placement '{}'",
                    node.name
                )));
            }
            for chip in 0..chips {
                for core in 0..cores {
                    charge()?;
                    system.nodes.push(NodeSpec {
                        name: name(&node.name, chip, core),
                        kind: node.kind.clone(),
                        chip: node.chip.unwrap_or(chip),
                        core: node.core.unwrap_or(core),
                        params: node.params.clone(),
                    });
                }
            }
        }

        let ids = Self::index_nodes(&system.nodes)?;
        let mut replaced = BTreeSet::new();
        let mut slots: BTreeMap<(String, Port), usize> = BTreeMap::new();
        for link in links {
            let (chips, cores) = shape(&[&link.from, &link.to], grid)?;
            if link.replace && (link.from.contains('{') || link.to.contains('{')) {
                return Err(Error::Invalid("replace needs literal endpoints".into()));
            }
            Self::check_link_timing(&link.from, link.out, link.latency, link.bytes_per_tick)?;
            for chip in 0..chips {
                let neighbors = link.neighbors(chip, chips)?;
                // A 1x1 mesh emits no links. Its endpoint templates must still resolve.
                if neighbors.is_empty() {
                    for core in 0..cores {
                        Self::check_endpoint(&ids, &name(&link.from, chip, core), link.out)?;
                        Self::check_endpoint(&ids, &name(&link.to, chip, core), link.input)?;
                    }
                }
                for (dst, out, input) in neighbors {
                    for core in 0..cores {
                        charge()?;
                        let e = LinkSpec {
                            from: name(&link.from, chip, core),
                            to: name(&link.to, dst, core),
                            out: link.out.checked_add(out).ok_or(Error::Overflow)?,
                            input: link.input.checked_add(input).ok_or(Error::Overflow)?,
                            latency: link.latency,
                            bytes_per_tick: link.bytes_per_tick,
                        };
                        // Check each declaration before another one can replace it.
                        Self::check_endpoint(&ids, &e.from, e.out)?;
                        Self::check_endpoint(&ids, &e.to, e.input)?;
                        let key = (e.from.clone(), e.out);
                        match (slots.get(&key), link.replace) {
                            (Some(&slot), true) => {
                                if !replaced.insert(slot) {
                                    return Err(Error::Invalid(format!(
                                        "duplicate replacement at {}:{}",
                                        e.from, e.out
                                    )));
                                }
                                system.links[slot] = e;
                            }
                            (None, false) => {
                                slots.insert(key, system.links.len());
                                system.links.push(e);
                            }
                            (Some(_), false) => {
                                return Err(Error::Invalid(format!(
                                    "duplicate link output {}:{}",
                                    e.from, e.out
                                )));
                            }
                            (None, true) => {
                                return Err(Error::Invalid(format!(
                                    "no link to replace at {}:{}",
                                    e.from, e.out
                                )));
                            }
                        }
                    }
                }
            }
        }
        for wire in wires {
            let (chips, cores) = shape(&[&wire.from, &wire.to], grid)?;
            for chip in 0..chips {
                for core in 0..cores {
                    charge()?;
                    system.wires.push(WireSpec {
                        from: name(&wire.from, chip, core),
                        to: name(&wire.to, chip, core),
                        out: wire.out,
                        input: wire.input,
                    });
                }
            }
        }
        Self::check_wires(&ids, &system.wires)?;
        Ok(system)
    }
}

// Keep deployment choices separate from the hardware file. The same expanded
// graph can be replayed without any edits to its connectivity.
#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct Settings {
    workers: Option<usize>,
    partition: Option<String>,
    depth: Option<usize>,
    groups: Vec<Vec<String>>,
    mapper: Option<String>,
    assignment: Option<Vec<usize>>,
    synchronizer: Option<String>,
    transport: Option<String>,
    trace: bool,
    strict: bool,
    max_rounds: Option<u32>,
    max_events: Option<u64>,
}

impl Options {
    /// Read run options from an independent TOML document.
    pub fn from_toml(text: &str) -> Result<Self, Error> {
        let s: Settings = toml::from_str(text).map_err(|e| Error::Invalid(e.to_string()))?;
        let defaults = Self::default();
        let partition = match (s.partition.as_deref(), s.depth) {
            (None, None) => defaults.partition,
            (Some("single"), None) => Partition::Single,
            (Some("chip"), None) => Partition::Chip,
            (Some("core"), None) => Partition::Core,
            (Some("depth") | None, Some(n)) if n > 0 => Partition::Depth(n),
            _ => {
                return Err(Error::Invalid(
                    "choose partition = single, chip, core or a positive depth".into(),
                ));
            }
        };
        let mapper = match (s.mapper.as_deref(), s.assignment) {
            (None, None) => defaults.mapper,
            (Some("balanced"), None) => Mapper::Balanced,
            (Some("round_robin"), None) => Mapper::RoundRobin,
            (Some("manual") | None, Some(ids)) => Mapper::Manual(ids),
            _ => {
                return Err(Error::Invalid(
                    "mapper must be balanced, round_robin or manual with assignment".into(),
                ));
            }
        };
        let transport = match s.transport.as_deref() {
            None => defaults.transport,
            Some("central") => Transport::Central,
            Some("direct") => Transport::Direct,
            _ => return Err(Error::Invalid("transport must be central or direct".into())),
        };
        let synchronizer = match s.synchronizer.as_deref() {
            None => defaults.synchronizer,
            Some("global") => Synchronizer::Global,
            Some("hierarchical") => Synchronizer::Hierarchical,
            _ => {
                return Err(Error::Invalid(
                    "synchronizer must be global or hierarchical".into(),
                ));
            }
        };
        let workers = s.workers.unwrap_or(defaults.workers);
        let max_rounds = s.max_rounds.unwrap_or(defaults.max_rounds);
        if workers == 0 || max_rounds == 0 {
            return Err(Error::Invalid(
                "workers and max_rounds must be positive".into(),
            ));
        }
        Ok(Self {
            partition,
            workers,
            groups: s.groups,
            mapper,
            transport,
            synchronizer,
            trace: s.trace,
            strict: s.strict,
            max_rounds,
            max_events: s.max_events.unwrap_or(defaults.max_events),
            ..defaults
        })
    }
}

// TOML cannot encode a (source path, port) tuple as a table key.
#[derive(serde::Serialize, Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct Weights {
    work: BTreeMap<String, u64>,
    traffic: Vec<OutputWeight>,
}

#[derive(serde::Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct OutputWeight {
    from: String,
    out: Port,
    count: u64,
}

impl Profile {
    pub fn to_toml(&self) -> Result<String, Error> {
        let traffic = self
            .traffic
            .iter()
            .map(|((from, out), count)| OutputWeight {
                from: from.clone(),
                out: *out,
                count: *count,
            })
            .collect();
        toml::to_string(&Weights {
            work: self.work.clone(),
            traffic,
        })
        .map_err(|e| Error::Invalid(e.to_string()))
    }

    pub fn from_toml(text: &str) -> Result<Self, Error> {
        let file: Weights = toml::from_str(text).map_err(|e| Error::Invalid(e.to_string()))?;
        let mut traffic = BTreeMap::new();
        for OutputWeight { from, out, count } in file.traffic {
            if traffic.insert((from.clone(), out), count).is_some() {
                return Err(Error::Invalid(format!(
                    "duplicate profile entry {from}:{out}"
                )));
            }
        }
        Ok(Self {
            work: file.work,
            traffic,
        })
    }
}
