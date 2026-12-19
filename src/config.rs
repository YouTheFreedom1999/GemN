//! Optional declarative wiring. The user supplies the model factory and stimuli.
use crate::{Error, Link, Model, Placement, Port, Simulation, Tick};
use serde::Deserialize;
use std::collections::BTreeMap;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeSpec {
    pub name: String,
    pub kind: String,
    pub chip: u32,
    pub core: u32,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Wire {
    from: String,
    out: Port,
    to: String,
    input: Port,
    latency: Tick,
    bytes_per_tick: Option<u64>,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Topology {
    nodes: Vec<NodeSpec>,
    #[serde(default)]
    links: Vec<Wire>,
}

impl Topology {
    pub fn parse(text: &str) -> Result<Self, Error> {
        let topology: Self = toml::from_str(text).map_err(|e| Error::Invalid(e.to_string()))?;
        if topology.nodes.is_empty() {
            return Err(Error::Invalid("no nodes".into()));
        }
        Ok(topology)
    }

    pub fn build<M>(
        &self,
        mut factory: impl FnMut(&NodeSpec) -> Result<Box<dyn Model<M>>, Error>,
    ) -> Result<Simulation<M>, Error> {
        let mut sim = Simulation::new();
        let mut ids = BTreeMap::new();
        for n in &self.nodes {
            if n.name.trim().is_empty() || ids.contains_key(&n.name) {
                return Err(Error::Invalid(format!(
                    "duplicate or empty node name '{}'",
                    n.name
                )));
            }
            let id = sim.add_boxed(n.name.clone(), Placement::new(n.chip, n.core), factory(n)?);
            ids.insert(&n.name, id);
        }
        let lookup = |s: &String| {
            ids.get(s)
                .copied()
                .ok_or_else(|| Error::Invalid(format!("unknown node '{s}'")))
        };
        for wire in &self.links {
            let link = match wire.bytes_per_tick {
                Some(rate) => Link::limited(wire.latency, rate),
                None => Link::new(wire.latency),
            };
            sim.connect(
                lookup(&wire.from)?,
                wire.out,
                lookup(&wire.to)?,
                wire.input,
                link,
            )?;
        }
        Ok(sim)
    }

    /// Node IDs use the declaration order, never the order of a name map.
    pub fn id(&self, name: &str) -> Result<usize, Error> {
        self.nodes
            .iter()
            .position(|n| n.name == name)
            .ok_or_else(|| Error::Invalid(format!("unknown node '{name}'")))
    }
}
