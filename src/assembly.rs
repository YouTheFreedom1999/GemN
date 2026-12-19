//! Shared, fully expanded system description. No file format is required.
//! Node declaration order sets stable IDs, independent of thread assignment.

use crate::{Error, Link, Model, NodeId, Placement, Port, Simulation, Tick};
use std::collections::{BTreeMap, BTreeSet};

/// A leaf instance. Dots separate its hardware path components.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeSpec {
    pub name: String,
    pub kind: String,
    pub chip: u32,
    pub core: u32,
    /// Model-specific unsigned parameters, interpreted by the factory.
    pub params: BTreeMap<String, u64>,
}
impl NodeSpec {
    pub fn new(name: impl Into<String>, kind: impl Into<String>, placement: Placement) -> Self {
        Self {
            name: name.into(),
            kind: kind.into(),
            chip: placement.chip,
            core: placement.core,
            params: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinkSpec {
    pub from: String,
    pub out: Port,
    pub to: String,
    pub input: Port,
    pub latency: Tick,
    pub bytes_per_tick: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    feature = "config",
    derive(serde::Deserialize),
    serde(deny_unknown_fields)
)]
pub struct WireSpec {
    pub from: String,
    pub out: Port,
    pub to: String,
    pub input: Port,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct System {
    pub nodes: Vec<NodeSpec>,
    pub links: Vec<LinkSpec>,
    pub wires: Vec<WireSpec>,
}

impl System {
    /// Check topology errors before constructing any live model.
    pub(crate) fn index_nodes(nodes: &[NodeSpec]) -> Result<BTreeMap<&str, NodeId>, Error> {
        if nodes.is_empty() {
            return Err(Error::Invalid("no nodes".into()));
        }
        let mut ids = BTreeMap::new();
        for (i, n) in nodes.iter().enumerate() {
            if n.name.split('.').any(|s| s.trim().is_empty())
                || ids.insert(n.name.as_str(), i).is_some()
            {
                return Err(Error::Invalid(format!(
                    "invalid or duplicate instance path '{}'",
                    n.name
                )));
            }
            if n.kind.trim().is_empty() {
                return Err(Error::Invalid(format!("empty model type for '{}'", n.name)));
            }
        }
        Ok(ids)
    }

    pub(crate) fn check_endpoint(
        ids: &BTreeMap<&str, NodeId>,
        name: &str,
        port: Port,
    ) -> Result<(), Error> {
        if ids.contains_key(name) {
            Ok(())
        } else {
            Err(Error::Invalid(format!("unknown endpoint {name}:{port}")))
        }
    }

    pub(crate) fn check_link_timing(
        from: &str,
        out: Port,
        latency: Tick,
        bytes_per_tick: Option<u64>,
    ) -> Result<(), Error> {
        if bytes_per_tick == Some(0) {
            return Err(Error::Invalid(format!("zero bandwidth at {from}:{out}")));
        }
        if bytes_per_tick.is_some() && latency == Tick::MAX {
            return Err(Error::Overflow);
        }
        Ok(())
    }

    pub(crate) fn check_wires(
        ids: &BTreeMap<&str, NodeId>,
        wires: &[WireSpec],
    ) -> Result<(), Error> {
        let mut driven = BTreeSet::new();
        for e in wires {
            Self::check_endpoint(ids, &e.from, e.out)?;
            Self::check_endpoint(ids, &e.to, e.input)?;
            if !driven.insert((&e.to, e.input)) {
                return Err(Error::Invalid(format!(
                    "multiple wire drivers on {}:{}",
                    e.to, e.input
                )));
            }
        }
        Ok(())
    }

    fn index(&self) -> Result<BTreeMap<&str, NodeId>, Error> {
        let ids = Self::index_nodes(&self.nodes)?;
        let mut drivers = BTreeSet::new();
        for e in &self.links {
            Self::check_endpoint(&ids, &e.from, e.out)?;
            Self::check_endpoint(&ids, &e.to, e.input)?;
            if !drivers.insert((&e.from, e.out)) {
                return Err(Error::Invalid(format!(
                    "duplicate link output {}:{}",
                    e.from, e.out
                )));
            }
            Self::check_link_timing(&e.from, e.out, e.latency, e.bytes_per_tick)?;
        }
        Self::check_wires(&ids, &self.wires)?;
        Ok(ids)
    }

    pub fn validate(&self) -> Result<(), Error> {
        self.index().map(|_| ())
    }

    pub fn build<M>(
        &self,
        mut factory: impl FnMut(&NodeSpec) -> Result<Box<dyn Model<M>>, Error>,
    ) -> Result<Simulation<M>, Error> {
        let ids = self.index()?;
        let mut sim = Simulation::new();
        for n in &self.nodes {
            sim.add_boxed(n.name.clone(), Placement::new(n.chip, n.core), factory(n)?);
        }
        for e in &self.links {
            let link = match e.bytes_per_tick {
                Some(rate) => Link::limited(e.latency, rate),
                None => Link::new(e.latency),
            };
            sim.connect(
                ids[e.from.as_str()],
                e.out,
                ids[e.to.as_str()],
                e.input,
                link,
            )?;
        }
        for e in &self.wires {
            sim.wire(ids[e.from.as_str()], e.out, ids[e.to.as_str()], e.input)?;
        }
        Ok(sim)
    }

    pub fn id(&self, name: &str) -> Result<NodeId, Error> {
        self.nodes
            .iter()
            .position(|n| n.name == name)
            .ok_or_else(|| Error::Invalid(format!("unknown node '{name}'")))
    }
}
