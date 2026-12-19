//! Bounded trigger evaluation. A callback sees a paused session after every
//! worker has joined. No trigger action runs inside a user model or on a worker.
use crate::{Error, NodeId, Session, Tick, observe::Watch, trace::Record};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Precision {
    /// Only the final state at each observation boundary. May miss transients.
    Sampled,
    /// Merge private, lossless observations by simulation tick.
    #[default]
    Accurate,
    /// End the slice immediately after the triggering tick.
    Exact,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Hit {
    pub tick: Tick,
    pub paused_at: Tick,
}

#[derive(Debug, Clone)]
pub struct Trigger {
    /// Conjunction of scalar state equalities.
    pub states: Vec<(NodeId, String, u64)>,
    /// Optional pulse on a generated, delivery, or custom event.
    pub event: Option<(NodeId, String)>,
    pub fields: Vec<(String, u64)>,
    pub precision: Precision,
    /// Number of consecutive global ticks, including the triggering tick.
    pub duration: Tick,
    /// Maximum observation interval for Sampled and Accurate.
    pub quantum: Tick,
}
impl Default for Trigger {
    fn default() -> Self {
        Self {
            states: vec![],
            event: None,
            fields: vec![],
            precision: Precision::Accurate,
            duration: 1,
            quantum: 1024,
        }
    }
}

impl Trigger {
    pub fn when(node: NodeId, name: impl Into<String>, value: u64) -> Self {
        Self {
            states: vec![(node, name.into(), value)],
            ..Default::default()
        }
    }
    pub fn on(node: NodeId, kind: impl Into<String>) -> Self {
        Self {
            event: Some((node, kind.into())),
            ..Default::default()
        }
    }
    pub fn and(mut self, node: NodeId, name: impl Into<String>, value: u64) -> Self {
        self.states.push((node, name.into(), value));
        self
    }

    fn matches(&self, values: &[u64]) -> bool {
        self.states
            .iter()
            .zip(values)
            .all(|((_, _, expected), actual)| expected == actual)
    }

    fn event_matches(&self, r: &Record) -> bool {
        self.event
            .as_ref()
            .is_some_and(|(n, k)| *n == r.node && k == r.kind.as_ref())
            && self.fields.iter().all(|(k, v)| {
                r.fields
                    .iter()
                    .any(|(name, value)| k == name.as_ref() && v == value)
            })
    }
}

impl<M: Send> Session<M> {
    /// One-shot arm for [now, end). Duration counts start when armed.
    pub fn run_until_hit(&mut self, end: Tick, rule: &Trigger) -> Result<Option<Hit>, Error> {
        self.check_ready()?;
        if end < self.now()
            || rule.duration == 0
            || rule.quantum == 0
            || (rule.event.is_none() && (rule.states.is_empty() || !rule.fields.is_empty()))
            || (rule.precision == Precision::Sampled
                && (rule.duration != 1 || rule.event.is_some()))
            || (rule.event.is_some() && rule.duration != 1)
        {
            return Err(Error::Invalid(
                "invalid trigger, sampling mode, duration or boundary".into(),
            ));
        }
        let mut subscriptions: BTreeMap<NodeId, Vec<String>> = BTreeMap::new();
        let mut values = vec![];
        for (id, name, _) in &rule.states {
            let field = *self
                .inspect(*id)?
                .get(name)
                .ok_or_else(|| Error::Invalid(format!("unknown field {name}")))?;
            values.push(field.value);
            if rule.precision != Precision::Sampled {
                subscriptions
                    .entry(*id)
                    .or_insert_with(|| vec!["state".into()]);
            }
        }
        if let Some((id, kind)) = &rule.event {
            if self.node(*id).is_none() || kind.is_empty() {
                return Err(Error::Invalid("unknown event node or empty kind".into()));
            }
            subscriptions.entry(*id).or_default().push(kind.clone());
        }
        let mut baselines = Vec::new();
        for (&id, kinds) in &subscriptions {
            let initial = if kinds.iter().any(|k| k == "state") {
                self.inspect(id)?
                    .into_iter()
                    .map(|(k, f)| (k, f.value))
                    .collect()
            } else {
                BTreeMap::new()
            };
            baselines.push((id, kinds, initial));
        }
        for (id, kinds, initial) in baselines {
            let o = self
                .node_mut(id)
                .unwrap()
                .observer
                .get_or_insert_with(Default::default);
            o.watch = Some(Watch {
                kinds: kinds.clone(),
                last: initial,
                rows: vec![],
            });
        }
        let result = self.scan(end, rule, &subscriptions, &mut values);
        for &id in subscriptions.keys() {
            self.node_mut(id).unwrap().observer.as_mut().unwrap().watch = None;
        }
        result
    }

    fn scan(
        &mut self,
        end: Tick,
        rule: &Trigger,
        subscriptions: &BTreeMap<NodeId, Vec<String>>,
        values: &mut [u64],
    ) -> Result<Option<Hit>, Error> {
        let mut since = None;
        while self.now() < end {
            let start = self.now();
            let due = self.next_due().unwrap_or(end).min(end);
            let boundary = match rule.precision {
                Precision::Sampled => {
                    // In an idle gap a false condition stays false. Skip whole
                    // quanta but preserve the original sampling grid.
                    let idle = if rule.matches(values) {
                        0
                    } else {
                        (due - start) / rule.quantum
                    };
                    end.min((start + idle * rule.quantum).saturating_add(rule.quantum))
                }
                Precision::Accurate => {
                    if due > start {
                        due
                    } else {
                        end.min(start.saturating_add(rule.quantum))
                    }
                }
                Precision::Exact => end.min(if due > start { due } else { start + 1 }),
            };
            // No callbacks before due. A duration can mature inside this gap.
            if due > start
                && rule.precision != Precision::Sampled
                && rule.event.is_none()
                && rule.matches(values)
            {
                let first = *since.get_or_insert(start);
                if let Some(tick) = first
                    .checked_add(rule.duration - 1)
                    .filter(|&t| t < boundary)
                {
                    let paused_at = if rule.precision == Precision::Exact {
                        tick + 1
                    } else {
                        // Skip empty quanta, but stop at the end of the one
                        // containing the hit, even when the next event is far away.
                        let left = rule.quantum - (tick - start) % rule.quantum;
                        boundary.min(tick.saturating_add(left))
                    };
                    self.run_until(paused_at)?;
                    return Ok(Some(Hit { tick, paused_at }));
                }
            }
            self.run_until(boundary)?;
            if rule.precision == Precision::Sampled {
                for ((id, name, _), value) in rule.states.iter().zip(values.iter_mut()) {
                    *value = self
                        .inspect(*id)?
                        .get(name)
                        .ok_or_else(|| Error::Invalid(format!("missing field {name}")))?
                        .value;
                }
                if rule.matches(values) {
                    return Ok(Some(Hit {
                        tick: boundary - 1,
                        paused_at: boundary,
                    }));
                }
                continue;
            }
            let mut rows = vec![];
            for &id in subscriptions.keys() {
                rows.append(
                    &mut self
                        .node_mut(id)
                        .unwrap()
                        .observer
                        .as_mut()
                        .unwrap()
                        .watch
                        .as_mut()
                        .unwrap()
                        .rows,
                );
            }
            rows.sort_unstable_by_key(|r| (r.now, r.node, r.order));
            let mut remaining = &rows[..];
            let mut cursor = start;
            while cursor < boundary {
                let mut pulse = false;
                // Never evaluate a compound condition between same-tick changes.
                while let Some((r, rest)) = remaining.split_first().filter(|(r, _)| r.now == cursor)
                {
                    pulse |= rule.event_matches(r);
                    if r.kind == "state" {
                        for ((id, key, _), v) in rule.states.iter().zip(values.iter_mut()) {
                            if *id == r.node
                                && let Some((_, val)) =
                                    r.fields.iter().find(|(k, _)| k.as_ref() == key)
                            {
                                *v = *val;
                            }
                        }
                    }
                    remaining = rest;
                }
                let next = remaining.first().map_or(boundary, |r| r.now);
                if rule.matches(values) && (rule.event.is_none() || pulse) {
                    let first = *since.get_or_insert(cursor);
                    if let Some(tick) = first.checked_add(rule.duration - 1).filter(|&t| t < next) {
                        return Ok(Some(Hit {
                            tick,
                            paused_at: boundary,
                        }));
                    }
                } else {
                    since = None;
                }
                cursor = next;
            }
        }
        Ok(None)
    }

    /// An action can inspect, dump rings, notify, switch sinks or request a
    /// checkpoint. Errors propagate; the action never runs on a speculative state.
    pub fn run_triggered(
        &mut self,
        end: Tick,
        rule: &Trigger,
        action: impl FnOnce(&mut Self, Hit) -> Result<(), Error>,
    ) -> Result<Option<Hit>, Error> {
        let hit = self.run_until_hit(end, rule)?;
        if let Some(h) = hit {
            action(self, h)?;
        }
        Ok(hit)
    }
}
