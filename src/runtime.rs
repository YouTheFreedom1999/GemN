mod exchange;
use crate::{Context, Error, Event, Node, NodeId, Options, Plan, Simulation, Tick};
pub use exchange::{Synchronizer, Transport};
use std::{
    cmp::{Ordering, Reverse},
    collections::{BTreeMap, BTreeSet, BinaryHeap},
    panic::{AssertUnwindSafe, catch_unwind},
    sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    time::{Duration, Instant},
};

#[derive(Debug, Default)]
pub struct WorkerStats {
    pub events: u64,
    pub batches: u64,
    pub ticks: u64,
    pub last_tick: Tick,
    pub active: Duration,
    /// Time blocked waiting for a command, including coordinator and idle time.
    pub waiting: Duration,
}

#[derive(Debug)]
pub struct Report<M> {
    pub plan: Plan,
    pub trace: Vec<Event<M>>,
    pub events: u64,
    pub last_tick: Tick,
    pub windows: u64,
    pub outer_windows: u64,
    pub cross_events: u64,
    pub stats: Vec<WorkerStats>,
}

// The heap key includes the consuming edge. An off-edge message retains its
// true arrival time and is sampled on the first edge at or after arrival.
struct Queued<M>(Tick, Event<M>);
impl<M> PartialEq for Queued<M> {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0 && self.1.key() == other.1.key()
    }
}
impl<M> Eq for Queued<M> {}
impl<M> Ord for Queued<M> {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .0
            .cmp(&self.0)
            .then_with(|| other.1.key().cmp(&self.1.key()))
    }
}
impl<M> PartialOrd for Queued<M> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Default)]
struct Edge {
    ticks: Vec<NodeId>,
    // Re-evaluate after a commit or a one-edge input pulse, without
    // scheduling a model tick until a watched input actually changes.
    refresh: Vec<NodeId>,
}
struct Domain<M> {
    nodes: BTreeMap<NodeId, Node<M>>,
    queue: BinaryHeap<Queued<M>>,
    // Continuous activity does not allocate a timer event per model.
    active: BTreeMap<Tick, Edge>,
    gates: Vec<crate::clock::Gate>,
}
struct Worker<M> {
    domains: BTreeMap<usize, Domain<M>>,
    stats: WorkerStats,
    trace: Vec<Event<M>>,
}
struct Control<'a> {
    opts: &'a Options,
    plan: &'a Plan,
    bootstrap: Vec<usize>,
    remaining: AtomicU64,
    cancelled: AtomicBool,
}
struct Job<M> {
    group: Option<usize>,
    end: u128,
    incoming: Vec<Event<M>>,
}
struct Step<M> {
    next: Option<Tick>,
    outgoing: Vec<Event<M>>,
}
fn earlier(a: &mut Option<Tick>, t: Tick) {
    *a = Some(a.map_or(t, |old| old.min(t)));
}

impl Control<'_> {
    fn check(&self, n: u64, name: &str, at: Tick) -> Result<(), Error> {
        if self.cancelled.load(Relaxed) {
            return Err(Error::Worker("cancelled".into()));
        }
        if self.opts.max_events != u64::MAX
            && self
                .remaining
                .try_update(Relaxed, Relaxed, |r| r.checked_sub(n))
                .is_err()
        {
            return Err(Error::Limit(format!("event budget at {name} tick {at}")));
        }
        Ok(())
    }
}

// Only a domain owner may mutate its models, event heap and register bank.
struct Execution<'a, 'b, M> {
    ctl: &'a Control<'b>,
    stats: &'a mut WorkerStats,
    trace: &'a mut Vec<Event<M>>,
    outgoing: &'a mut Vec<Event<M>>,
    domain: usize,
    end: u128,
}

impl<M> Domain<M> {
    fn new() -> Self {
        Self {
            nodes: BTreeMap::new(),
            queue: BinaryHeap::new(),
            active: BTreeMap::new(),
            gates: Vec::new(),
        }
    }
    fn enqueue(&mut self, e: Event<M>) -> Result<(), Error> {
        let due = match self.nodes[&e.dst].setup.period {
            Some(period) => crate::clock::edge(e.at, period)?,
            None => e.at,
        };
        self.queue.push(Queued(due, e));
        Ok(())
    }
    fn next(&self) -> Option<Tick> {
        self.queue
            .peek()
            .map(|q| q.0)
            .into_iter()
            .chain(self.active.first_key_value().map(|(&t, _)| t))
            .min()
    }

    fn invoke(
        &mut self,
        exec: &mut Execution<'_, '_, M>,
        id: NodeId,
        now: Tick,
        mut batch: Vec<Event<M>>,
    ) -> Result<(), Error> {
        let node = self.nodes.get_mut(&id).unwrap();
        let n = batch.len() as u64;
        // Empty active ticks also consume budget so a free-running clock
        // cannot silently bypass the runaway-simulation guard.
        exec.ctl.check(n.max(1), &node.name, now)?;
        exec.stats.events += n;
        exec.stats.batches += 1;
        exec.stats.last_tick = exec.stats.last_tick.max(now);
        let clock = node.setup.period;
        let round = if clock.is_some() { 0 } else { batch[0].round };
        let mut pending = Vec::new();
        let mut wake = Vec::new();
        let mut ctx = Context {
            now,
            round,
            id,
            seq: &mut node.seq,
            outputs: &mut node.outputs,
            pending: &mut pending,
            setup: &node.setup,
            pins: &node.pins,
            wake: &mut wake,
        };
        if clock.is_some() {
            exec.stats.ticks += 1;
            node.model.tick(&mut ctx, &batch)
        } else {
            node.model.on_event(&mut ctx, &batch)
        }
        .map_err(|err| match err {
            Error::Model(why) => {
                Error::Model(format!("{} tick {now}, round {round}: {why}", node.name))
            }
            e => e,
        })?;
        if exec.ctl.opts.trace {
            exec.trace.append(&mut batch);
        }
        for deadline in wake {
            self.active.entry(deadline).or_default().ticks.push(id);
        }
        for e in pending {
            if exec.ctl.plan.domains[e.dst] == exec.domain {
                self.enqueue(e)?
            } else {
                if u128::from(e.at) < exec.end {
                    return Err(Error::Invalid(format!(
                        "late message {id}:{} -> {}:{} at {}",
                        e.out, e.dst, e.input, e.at
                    )));
                }
                exec.outgoing.push(e);
            }
        }
        Ok(())
    }

    fn advance(&mut self, now: Tick, exec: &mut Execution<'_, '_, M>) -> Result<(), Error> {
        let mut samples: BTreeMap<NodeId, Vec<Event<M>>> = BTreeMap::new();
        // Drain all delta rounds before clocked sampling. Clocked outputs are
        // positive-delay links; same-edge dependencies use the wire graph.
        while let Some(Queued(due, e)) = self.queue.peek() {
            if *due != now {
                break;
            }
            let (round, id) = (e.round, e.dst);
            if round >= exec.ctl.opts.max_rounds {
                return Err(Error::Limit(format!(
                    "zero-delay cycle? {}:{} at tick {now}, round {round}, source {:?}:{}",
                    self.nodes[&id].name, e.input, e.src, e.out
                )));
            }
            if self.nodes[&id].setup.period.is_some() {
                samples
                    .entry(id)
                    .or_default()
                    .push(self.queue.pop().unwrap().1);
            } else {
                let mut batch = Vec::new();
                while self
                    .queue
                    .peek()
                    .is_some_and(|Queued(at, e)| (*at, e.round, e.dst) == (now, round, id))
                {
                    batch.push(self.queue.pop().unwrap().1)
                }
                self.invoke(exec, id, now, batch)?;
            }
        }
        let edge = self.active.remove(&now).unwrap_or_default();
        let mut active: BTreeSet<_> = edge.ticks.into_iter().collect();
        active.extend(samples.keys().copied());
        let refresh: BTreeSet<_> = edge.refresh.into_iter().collect();
        let mut changed = BTreeSet::new();
        for gate in &self.gates {
            let (src, out) = gate.source;
            let node = &self.nodes[&src];
            if !refresh.contains(&src)
                && !samples.contains_key(&src)
                && !node.setup.outputs[&out]
                    .iter()
                    .any(|&p| changed.contains(&(src, p)))
            {
                continue;
            }
            let pins = crate::Pins {
                values: &node.pins,
                allowed: &node.setup.outputs[&out],
            };
            let batch = samples.get(&src).map_or(&[][..], Vec::as_slice);
            let word = node.model.comb(out, &pins, batch)?;
            for &(dst, input) in &gate.targets {
                let node = self.nodes.get_mut(&dst).unwrap();
                if node.pins.insert(input, word) != Some(word) {
                    changed.insert((dst, input));
                    if node.setup.sensitive.contains(&input) {
                        active.insert(dst);
                    }
                }
            }
        }
        // Multiple simultaneous reasons merge into one tick. No payload is
        // coalesced. All comb expressions above saw the old register values.
        for &id in &active {
            self.invoke(exec, id, now, samples.remove(&id).unwrap_or_default())?;
        }
        for id in active {
            let node = self.nodes.get_mut(&id).unwrap();
            node.model.commit();
            let repeat = node.model.active();
            if repeat || !node.setup.outputs.is_empty() {
                let Some(next) = now.checked_add(node.setup.period.unwrap()) else {
                    if repeat {
                        return Err(Error::Overflow);
                    }
                    // No later representable edge can sample this output.
                    continue;
                };
                let edge = self.active.entry(next).or_default();
                if repeat {
                    edge.ticks.push(id);
                }
                if !node.setup.outputs.is_empty() {
                    edge.refresh.push(id);
                }
            }
        }
        Ok(())
    }
}

impl<M> Worker<M> {
    fn new() -> Self {
        Self {
            domains: BTreeMap::new(),
            stats: WorkerStats::default(),
            trace: Vec::new(),
        }
    }
    fn step(&mut self, ctl: &Control<'_>, job: Job<M>) -> Result<Step<M>, Error> {
        let started = Instant::now();
        let mut result = Step {
            next: None,
            outgoing: Vec::new(),
        };
        for e in job.incoming {
            self.domains
                .get_mut(&ctl.plan.domains[e.dst])
                .unwrap()
                .enqueue(e)?;
        }
        // Earliest local domain first, even in windows with no finite end.
        // A self-scheduling clock cannot starve another domain on this worker.
        let mut ready: BinaryHeap<_> = self
            .domains
            .iter()
            .filter(|&(&id, _)| job.group.is_none_or(|g| ctl.plan.groups[id] == g))
            .filter_map(|(&id, d)| d.next().map(|at| Reverse((at, id))))
            .collect();
        while let Some(Reverse((at, id))) = ready.pop() {
            if u128::from(at) >= job.end {
                result.next = Some(at);
                break;
            }
            let d = self.domains.get_mut(&id).unwrap();
            let mut exec = Execution {
                ctl,
                stats: &mut self.stats,
                trace: &mut self.trace,
                outgoing: &mut result.outgoing,
                domain: id,
                end: job.end,
            };
            d.advance(at, &mut exec)?;
            if let Some(t) = d.next() {
                ready.push(Reverse((t, id)))
            }
        }
        self.stats.active += started.elapsed();
        Ok(result)
    }
    fn checked_step(&mut self, ctl: &Control<'_>, job: Job<M>) -> Result<Step<M>, Error> {
        catch_unwind(AssertUnwindSafe(|| self.step(ctl, job)))
            .map_err(|_| Error::Worker("model or scheduler panicked".into()))?
    }
}

// Each successfully scheduled message or local timer consumes exactly one
// source sequence number. Include external injections separately. This check
// also runs without tracing and adds no synchronization in the event loop.
fn verify_drain<M>(workers: &[Worker<M>], injected: u64) -> Result<u64, Error> {
    let mut issued = injected;
    let mut delivered = 0u64;
    for worker in workers {
        delivered = delivered
            .checked_add(worker.stats.events)
            .ok_or(Error::Overflow)?;
        for (&id, domain) in &worker.domains {
            if let Some(at) = domain.next() {
                return Err(Error::Worker(format!(
                    "premature stop: domain {id} has work at tick {at}"
                )));
            }
            for node in domain.nodes.values() {
                issued = issued.checked_add(node.seq).ok_or(Error::Overflow)?;
            }
        }
    }
    if issued != delivered {
        return Err(Error::Worker(format!(
            "event count mismatch: {issued} issued, {delivered} delivered"
        )));
    }
    Ok(delivered)
}

pub(super) fn run<M: Send>(
    sim: Simulation<M>,
    plan: Plan,
    opts: Options,
    gates: Vec<crate::clock::Gate>,
) -> Result<Report<M>, Error> {
    let mut workers: Vec<_> = (0..plan.workers).map(|_| Worker::new()).collect();
    let mut bootstrap = BTreeSet::new();
    for (id, node) in sim.nodes.into_iter().enumerate() {
        let d = plan.domains[id];
        let domain = workers[plan.assignment[d]]
            .domains
            .entry(d)
            .or_insert_with(Domain::new);
        if node.setup.start || !node.setup.outputs.is_empty() {
            bootstrap.insert(d);
            let edge = domain.active.entry(0).or_default();
            if node.setup.start {
                edge.ticks.push(id);
            }
            if !node.setup.outputs.is_empty() {
                edge.refresh.push(id);
            }
        }
        domain.nodes.insert(id, node);
    }
    for gate in gates {
        let d = plan.domains[gate.source.0];
        workers[plan.assignment[d]]
            .domains
            .get_mut(&d)
            .unwrap()
            .gates
            .push(gate);
    }
    let ctl = Control {
        plan: &plan,
        opts: &opts,
        bootstrap: bootstrap.into_iter().collect(),
        remaining: AtomicU64::new(opts.max_events),
        cancelled: AtomicBool::new(false),
    };
    let injected = sim.initial.len() as u64;
    let (windows, cross_events, outer_windows) =
        exchange::execute(&ctl, &mut workers, sim.initial)?;
    let events = verify_drain(&workers, injected)?;
    let mut trace = Vec::new();
    let mut stats = Vec::new();
    for worker in workers {
        for domain in worker.domains.values() {
            for node in domain.nodes.values() {
                catch_unwind(AssertUnwindSafe(|| node.model.finish()))
                    .map_err(|_| Error::Worker(format!("{} finish panicked", node.name)))?
                    .map_err(|e| Error::Model(format!("{} at finish: {e}", node.name)))?;
            }
        }
        trace.extend(worker.trace);
        stats.push(worker.stats);
    }
    trace.sort_unstable_by_key(Event::key);
    Ok(Report {
        plan,
        trace,
        events,
        last_tick: stats.iter().map(|s| s.last_tick).max().unwrap_or(0),
        windows,
        outer_windows,
        cross_events,
        stats,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn drain_guard_rejects_unaccounted_delivery_and_pending_clock_without_trace() {
        let mut workers = [Worker::<()>::new()];
        assert!(matches!(verify_drain(&workers, 1),
            Err(Error::Worker(s)) if s.contains("1 issued, 0 delivered")));
        workers[0].stats.events = 1;
        assert!(matches!(verify_drain(&workers, 0),
            Err(Error::Worker(s)) if s.contains("0 issued, 1 delivered")));
        assert_eq!(verify_drain(&workers, 1), Ok(1));
        let mut domain = Domain::new();
        domain.active.entry(99).or_default().ticks.push(0);
        workers[0].domains.insert(7, domain);
        assert!(matches!(verify_drain(&workers, 1),
            Err(Error::Worker(s)) if s.contains("domain 7 has work at tick 99")));
    }
}
