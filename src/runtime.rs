use crate::{Context, Error, Event, Node, NodeId, Options, Plan, Simulation, Tick};
use std::{
    cmp::{Ordering, Reverse},
    collections::{BTreeMap, BinaryHeap},
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
        mpsc,
    },
    thread,
    time::{Duration, Instant},
};

#[derive(Debug, Default)]
pub struct WorkerStats {
    pub events: u64,
    pub batches: u64,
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
    pub cross_events: u64,
    pub stats: Vec<WorkerStats>,
}

// Only the immutable event header determines order. No Ord bound on payloads.
struct Queued<M>(Event<M>);
impl<M> PartialEq for Queued<M> {
    fn eq(&self, other: &Self) -> bool {
        self.0.key() == other.0.key()
    }
}
impl<M> Eq for Queued<M> {}
impl<M> Ord for Queued<M> {
    fn cmp(&self, other: &Self) -> Ordering {
        other.0.key().cmp(&self.0.key())
    }
}
impl<M> PartialOrd for Queued<M> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

struct Domain<M> {
    nodes: BTreeMap<NodeId, Node<M>>,
    queue: BinaryHeap<Queued<M>>,
}
struct Worker<M> {
    domains: BTreeMap<usize, Domain<M>>,
    stats: WorkerStats,
    trace: Vec<Event<M>>,
}

struct Control<'a> {
    opts: &'a Options,
    plan: &'a Plan,
    remaining: AtomicU64,
    cancelled: AtomicBool,
}

// u128 permits the exclusive upper bound u64::MAX + 1, without a sentinel tick.
struct Job<M> {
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
                .queue
                .push(Queued(e));
        }
        let mut batch = Vec::new();
        let mut pending = Vec::new();
        // Other domains cannot enter this worker's queues until the barrier.
        // Pick the earliest local domain, yielding when its next tick exceeds
        // a peer's. This also handles disjoint domains with no finite window:
        // a self-scheduling clock must not starve a neighbor on the same worker.
        let mut ready: BinaryHeap<_> = self
            .domains
            .iter()
            .filter_map(|(&id, d)| d.queue.peek().map(|e| Reverse((e.0.at, id))))
            .collect();
        while let Some(Reverse((_, domain))) = ready.pop() {
            let Domain { nodes, queue } = self.domains.get_mut(&domain).unwrap();
            while let Some(Queued(first)) = queue.peek() {
                let (at, round, id) = (first.at, first.round, first.dst);
                if u128::from(at) >= job.end {
                    earlier(&mut result.next, at);
                    break;
                }
                if ready.peek().is_some_and(|Reverse((peer, _))| at > *peer) {
                    ready.push(Reverse((at, domain)));
                    break;
                }
                if ctl.cancelled.load(Relaxed) {
                    return Err(Error::Worker("cancelled".into()));
                }
                let node = nodes.get_mut(&id).unwrap();
                if round >= ctl.opts.max_rounds {
                    return Err(Error::Limit(format!(
                        "zero-delay cycle? {}:{} at tick {at}, round {round}, source {:?}:{}",
                        node.name, first.input, first.src, first.out
                    )));
                }
                // A same-tick callback can only emit into a later round, so
                // this batch cannot grow once all earlier rounds are drained.
                while queue
                    .peek()
                    .is_some_and(|Queued(e)| (e.at, e.round, e.dst) == (at, round, id))
                {
                    batch.push(queue.pop().unwrap().0);
                }
                let n = batch.len() as u64;
                if ctl.opts.max_events != u64::MAX
                    && ctl
                        .remaining
                        .try_update(Relaxed, Relaxed, |r| r.checked_sub(n))
                        .is_err()
                {
                    return Err(Error::Limit(format!(
                        "event budget at {} tick {at}",
                        node.name
                    )));
                }
                self.stats.events += n;
                self.stats.batches += 1;
                self.stats.last_tick = self.stats.last_tick.max(at);
                let mut ctx = Context {
                    now: at,
                    round,
                    id,
                    seq: &mut node.seq,
                    outputs: &mut node.outputs,
                    pending: &mut pending,
                };
                node.model
                    .on_event(&mut ctx, &batch)
                    .map_err(|err| match err {
                        Error::Model(why) => {
                            Error::Model(format!("{} tick {at}, round {round}: {why}", node.name))
                        }
                        e => e,
                    })?;
                if ctl.opts.trace {
                    self.trace.append(&mut batch);
                } else {
                    batch.clear();
                }
                for e in pending.drain(..) {
                    if ctl.plan.domains[e.dst] == domain {
                        queue.push(Queued(e));
                    } else {
                        if u128::from(e.at) < job.end {
                            return Err(Error::Invalid(format!(
                                "late cross-domain event {}:{} -> {}:{} at {}",
                                id, e.out, e.dst, e.input, e.at
                            )));
                        }
                        result.outgoing.push(e);
                    }
                }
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

// Select the next non-empty window from BOTH the pending local events and the
// messages crossing the barrier. No local queue is shared between workers.
fn drive<M>(
    plan: &Plan,
    initial: Vec<Event<M>>,
    mut execute: impl FnMut(Vec<Job<M>>) -> Result<Vec<Step<M>>, Error>,
) -> Result<(u64, u64), Error> {
    let mut next = initial.iter().map(|e| e.at).min();
    let mut incoming: Vec<Vec<_>> = (0..plan.workers).map(|_| Vec::new()).collect();
    let owner = |id: NodeId| plan.assignment[plan.domains[id]];
    for e in initial {
        incoming[owner(e.dst)].push(e)
    }
    let (mut windows, mut crossed) = (0, 0);
    while let Some(start) = next.take() {
        let end = match plan.window {
            Some(w) => u128::from(start - start % w) + u128::from(w),
            None => u128::from(Tick::MAX) + 1,
        };
        let jobs = incoming
            .iter_mut()
            .map(|items| Job {
                end,
                incoming: std::mem::take(items),
            })
            .collect();
        windows += 1;
        for done in execute(jobs)? {
            if let Some(t) = done.next {
                earlier(&mut next, t)
            }
            crossed += done.outgoing.len() as u64;
            for e in done.outgoing {
                earlier(&mut next, e.at);
                incoming[owner(e.dst)].push(e);
            }
        }
    }
    Ok((windows, crossed))
}

fn parallel<M: Send>(
    ctl: &Control<'_>,
    workers: &mut [Worker<M>],
    initial: Vec<Event<M>>,
) -> Result<(u64, u64), Error> {
    thread::scope(|scope| {
        let (reply, results) = mpsc::channel();
        let mut commands = Vec::new();
        for (index, worker) in workers.iter_mut().enumerate() {
            let (send, recv) = mpsc::channel();
            commands.push(send);
            let reply = reply.clone();
            thread::Builder::new()
                .name(format!("gemn-{index}"))
                .spawn_scoped(scope, move || {
                    loop {
                        let wait = Instant::now();
                        let Ok(job) = recv.recv() else { break };
                        worker.stats.waiting += wait.elapsed();
                        let step = worker.checked_step(ctl, job);
                        let stop = step.is_err();
                        if reply.send(step).is_err() || stop {
                            break;
                        }
                    }
                })
                .map_err(|e| Error::Worker(e.to_string()))?;
        }
        drop(reply);
        let result = drive(ctl.plan, initial, |jobs| {
            for (tx, job) in commands.iter().zip(jobs) {
                tx.send(job)
                    .map_err(|_| Error::Worker("worker stopped".into()))?;
            }
            (0..commands.len())
                .map(|_| {
                    results
                        .recv()
                        .map_err(|_| Error::Worker("missing reply".into()))?
                })
                .collect()
        });
        // Close the channels before the scope joins. An error must never strand
        // a peer at a fixed-size barrier, even when another model keeps firing.
        ctl.cancelled.store(true, Relaxed);
        drop(commands);
        result
    })
}

pub(super) fn run<M: Send>(
    sim: Simulation<M>,
    plan: Plan,
    opts: Options,
) -> Result<Report<M>, Error> {
    let ctl = Control {
        plan: &plan,
        opts: &opts,
        remaining: AtomicU64::new(opts.max_events),
        cancelled: AtomicBool::new(false),
    };
    let mut workers: Vec<_> = (0..plan.workers).map(|_| Worker::new()).collect();
    for (id, node) in sim.nodes.into_iter().enumerate() {
        let domain = plan.domains[id];
        let worker = &mut workers[plan.assignment[domain]];
        worker
            .domains
            .entry(domain)
            .or_insert_with(|| Domain {
                nodes: BTreeMap::new(),
                queue: BinaryHeap::new(),
            })
            .nodes
            .insert(id, node);
    }
    let (windows, cross_events) = if plan.workers == 1 {
        drive(&plan, sim.initial, |mut jobs| {
            Ok(vec![workers[0].checked_step(&ctl, jobs.pop().unwrap())?])
        })?
    } else {
        parallel(&ctl, &mut workers, sim.initial)?
    };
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
        events: stats.iter().map(|s| s.events).sum(),
        last_tick: stats.iter().map(|s| s.last_tick).max().unwrap_or(0),
        windows,
        cross_events,
        stats,
    })
}
