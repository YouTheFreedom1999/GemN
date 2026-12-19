//! Conservative scheduling. During execution Direct sends never need a
//! coordinator copy. At a pause all traffic is folded back into owned domains.
use super::{Control, Error, Event, Job, Plan, Tick, Worker, earlier};
use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet, VecDeque},
    panic::{AssertUnwindSafe, catch_unwind},
    sync::{Arc, Mutex, atomic::Ordering::Relaxed, mpsc},
    thread,
    time::Instant,
};

/// Delivery path, independent of how often workers synchronize.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    /// Reference path. The coordinator redistributes the payloads.
    Central,
    /// One double-buffered batch channel per communicating worker direction.
    Direct,
}

/// Upper bounds on independent progress, derived from all directed edges.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Synchronizer {
    /// One global minimum-delay window.
    Global,
    /// Advance chip groups independently inside a common inter-group window.
    Hierarchical,
}

// The end of the producing window is a *release* bound. The timestamp in
// each message is its *delivery* time, which can be much later.
struct Batch<M> {
    group: usize,
    release: u128,
    messages: Vec<Event<M>>,
}

// Each read buffer belongs exclusively to one consumer. Only the two endpoints
// of this edge see the write buffer. The lock covers a batch hand-off or a
// swap, never routing, sorting, or processing an individual event.
type Buffer<M> = Arc<Mutex<Vec<Batch<M>>>>;
struct Receiver<M> {
    write: Buffer<M>,
    read: Vec<Batch<M>>,
}

// One worker may advance several groups. A packet can physically be here
// before its source group finishes. Keep it private until the correct barrier.
type Pending<M> = BTreeMap<(usize, u128), Vec<Event<M>>>;

fn import<M>(pending: &mut Pending<M>, job: &mut Job<M>) {
    let g = job.group.unwrap_or(0);
    while let Some((&key, _)) = pending.range((g, 0)..(g, job.end)).next() {
        job.incoming.append(&mut pending.remove(&key).unwrap());
    }
}

struct Endpoint<M> {
    tx: BTreeMap<usize, Buffer<M>>,
    rx: Vec<Receiver<M>>,
    pending: Pending<M>,
}
impl<M> Endpoint<M> {
    fn network(plan: &Plan, mode: Transport) -> Vec<Self> {
        let mut endpoints: Vec<_> = (0..plan.workers)
            .map(|_| Self {
                tx: BTreeMap::new(),
                rx: Vec::new(),
                pending: BTreeMap::new(),
            })
            .collect();
        if mode == Transport::Direct {
            for &(src, dst, _) in &plan.edges {
                let from = plan.assignment[src];
                let to = plan.assignment[dst];
                if from == to || endpoints[from].tx.contains_key(&to) {
                    continue;
                }
                let write = Arc::new(Mutex::new(Vec::new()));
                endpoints[from].tx.insert(to, write.clone());
                endpoints[to].rx.push(Receiver {
                    write,
                    read: Vec::new(),
                });
            }
        }
        endpoints
    }
    fn collect(&mut self) {
        for receiver in &mut self.rx {
            std::mem::swap(&mut *receiver.write.lock().unwrap(), &mut receiver.read);
            for mut batch in receiver.read.drain(..) {
                self.pending
                    .entry((batch.group, batch.release))
                    .or_default()
                    .append(&mut batch.messages);
            }
        }
    }

    fn run(
        &mut self,
        worker_id: usize,
        worker: &mut Worker<M>,
        ctl: &Control<'_>,
        mut task: Task<M>,
    ) -> Result<Reply<M>, Error> {
        let group = task.job.group;
        let mut reply = Reply {
            group,
            end: task.job.end,
            outer: task.outer,
            local: None,
            count: 0,
            extra_windows: 0,
            notifications: BTreeMap::new(),
            outbox: Vec::new(),
        };
        self.collect();
        import(&mut self.pending, &mut task.job);
        loop {
            let step = worker.checked_step(ctl, task.job)?;
            reply.local = step.next;
            reply.count += step.outgoing.len() as u64;
            reply.outbox = step.outgoing;
            if ctl.opts.transport == Transport::Central {
                break;
            }
            reply.distribute(ctl.plan, |to, mut batch| {
                if to == worker_id {
                    self.pending
                        .entry((batch.group, batch.release))
                        .or_default()
                        .append(&mut batch.messages);
                } else {
                    self.tx[&to].lock().unwrap().push(batch);
                }
            })?;
            // A group entirely on this worker can close its own inner barrier.
            // Other groups cannot send anything due before the outer barrier.
            // Bound the burst so another group sharing this worker gets a turn.
            let (Some(width), Some(index)) = (task.local_width, group) else {
                break;
            };
            const MAX_WINDOWS_PER_TASK: u64 = 8;
            if reply.extra_windows + 1 >= MAX_WINDOWS_PER_TASK {
                break;
            }
            if let Some(t) = reply.notifications.remove(&index) {
                earlier(&mut reply.local, t);
            }
            let Some(next) = reply.local.filter(|&t| u128::from(t) < task.outer) else {
                break;
            };
            reply.end = limit(next, Some(width)).min(task.outer);
            reply.extra_windows += 1;
            task.job = Job {
                group,
                end: reply.end,
                incoming: Vec::new(),
            };
            import(&mut self.pending, &mut task.job);
        }
        Ok(reply)
    }
}

struct Task<M> {
    job: Job<M>,
    local_width: Option<Tick>,
    outer: u128,
}
struct Reply<M> {
    group: Option<usize>,
    end: u128,
    outer: u128,
    local: Option<Tick>,
    count: u64,
    extra_windows: u64,
    notifications: BTreeMap<usize, Tick>,
    outbox: Vec<Event<M>>,
}
impl<M> Reply<M> {
    fn distribute(
        &mut self,
        plan: &Plan,
        mut publish: impl FnMut(usize, Batch<M>),
    ) -> Result<(), Error> {
        let mut batches: BTreeMap<(usize, usize), Batch<M>> = BTreeMap::new();
        for e in std::mem::take(&mut self.outbox) {
            let d = plan.domains[e.dst];
            let to = plan.assignment[d];
            let group = self.group.map_or(0, |_| plan.groups[d]);
            let release = if group == self.group.unwrap_or(0) {
                self.end
            } else {
                self.outer
            };
            if u128::from(e.at) < release {
                return Err(Error::Invalid(format!(
                    "message to {} at tick {} precedes synchronization boundary {release}",
                    e.dst, e.at
                )));
            }
            self.notifications
                .entry(group)
                .and_modify(|t| *t = (*t).min(e.at))
                .or_insert(e.at);
            batches
                .entry((to, group))
                .or_insert_with(|| Batch {
                    group,
                    release,
                    messages: Vec::new(),
                })
                .messages
                .push(e);
        }
        for ((to, _), batch) in batches {
            publish(to, batch)
        }
        Ok(())
    }
}

#[derive(Default)]
struct Group {
    members: BTreeSet<usize>,
    width: Option<Tick>,
    next: Option<Tick>,
    // Batches from another group cannot be imported until the outer barrier.
    // A nearer local wakeup must not consume their notification.
    deferred: Option<Tick>,
    waiting: usize,
}
fn limit(at: Tick, width: Option<Tick>) -> u128 {
    match width {
        Some(w) => u128::from(at - at % w) + u128::from(w),
        None => u128::from(Tick::MAX) + 1,
    }
}

struct Schedule {
    nested: bool,
    groups: Vec<Group>,
    outer_width: Option<Tick>,
}

impl Schedule {
    fn new(ctl: &Control<'_>) -> Self {
        let plan = ctl.plan;
        // A single chip, or one indivisible domain per chip, needs one level.
        let n = plan.groups.iter().max().map_or(0, |n| n + 1);
        let nested = ctl.opts.synchronizer == Synchronizer::Hierarchical
            && n > 1
            && plan
                .edges
                .iter()
                .any(|&(a, b, _)| plan.groups[a] == plan.groups[b]);
        let mut groups: Vec<_> = (0..if nested { n } else { 1 })
            .map(|_| Group::default())
            .collect();
        for (domain, &worker) in plan.assignment.iter().enumerate() {
            groups[if nested { plan.groups[domain] } else { 0 }]
                .members
                .insert(worker);
        }
        let mut outer_width = None;
        if nested {
            for &(a, b, delay) in &plan.edges {
                let g = plan.groups[a];
                if g == plan.groups[b] {
                    earlier(&mut groups[g].width, delay)
                } else {
                    earlier(&mut outer_width, delay)
                }
            }
            // Disconnected groups have no finite outer barrier. Give isolated
            // groups sharing a worker a one-tick quantum so an endless clock
            // cannot monopolize the worker. Empty ticks are still skipped.
            if outer_width.is_none() {
                let mut users = vec![0; plan.workers];
                for &id in groups.iter().flat_map(|group| &group.members) {
                    users[id] += 1;
                }
                for group in &mut groups {
                    if group.width.is_none() && group.members.iter().any(|&id| users[id] > 1) {
                        group.width = Some(1);
                    }
                }
            }
        } else {
            outer_width = plan.window;
        }
        for &(domain, due) in &ctl.bootstrap {
            let group = if nested { plan.groups[domain] } else { 0 };
            earlier(&mut groups[group].next, due);
        }
        Self {
            nested,
            groups,
            outer_width,
        }
    }
}

// Commands are issued concurrently for all ready groups. A reply closes only
// its own group's inner barrier. An outer barrier requires *all* groups to be
// quiescent up to the same exclusive deadline, including any in-flight sends.
fn drive<M>(
    ctl: &Control<'_>,
    pending: &mut [Pending<M>],
    mut submit: impl FnMut(usize, Task<M>) -> Result<(), Error>,
    mut receive: impl FnMut() -> Result<Reply<M>, Error>,
) -> Result<(u64, u64, u64), Error> {
    let plan = ctl.plan;
    let Schedule {
        nested,
        mut groups,
        outer_width,
    } = Schedule::new(ctl);
    let (mut windows, mut crossed, mut outer_windows) = (0, 0, 0);
    while let Some(at) = groups.iter().filter_map(|g| g.next).min() {
        if u128::from(at) >= ctl.end {
            break;
        }
        // Truncate both levels, even when the natural horizon is unbounded.
        let outer = limit(at, outer_width).min(ctl.end);
        outer_windows += 1;
        let mut dispatch: VecDeque<_> = (0..groups.len()).collect();
        let mut busy = 0;
        loop {
            while let Some(index) = dispatch.pop_front() {
                let group = &mut groups[index];
                let Some(start) = group.next.filter(|&t| u128::from(t) < outer) else {
                    continue;
                };
                group.next = None;
                let end = limit(start, group.width).min(outer);
                group.waiting = group.members.len();
                busy += group.waiting;
                windows += 1;
                for &worker in &group.members {
                    let mut job = Job {
                        end,
                        group: nested.then_some(index),
                        incoming: Vec::new(),
                    };
                    import(&mut pending[worker], &mut job);
                    let local_width = if nested && group.waiting == 1 && outer_width.is_some() {
                        group.width
                    } else {
                        None
                    };
                    submit(
                        worker,
                        Task {
                            job,
                            outer,
                            local_width,
                        },
                    )?;
                }
            }
            if busy == 0 {
                break;
            }
            let mut reply = receive()?;
            busy -= 1;
            crossed += reply.count;
            windows += reply.extra_windows;
            let index = reply.group.unwrap_or(0);
            if ctl.opts.transport == Transport::Central {
                reply.distribute(plan, |to, mut batch| {
                    pending[to]
                        .entry((batch.group, batch.release))
                        .or_default()
                        .append(&mut batch.messages);
                })?;
            }
            for (target, t) in reply.notifications {
                if target == index {
                    earlier(&mut groups[target].next, t);
                } else {
                    earlier(&mut groups[target].deferred, t);
                }
            }
            let group = &mut groups[index];
            if let Some(t) = reply.local {
                earlier(&mut group.next, t)
            }
            group.waiting -= 1;
            if group.waiting == 0 {
                dispatch.push_back(index)
            }
        }
        // All producers have published. The next job for each group may
        // now import every batch released at this outer boundary.
        for group in &mut groups {
            if let Some(t) = group.deferred.take() {
                earlier(&mut group.next, t);
            }
        }
    }
    Ok((windows, crossed, outer_windows))
}

pub(super) fn execute<M: Send>(
    ctl: &Control<'_>,
    workers: &mut [Worker<M>],
) -> Result<(u64, u64, u64), Error> {
    let mut pending: Vec<Pending<M>> = (0..workers.len()).map(|_| BTreeMap::new()).collect();
    let mut endpoints = Endpoint::network(ctl.plan, ctl.opts.transport);
    let counts = if workers.len() == 1 {
        let replies = RefCell::new(VecDeque::new());
        drive(
            ctl,
            &mut pending,
            |_, task| {
                let reply = endpoints[0].run(0, &mut workers[0], ctl, task)?;
                replies.borrow_mut().push_back(reply);
                Ok(())
            },
            || Ok(replies.borrow_mut().pop_front().unwrap()),
        )?
    } else {
        thread::scope(|scope| {
            let (reply, results) = mpsc::channel();
            let mut commands = Vec::new();
            for (id, (worker, peer)) in workers.iter_mut().zip(endpoints.iter_mut()).enumerate() {
                let (send, recv) = mpsc::channel();
                commands.push(send);
                let reply = reply.clone();
                thread::Builder::new()
                    .name(format!("gemn-{id}"))
                    .spawn_scoped(scope, move || {
                        loop {
                            let wait = Instant::now();
                            let Ok(task) = recv.recv() else { break };
                            worker.stats.waiting += wait.elapsed();
                            let result =
                                catch_unwind(AssertUnwindSafe(|| peer.run(id, worker, ctl, task)))
                                    .unwrap_or_else(|_| {
                                        Err(Error::Worker(format!("exchange worker {id} panicked")))
                                    });
                            let stop = result.is_err();
                            if reply.send(result).is_err() {
                                break;
                            }
                            if stop {
                                // Keep the channel open until the coordinator has
                                // read the original error. Otherwise a concurrent
                                // submit for another group can obscure the cause.
                                while recv.recv().is_ok() {}
                                break;
                            }
                        }
                    })
                    .map_err(|err| Error::Worker(err.to_string()))?;
            }
            drop(reply);
            let result = drive(
                ctl,
                &mut pending,
                |id, task| {
                    commands[id]
                        .send(task)
                        .map_err(|_| Error::Worker(format!("worker {id} stopped")))
                },
                || {
                    results
                        .recv()
                        .map_err(|_| Error::Worker("missing worker reply".into()))?
                },
            );
            if result.is_err() {
                ctl.cancelled.store(true, Relaxed);
            }
            drop(commands);
            result
        })?
    };
    // All producers have returned and their scoped threads have exited.
    // An idle target may still own a batch in a receiver, its local pending
    // map, or Central's pending map. Every release boundary is <= ctl.end.
    // Requeueing each message once makes the next run independent of worker IDs.
    if ctl.end <= u128::from(Tick::MAX) {
        for ((worker, mut endpoint), central) in workers.iter_mut().zip(endpoints).zip(pending) {
            endpoint.collect();
            for ((_, release), messages) in endpoint.pending.into_iter().chain(central) {
                debug_assert!(release <= ctl.end);
                for event in messages {
                    let id = ctl.plan.domains[event.dst];
                    worker.domains.get_mut(&id).unwrap().enqueue(event)?;
                }
            }
        }
    }
    Ok(counts)
}
