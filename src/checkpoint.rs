//! Snapshot retention is independent of the backend. Linux fork is opt-in,
//! requires an isolated runner, and never executes inside a GemN worker.

use crate::{Error, Tick};
use std::collections::BTreeMap;

#[cfg(all(unix, feature = "fork"))]
pub use gemn_fork::{Capture, Snapshot, fork};

/// Test availability before releasing resources. The fork backend checks again.
pub fn check_process() -> std::io::Result<()> {
    #[cfg(all(unix, feature = "fork"))]
    return gemn_fork::check_process();
    #[cfg(not(all(unix, feature = "fork")))]
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "enable the fork feature in a dedicated Linux executable",
    ))
}

/// Reservation supplied by the runner. COW page sharing changes over time;
/// this is an admission budget, not a measurement or a physical memory cap.
#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reservation {
    pub pinned: bool,
    pub bytes: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Info {
    pub id: u64,
    pub tick: Tick,
    pub reservation: Reservation,
}

/// Dropping an evicted object releases its resources, including parked children.
pub struct Catalog<T> {
    entries: BTreeMap<u64, (Info, T)>,
    capacity: usize,
    budget: Option<u64>,
    last: u64,
}

impl<T> Catalog<T> {
    pub fn new(capacity: usize, budget: Option<u64>) -> Result<Self, Error> {
        if capacity == 0 || budget == Some(0) {
            return Err(Error::Invalid("zero checkpoint capacity or budget".into()));
        }
        Ok(Self {
            entries: BTreeMap::new(),
            capacity,
            budget,
            last: 0,
        })
    }

    pub fn list(&self) -> impl Iterator<Item = Info> + '_ {
        self.entries.values().map(|(info, _)| *info)
    }

    pub fn pin(&mut self, id: u64, pinned: bool) -> Result<(), Error> {
        let (info, _) = self.entry(id)?;
        info.reservation.pinned = pinned;
        Ok(())
    }

    fn entry(&mut self, id: u64) -> Result<&mut (Info, T), Error> {
        self.entries
            .get_mut(&id)
            .ok_or_else(|| Error::Invalid(format!("unknown checkpoint {id}")))
    }

    /// Explicit deletion is allowed even for a pinned snapshot.
    pub fn remove(&mut self, id: u64) -> Result<(), Error> {
        self.entry(id)?;
        self.entries.remove(&id);
        Ok(())
    }

    // Keep multiple recent samples and progressively coarser history.
    // Prefer dropping the oldest unpinned member of an overpopulated age
    // bucket, falling back to the oldest eligible snapshot by creation ID.
    fn victims(&self, now: Tick, reservation: Reservation) -> Result<Vec<u64>, Error> {
        if self.budget.is_some() && reservation.bytes == 0 {
            return Err(Error::Invalid("checkpoint needs a byte reservation".into()));
        }
        self.last.checked_add(1).ok_or(Error::Overflow)?;
        let mut slots: Vec<Info> = self.list().collect();
        let mut bytes = u128::from(reservation.bytes)
            + slots
                .iter()
                .map(|s| u128::from(s.reservation.bytes))
                .sum::<u128>();
        let mut evict = Vec::new();
        while slots.len() >= self.capacity || self.budget.is_some_and(|max| bytes > u128::from(max))
        {
            let bucket = |s: &Info| now.saturating_sub(s.tick).leading_zeros();
            let mut populations = [0usize; 65];
            // The pending image occupies the age-zero bucket if the save
            // commits, but only existing, unpinned images can be evicted.
            populations[Tick::BITS as usize] = 1;
            for s in &slots {
                populations[bucket(s) as usize] += 1;
            }
            let index = slots
                .iter()
                .position(|s| !s.reservation.pinned && populations[bucket(s) as usize] > 1)
                .or_else(|| slots.iter().position(|s| !s.reservation.pinned))
                .ok_or_else(|| {
                    Error::Limit("checkpoint budget exhausted or all slots pinned".into())
                })?;
            let old = slots.remove(index);
            bytes -= u128::from(old.reservation.bytes);
            evict.push(old.id);
        }
        Ok(evict)
    }

    /// A failed creation leaves older snapshots in place.
    pub fn save_with(
        &mut self,
        tick: Tick,
        reservation: Reservation,
        create: impl FnOnce() -> Result<T, Error>,
    ) -> Result<u64, Error> {
        let evict = self.victims(tick, reservation)?;
        let image = create()?;
        for id in evict {
            self.entries.remove(&id);
        }
        self.last += 1;
        let id = self.last;
        self.entries.insert(
            id,
            (
                Info {
                    id,
                    tick,
                    reservation,
                },
                image,
            ),
        );
        Ok(id)
    }

    /// Find the closest checkpoint at or before a requested replay boundary.
    pub fn before_or_at(&self, tick: Tick) -> Option<(Info, &T)> {
        self.entries
            .values()
            .filter(|(info, _)| info.tick <= tick)
            .max_by_key(|(info, _)| (info.tick, info.id))
            .map(|(info, image)| (*info, image))
    }
}

#[cfg(all(unix, feature = "fork"))]
pub type Checkpoints = Catalog<Snapshot>;

#[cfg(all(unix, feature = "fork"))]
impl Catalog<Snapshot> {
    /// Capture a paused session. Only the primary process returns from save.
    /// The replay closure runs privately on each new branch, never the primary.
    pub fn save<M: Send>(
        &mut self,
        session: &mut crate::Session<M>,
        reservation: Reservation,
        capture: impl FnOnce() -> std::io::Result<Capture>,
        replay: impl FnOnce(&mut crate::Session<M>, u64) -> Result<(), Error>,
    ) -> Result<u64, Error> {
        session.check_ready()?;
        self.save_with(session.now(), reservation, || {
            if !cfg!(target_os = "linux") {
                return Err(worker_error(std::io::ErrorKind::Unsupported.into()));
            }
            // Async recorders and user hooks may own the last auxiliary threads.
            // Check the actual process *after* shutting those resources down.
            session.close_trace()?;
            session.poisoned = true;
            let n = session.plan().domains.len();
            for id in 0..n {
                if let Err(err) = hook(|| session.node_mut(id).unwrap().model.prepare_checkpoint())
                {
                    // The failing hook may have partially released resources.
                    reattach(session, id + 1, false)?;
                    return Err(err);
                }
            }
            // Linux can keep a just-joined kernel task visible in procfs briefly.
            // Never bypass the guard. User threads that stay alive cause failure.
            for _ in 0..10 {
                if check_process().is_ok() {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            let captured = check_process().and_then(|_| capture()).map(|image| {
                image.on_replay(|branch| {
                    let result = reattach(session, n, true).and_then(|_| replay(session, branch));
                    let closed = session.close_trace();
                    result.is_ok() && closed.is_ok()
                })
            });
            reattach(session, n, false)?;
            captured.map_err(worker_error)
        })
    }

    /// A branch that fails or panics does not consume the checkpoint.
    pub fn replay(&mut self, id: u64, branch: u64) -> Result<(), Error> {
        let exit = self.entry(id)?.1.replay(branch).map_err(worker_error)?;
        if exit.success() {
            Ok(())
        } else {
            Err(Error::Worker(format!(
                "checkpoint {id} branch {branch}: {exit}"
            )))
        }
    }
}

#[cfg(all(unix, feature = "fork"))]
fn worker_error(err: std::io::Error) -> Error {
    Error::Worker(format!("checkpoint: {err}"))
}

#[cfg(all(unix, feature = "fork"))]
fn hook(call: impl FnOnce() -> Result<(), Error>) -> Result<(), Error> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(call))
        .map_err(|_| Error::Model("checkpoint hook panicked".into()))?
}

#[cfg(all(unix, feature = "fork"))]
fn reattach<M: Send>(
    session: &mut crate::Session<M>,
    count: usize,
    branch: bool,
) -> Result<(), Error> {
    let mut result = Ok(());
    for id in (0..count).rev() {
        let model = &mut session.node_mut(id).unwrap().model;
        let rc = hook(|| {
            if branch {
                model.after_restore()
            } else {
                model.after_checkpoint()
            }
        });
        result = result.and(rc);
    }
    session.poisoned = result.is_err();
    result
}
