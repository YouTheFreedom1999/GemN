//! Correctness workload, not a processor performance model.
//! 48 chips, each with 10 (core, router) pairs on a unidirectional ring.
//! Every core originates two packets, which traverse 12 and 17 hops.
use gemn::{Context, Error, Event, Link, Model, Options, Partition, Placement, Report, Simulation};
use gemn::{Setup, components::Fifo};
use std::time::Instant;

const PER_CHIP: usize = 10;
const N: usize = 48 * PER_CHIP;
const HOPS: [usize; 2] = [12, 17];

#[derive(Debug, PartialEq, Eq)]
struct Packet {
    origin: usize,
    stream: usize,
    left: usize,
}

struct Core {
    index: usize,
    received: [bool; 2],
}
impl Model<Packet> for Core {
    fn on_event(
        &mut self,
        ctx: &mut Context<Packet>,
        batch: &[Event<Packet>],
    ) -> Result<(), Error> {
        for e in batch {
            let Packet {
                origin,
                stream,
                left,
            } = e.payload;
            if e.src.is_none() {
                ctx.send(
                    0,
                    Packet {
                        origin,
                        stream,
                        left,
                    },
                )?;
            } else {
                let expected = (origin + HOPS[stream]) % N;
                if expected != self.index || left != 0 || self.received[stream] {
                    return Err(Error::Model("wrong destination or duplicate".into()));
                }
                self.received[stream] = true;
            }
        }
        Ok(())
    }
    fn finish(&self) -> Result<(), Error> {
        if self.received != [true, true] {
            return Err(Error::Model("missing packet".into()));
        }
        Ok(())
    }
}

struct Router {
    waiting: Fifo<Packet>,
}
impl Model<Packet> for Router {
    fn setup(&self, s: &mut Setup) {
        s.clock(1);
        s.watch_link(1);
    }
    fn tick(&mut self, ctx: &mut Context<Packet>, batch: &[Event<Packet>]) -> Result<(), Error> {
        for e in batch {
            let Packet {
                origin,
                stream,
                left,
            } = e.payload;
            if left == 0 {
                ctx.send_bytes(
                    0,
                    8,
                    Packet {
                        origin,
                        stream,
                        left,
                    },
                )?;
            } else {
                self.waiting.push(Packet {
                    origin,
                    stream,
                    left: left - 1,
                })?;
            }
        }
        if ctx.ready(1)?
            && let Some(packet) = self.waiting.pop()
        {
            ctx.send_bytes(1, 8, packet)?;
        }
        Ok(())
    }
    fn finish(&self) -> Result<(), Error> {
        if !self.waiting.is_empty() {
            return Err(Error::Model("undelivered queue".into()));
        }
        Ok(())
    }
}

fn network() -> Result<Simulation<Packet>, Error> {
    let mut sim = Simulation::new();
    let mut pairs = Vec::new();
    for i in 0..N {
        let place = Placement::new((i / PER_CHIP) as u32, (i % PER_CHIP) as u32);
        let core = sim.add(
            format!("C{i}"),
            place,
            Core {
                index: i,
                received: [false; 2],
            },
        );
        let router = sim.add(
            format!("R{i}"),
            place,
            Router {
                waiting: Fifo::new(32)?,
            },
        );
        pairs.push((core, router));
    }
    for (i, &(core, router)) in pairs.iter().enumerate() {
        sim.connect(core, 0, router, 0, Link::new(0))?;
        sim.connect(router, 0, core, 0, Link::new(1))?;
        let next = (i + 1) % N;
        let latency = if i / PER_CHIP == next / PER_CHIP {
            1
        } else {
            6
        };
        sim.connect(router, 1, pairs[next].1, 1, Link::limited(latency, 8))?;
        for (stream, left) in HOPS.into_iter().enumerate() {
            sim.inject(
                core,
                0,
                ((i * 13 + stream * 7) % 11) as u64,
                Packet {
                    origin: i,
                    stream,
                    left,
                },
            )?;
        }
    }
    Ok(sim)
}

fn run(partition: Partition, workers: usize) -> Result<Report<Packet>, Error> {
    let sim = network()?;
    let start = Instant::now();
    let r = sim.run(Options {
        partition,
        workers,
        trace: true,
        ..Default::default()
    })?;
    let elapsed = start.elapsed();
    let busy = r.stats.iter().filter(|s| s.events > 0).count();
    let max_wait = r.stats.iter().map(|s| s.waiting).max().unwrap();
    println!(
        "{partition:6?} workers={workers:2} active={busy:2} domains={:3} events={} cross={:5} windows={:2} outer={:2} end={} time={elapsed:.2?} max_wait={max_wait:.2?}",
        r.plan.assignment.len(),
        r.events,
        r.cross_events,
        r.windows,
        r.outer_windows,
        r.last_tick
    );
    Ok(r)
}
fn compare(counts: &[usize]) -> Result<(), Error> {
    let base = run(Partition::Single, 1)?;
    assert_eq!(base.events, (N * (HOPS.iter().sum::<usize>() + 6)) as u64);
    for mode in [Partition::Chip, Partition::Core] {
        for &n in counts {
            let r = run(mode, n)?;
            assert_eq!(r.plan.workers, n);
            assert_eq!(
                r.plan.assignment.len(),
                if mode == Partition::Chip { 48 } else { 480 }
            );
            assert!(r.cross_events > 0);
            assert!(r.stats.iter().all(|s| s.events > 0));
            assert_eq!(r.last_tick, base.last_tick);
            assert_eq!(
                r.stats.iter().map(|w| w.ticks).sum::<u64>(),
                base.stats.iter().map(|w| w.ticks).sum::<u64>()
            );
            assert_eq!(r.trace.len(), base.trace.len());
            for (i, (a, b)) in base.trace.iter().zip(&r.trace).enumerate() {
                assert_eq!(a, b, "{mode:?} workers={n} event {i}");
            }
        }
    }
    Ok(())
}
fn main() -> Result<(), Error> {
    compare(&[1, 4, 8, 16, 32])?;
    println!("All 10 traces match the single-domain run.");
    Ok(())
}
#[test]
fn all_cores_send_and_receive() {
    compare(&[1, 4]).unwrap()
}
