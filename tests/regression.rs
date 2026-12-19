//! Extra boundary checks and seeded differential regression.
use gemn::{Context, Error, Event, Link, Model, Options, Partition, Placement, Simulation};
use std::thread;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Token {
    id: u32,
    hops: u8,
}

#[derive(Default)]
struct Hop {
    blocked: std::collections::VecDeque<Token>,
}

impl Model<Token> for Hop {
    fn on_event(&mut self, ctx: &mut Context<Token>, batch: &[Event<Token>]) -> Result<(), Error> {
        let retry_pending = !self.blocked.is_empty();
        for e in batch {
            if e.input == 3 {
                continue;
            } // a local retry, not a hop
            let Token { id, hops } = e.payload;
            if hops == 0 {
                continue;
            }
            let next = Token { id, hops: hops - 1 };
            // The schedule changes, but the choice of link must not.
            if id % 7 == 0 {
                thread::yield_now()
            }
            match (id + hops as u32 + ctx.id() as u32) % 5 {
                0 => ctx.after(0, 2, next)?,
                1 => ctx.after(3, 2, next)?,
                2 => ctx.send(1, next)?,
                _ => self.blocked.push_back(next),
            }
        }
        if let Some(&token) = self.blocked.front()
            && ctx.ready(0)?
        {
            ctx.send_bytes(0, 1 + u64::from(token.id % 11), token)?;
            self.blocked.pop_front();
            if !self.blocked.is_empty() {
                ctx.after(ctx.ready_at(0)? - ctx.now(), 3, Token { id: 0, hops: 0 })?;
            }
        } else if !self.blocked.is_empty() && !retry_pending {
            ctx.after(ctx.ready_at(0)? - ctx.now(), 3, Token { id: 0, hops: 0 })?;
        }
        Ok(())
    }
    fn finish(&self) -> Result<(), Error> {
        assert!(self.blocked.is_empty());
        Ok(())
    }
}

fn burst(seed: u32, partition: Partition, workers: usize) -> Vec<Event<Token>> {
    let mut sim = Simulation::new();
    for i in 0..8 {
        sim.add(
            format!("N{i}"),
            Placement::new(i / 2, i % 2),
            Hop::default(),
        );
    }
    for i in 0..8 {
        sim.connect(i, 0, (i + 1) % 8, 0, Link::limited(1, 4))
            .unwrap();
        sim.connect(i, 1, (i + 3) % 8, 1, Link::new(7)).unwrap();
    }
    let mut state = seed;
    for id in 0..96 {
        state = state.wrapping_mul(1664525).wrapping_add(1013904223);
        // Bursts, output contention and a long idle gap.
        let at = u64::from((state >> 9) % 5) + if id < 80 { 0 } else { 1 << 50 };
        sim.inject((state >> 29) as usize, 0, at, Token { id, hops: 9 })
            .unwrap();
    }
    let report = sim
        .run(Options {
            partition,
            workers,
            trace: true,
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        report.trace.iter().filter(|e| e.input != 3).count(),
        96 * 10
    );
    assert!(report.outer_windows < 200);
    report.trace
}

#[test]
fn p05_seeded_bursts_match_under_repeated_thread_jitter() {
    for seed in [1, 29, 2026] {
        let reference = burst(seed, Partition::Single, 1);
        for mode in [Partition::Chip, Partition::Core] {
            for attempt in 0..20 {
                let workers = [1, 2, 3, 4, 8][attempt % 5];
                let r = burst(seed, mode, workers);
                assert_eq!(reference.len(), r.len());
                for (i, (a, b)) in reference.iter().zip(r.iter()).enumerate() {
                    assert_eq!(
                        a, b,
                        "seed={seed} attempt={attempt} partition={mode:?} event={i}"
                    );
                }
            }
        }
    }
}

#[test]
fn d04_crossing_at_last_representable_tick() {
    struct Relay;
    impl Model<u8> for Relay {
        fn on_event(&mut self, ctx: &mut Context<u8>, batch: &[Event<u8>]) -> Result<(), Error> {
            if batch[0].src.is_none() {
                ctx.send(0, 1)?
            }
            Ok(())
        }
    }
    let mut sim = Simulation::new();
    let a = sim.add("a", Placement::new(0, 0), Relay);
    let b = sim.add("b", Placement::new(1, 0), Relay);
    sim.connect(a, 0, b, 0, Link::new(7)).unwrap();
    sim.inject(a, 0, u64::MAX - 7, 0).unwrap();
    let r = sim
        .run(Options {
            workers: 2,
            ..Default::default()
        })
        .unwrap();
    assert_eq!((r.last_tick, r.windows, r.events), (u64::MAX, 2, 2));
    assert!(r.trace.is_empty());
}

#[test]
fn f02_zero_rate_and_invalid_limits() {
    let mut sim = Simulation::new();
    let a = sim.add("a", Placement::new(0, 0), Hop::default());
    assert!(sim.connect(a, 0, a, 0, Link::limited(0, 0)).is_err());
    assert!(sim.connect(a, 0, a, 0, Link::limited(u64::MAX, 1)).is_err());
    assert!(
        sim.plan(&Options {
            workers: 0,
            ..Default::default()
        })
        .is_err()
    );
    assert!(
        sim.plan(&Options {
            max_rounds: 0,
            ..Default::default()
        })
        .is_err()
    );
}

#[test]
fn p06_callback_panic_cancels_a_self_scheduling_peer() {
    struct Loop;
    impl Model<()> for Loop {
        fn on_event(&mut self, ctx: &mut Context<()>, _: &[Event<()>]) -> Result<(), Error> {
            if ctx.id() == 0 {
                panic!("intentional model panic for cancellation test")
            }
            ctx.after(1, 0, ())
        }
    }
    let mut sim = Simulation::new();
    for i in 0..2 {
        let id = sim.add(format!("p{i}"), Placement::new(i, 0), Loop);
        sim.inject(id, 0, 0, ()).unwrap();
    }
    let result = sim.run(Options {
        workers: 2,
        max_events: 1_000_000,
        ..Default::default()
    });
    assert!(matches!(result, Err(Error::Worker(_))));
}

#[test]
fn p07_budget_limits_combined_worker_batches() {
    let mut sim = Simulation::new();
    for i in 0..2 {
        let id = sim.add(format!("p{i}"), Placement::new(i, 0), Hop::default());
        sim.inject(id, 0, 0, Token { id: i, hops: 0 }).unwrap();
    }
    assert!(matches!(
        sim.run(Options {
            workers: 2,
            max_events: 1,
            ..Default::default()
        }),
        Err(Error::Limit(_))
    ));
}

#[test]
fn p08_independent_domain_cannot_starve_its_neighbor_on_one_worker() {
    struct Busy;
    impl Model<()> for Busy {
        fn on_event(&mut self, ctx: &mut Context<()>, _: &[Event<()>]) -> Result<(), Error> {
            if ctx.id() == 0 {
                return ctx.after(1, 0, ());
            }
            Err(Error::Model("second domain ran".into()))
        }
    }
    let mut sim = Simulation::new();
    for i in 0..2 {
        let id = sim.add(format!("d{i}"), Placement::new(i, 0), Busy);
        sim.inject(id, 0, 0, ()).unwrap();
    }
    let err = sim
        .run(Options {
            workers: 1,
            max_events: 1024,
            ..Default::default()
        })
        .unwrap_err();
    assert!(err.to_string().contains("second domain ran"), "{err}");
}
