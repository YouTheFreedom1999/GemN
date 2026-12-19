//! Black-box tests. Case IDs are listed in doc/VALIDATION.md.
use gemn::*;
use std::{sync::mpsc, thread, time::Duration};

fn options(partition: Partition, workers: usize) -> Options {
    Options {
        partition,
        workers,
        trace: true,
        ..Options::default()
    }
}

fn serial() -> Options {
    options(Partition::Single, 1)
}

// Only for the test harness. Models observe batches through the public API.
fn model(
    f: impl FnMut(&mut Context<u32>, &[Event<u32>]) -> Result<(), Error> + Send,
) -> impl Model<u32> {
    struct Callback<F>(F);
    impl<F> Model<u32> for Callback<F>
    where
        F: FnMut(&mut Context<u32>, &[Event<u32>]) -> Result<(), Error> + Send,
    {
        fn on_event(&mut self, ctx: &mut Context<u32>, batch: &[Event<u32>]) -> Result<(), Error> {
            (self.0)(ctx, batch)
        }
    }
    Callback(f)
}

fn sink() -> impl Model<u32> {
    model(|_, _| Ok(()))
}

#[test]
fn s01_idle_and_sparse_input() {
    let mut idle = Simulation::new();
    idle.add(
        "idle",
        Placement::new(0, 0),
        model(|_, _| panic!("unexpected wakeup")),
    );
    let empty = idle.run(serial()).unwrap();
    assert_eq!(empty.events, 0);
    assert!(empty.trace.is_empty());

    let mut sim = Simulation::new();
    let id = sim.add("timer", Placement::new(0, 0), sink());
    let later = (1_u64 << 48) + 1;
    sim.inject(id, 0, later, 2).unwrap();
    sim.inject(id, 0, 1, 1).unwrap();
    let r = sim.run(serial()).unwrap();
    assert_eq!((r.events, r.last_tick), (2, later));
    assert_eq!(
        r.trace
            .iter()
            .map(|e| (e.at, e.payload))
            .collect::<Vec<_>>(),
        [(1, 1), (later, 2)]
    );
}

#[test]
fn s03_zero_delay_advances_round_then_resets_on_next_tick() {
    let mut sim = Simulation::new();
    let id = sim.add(
        "clock",
        Placement::new(0, 0),
        model(|ctx, batch| {
            assert_eq!(batch.len(), 1);
            assert_eq!((ctx.now(), ctx.round()), (batch[0].at, batch[0].round));
            match batch[0].payload {
                0 => ctx.after(0, 0, 1),
                1 => ctx.after(1, 0, 2),
                _ => Ok(()),
            }
        }),
    );
    sim.inject(id, 0, 4, 0).unwrap();
    let r = sim.run(serial()).unwrap();
    assert_eq!(
        r.trace
            .iter()
            .map(|e| (e.at, e.round, e.payload))
            .collect::<Vec<_>>(),
        [(4, 0, 0), (4, 1, 1), (5, 0, 2)]
    );
}

#[test]
fn s04_zero_delay_cycle_stops_at_round_limit() {
    let mut sim = Simulation::new();
    let id = sim.add(
        "cycle",
        Placement::new(0, 0),
        model(|ctx, _| {
            assert!(ctx.round() <= 4, "round limit ignored");
            ctx.send(0, 0)
        }),
    );
    sim.connect(id, 0, id, 0, Link::new(0)).unwrap();
    sim.inject(id, 0, 0, 0).unwrap();
    assert!(
        sim.run(Options {
            max_rounds: 4,
            ..serial()
        })
        .is_err()
    );
}

#[test]
fn s04_no_clock_wrap_or_over_budget_batch() {
    let mut sim = Simulation::new();
    let id = sim.add(
        "overflow",
        Placement::new(0, 0),
        model(|ctx, _| ctx.after(2, 0, 1)),
    );
    sim.inject(id, 0, u64::MAX - 1, 0).unwrap();
    assert!(sim.run(serial()).is_err());

    let mut sim = Simulation::new();
    let id = sim.add("burst", Placement::new(0, 0), sink());
    for i in 0..2 {
        sim.inject(id, 0, 0, i).unwrap();
    }
    assert!(
        sim.run(Options {
            max_events: 1,
            ..serial()
        })
        .is_err()
    );
}

#[test]
fn s05_link_serialization_and_independent_outputs() {
    let mut sim = Simulation::new();
    let from = sim.add(
        "from",
        Placement::new(0, 0),
        model(|ctx, _| match ctx.now() {
            0 => {
                ctx.send_bytes(0, 5, 1)?;
                assert_eq!(ctx.try_send_bytes(0, 4, 2)?, Err(2));
                assert_eq!(ctx.ready_at(0)?, 2);
                ctx.send(1, 4)?;
                ctx.after(2, 0, 2)
            }
            2 => {
                ctx.send_bytes(0, 4, 2)?;
                assert!(matches!(ctx.send(0, 3), Err(Error::Busy { until: 3, .. })));
                ctx.after(1, 0, 3)
            }
            3 => ctx.send(0, 3),
            9 => ctx.send(0, 5),
            _ => panic!("unexpected retry"),
        }),
    );
    let to = sim.add("to", Placement::new(0, 1), sink());
    for port in 0..2 {
        sim.connect(from, port, to, port, Link::limited(2, 4))
            .unwrap();
    }
    sim.inject(from, 0, 0, 0).unwrap();
    sim.inject(from, 0, 9, 0).unwrap();
    let r = sim.run(serial()).unwrap();
    let received = r
        .trace
        .iter()
        .filter(|e| e.dst == to)
        .map(|e| (e.at, e.input, e.payload))
        .collect::<Vec<_>>();
    assert_eq!(
        received,
        [(3, 1, 4), (4, 0, 1), (5, 0, 2), (6, 0, 3), (12, 0, 5)]
    );
}

#[test]
fn d01_d02_transitive_merge_and_short_feedback() {
    let build = || {
        let mut sim = Simulation::new();
        let [a, b, c, d] = [("a", 0), ("b", 1), ("c", 2), ("d", 3)]
            .map(|(name, chip)| sim.add(name, Placement::new(chip, 0), sink()));
        sim.connect(a, 0, b, 0, Link::new(0)).unwrap();
        sim.connect(c, 0, b, 1, Link::new(0)).unwrap();
        sim.connect(c, 1, d, 0, Link::new(7)).unwrap();
        sim.connect(d, 0, c, 0, Link::new(1)).unwrap();
        sim.inject(a, 0, 0, 0).unwrap();
        sim
    };
    let p = build().run(options(Partition::Chip, 1)).unwrap().plan;
    let d = p.domains;
    assert_eq!(d[0], d[1]);
    assert_eq!(d[1], d[2]);
    assert_ne!(d[2], d[3]);
    assert_eq!(p.window, Some(1));
    assert!(
        build()
            .run(Options {
                strict: true,
                ..options(Partition::Chip, 1)
            })
            .is_err()
    );
}

// The smallest node ID sends from a different chip. An inbox append in
// thread order would put its messages after the local sender's messages.
fn fan_in(opts: Options) -> Report<u32> {
    let mut sim = Simulation::new();
    let mut sources = Vec::new();
    for (name, chip, core) in [("remote", 1, 0), ("neighbor", 0, 1), ("local", 0, 0)] {
        let id = sim.add(
            name,
            Placement::new(chip, core),
            model(|ctx, _| {
                let base = ctx.id() as u32 * 10;
                ctx.send(9, base + 3)?;
                thread::yield_now();
                ctx.send(1, base + 1)?;
                ctx.send(1, base + 2)
            }),
        );
        sources.push(id);
    }
    let receiver = sim.add(
        "receiver",
        Placement::new(0, 0),
        model(|_, batch| {
            // Assert what the model sees, before any final trace sorting.
            assert_eq!(
                batch.iter().map(|e| e.payload).collect::<Vec<_>>(),
                [1, 2, 3, 11, 12, 13, 21, 22, 23]
            );
            Ok(())
        }),
    );
    for src in sources.into_iter().rev() {
        for out in [1, 9] {
            sim.connect(src, out, receiver, 10 * src as u16 + out, Link::new(3))
                .unwrap();
        }
        for t in [0, 2, 3] {
            sim.inject(src, 0, t, 0).unwrap();
        }
    }
    sim.run(opts).unwrap()
}

#[test]
fn s02_same_tick_batch_in_source_port_and_sequence_order() {
    let base = fan_in(serial());
    let deliveries: Vec<_> = base
        .trace
        .iter()
        .filter(|e| e.src.is_some())
        .map(|e| e.at)
        .collect();
    assert_eq!(deliveries, [[3; 9], [5; 9], [6; 9]].concat());
    assert_eq!(base.events, 36);
}

#[test]
fn d03_p01_mixed_local_and_remote_messages_at_window_edges() {
    let base = fan_in(serial());
    for (partition, workers, crossed) in [
        (Partition::Chip, 1, 9),
        (Partition::Chip, 2, 9),
        (Partition::Core, 1, 18),
        (Partition::Core, 2, 18),
        (Partition::Core, 4, 18),
    ] {
        let actual = fan_in(options(partition, workers));
        assert_eq!(actual.plan.window, Some(3));
        assert_eq!(actual.cross_events, crossed);
        assert_eq!(actual.trace, base.trace);
    }
}

#[test]
fn p02_two_workers_overlap_in_one_window() {
    // Tests only. A real model must never communicate outside its links.
    let mut sim = Simulation::new();
    let (a_tx, a_rx) = mpsc::channel();
    let (b_tx, b_rx) = mpsc::channel();
    for (name, chip, tx, rx) in [("a", 0, a_tx, b_rx), ("b", 1, b_tx, a_rx)] {
        let id = sim.add(
            name,
            Placement::new(chip, 0),
            model(move |_, _| {
                tx.send(())
                    .map_err(|_| Error::Model("peer exited".into()))?;
                rx.recv_timeout(Duration::from_secs(5))
                    .map_err(|_| Error::Model("no overlap".into()))
            }),
        );
        sim.inject(id, 0, 0, 0).unwrap();
    }
    let r = sim.run(options(Partition::Chip, 2)).unwrap();
    assert_eq!(r.plan.workers, 2);
    assert_eq!(r.events, 2);
}

#[test]
fn p03_busy_and_idle_domains() {
    let run = |opts| {
        let mut sim = Simulation::new();
        let from = sim.add(
            "busy",
            Placement::new(0, 0),
            model(|ctx, batch| match batch[0].payload {
                0 => ctx.send(0, 42),
                n => ctx.after(1, 0, n - 1),
            }),
        );
        let to = sim.add("late", Placement::new(1, 0), sink());
        sim.add("idle", Placement::new(2, 0), sink());
        sim.connect(from, 0, to, 0, Link::new(2)).unwrap();
        sim.inject(from, 0, 0, 64).unwrap();
        sim.run(opts).unwrap()
    };
    let expected = run(serial());
    assert_eq!((expected.events, expected.last_tick), (66, 66));
    for workers in [1, 2, 3, 5] {
        let actual = run(options(Partition::Chip, workers));
        assert_eq!(actual.cross_events, 1);
        assert_eq!(actual.trace, expected.trace);
    }
}

#[test]
fn p04_worker_failure_does_not_strand_peers() {
    let (tx, rx) = mpsc::channel();
    let handle = thread::spawn(move || {
        let mut sim = Simulation::new();
        let sender = sim.add(
            "bad",
            Placement::new(0, 0),
            model(|_, _| Err(Error::Model("injected failure".into()))),
        );
        let peer = sim.add("waiting", Placement::new(1, 0), sink());
        sim.connect(sender, 0, peer, 0, Link::new(1)).unwrap();
        sim.inject(sender, 0, 0, 0).unwrap();
        sim.inject(peer, 0, 2, 0).unwrap();
        tx.send(sim.run(options(Partition::Chip, 2)).err()).unwrap();
    });
    let error = rx
        .recv_timeout(Duration::from_secs(5))
        .expect("simulation failed to return");
    handle.join().unwrap();
    assert!(error.unwrap().to_string().contains("injected failure"));
}

#[test]
fn f01_unconnected_output_and_unfinished_task_are_errors() {
    let mut sim = Simulation::new();
    let id = sim.add(
        "missing",
        Placement::new(0, 0),
        model(|ctx, _| ctx.send(9, 0)),
    );
    sim.inject(id, 0, 0, 0).unwrap();
    assert!(sim.run(serial()).is_err());

    struct Pending;
    impl Model<u32> for Pending {
        fn on_event(&mut self, _: &mut Context<u32>, _: &[Event<u32>]) -> Result<(), Error> {
            Ok(())
        }

        fn finish(&self) -> Result<(), Error> {
            Err(Error::Model("outstanding transaction".into()))
        }
    }
    let mut sim = Simulation::new();
    let id = sim.add("pending", Placement::new(0, 0), Pending);
    sim.inject(id, 0, 0, 0).unwrap();
    let Err(error) = sim.run(serial()) else {
        panic!("finish must reject unfinished tasks");
    };
    assert!(error.to_string().contains("outstanding transaction"));
}

#[test]
fn f01_invalid_endpoints_and_duplicate_outputs_leave_wiring_intact() {
    let mut sim = Simulation::new();
    let src = sim.add("src", Placement::new(0, 0), model(|ctx, _| ctx.send(0, 27)));
    let dst = sim.add("dst", Placement::new(0, 0), sink());
    assert!(sim.inject(usize::MAX, 0, 0, 0).is_err());
    assert!(sim.connect(src, 0, usize::MAX, 0, Link::new(1)).is_err());
    sim.connect(src, 0, dst, 0, Link::new(3)).unwrap();
    assert!(sim.connect(src, 0, dst, 1, Link::new(7)).is_err());
    sim.inject(src, 0, 0, 0).unwrap();
    let r = sim.run(serial()).unwrap();
    assert_eq!(r.events, 2);
    let delivery = &r.trace[1];
    assert_eq!(
        (delivery.dst, delivery.input, delivery.at, delivery.payload),
        (dst, 0, 3, 27)
    );
}
