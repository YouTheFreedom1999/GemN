//! Differential and progress tests for the two independent runtime choices.
use gemn::{
    Context, Error, Event, Link, Mapper, Model, Options, Partition, Placement, Report, Simulation,
    Synchronizer, Tick, Transport,
};
use std::{sync::mpsc, thread, time::Duration};

const MODES: [(Transport, Synchronizer); 4] = [
    (Transport::Central, Synchronizer::Global),
    (Transport::Direct, Synchronizer::Global),
    (Transport::Central, Synchronizer::Hierarchical),
    (Transport::Direct, Synchronizer::Hierarchical),
];

struct Producer;
impl Model<u16> for Producer {
    fn on_event(&mut self, ctx: &mut Context<u16>, batch: &[Event<u16>]) -> Result<(), Error> {
        for e in batch {
            thread::yield_now();
            ctx.send(0, e.payload)?;
            ctx.send(0, e.payload + 1)?;
        }
        Ok(())
    }
}

struct Consumer;
impl Model<u16> for Consumer {
    fn on_event(&mut self, _: &mut Context<u16>, batch: &[Event<u16>]) -> Result<(), Error> {
        // Look at actual callback inputs before final report sorting.
        assert_eq!(
            batch.iter().map(|e| e.payload).collect::<Vec<_>>(),
            [10, 11, 20, 21, 30, 31]
        );
        Ok(())
    }
}

fn fan_in(opts: Options) -> Report<u16> {
    let mut sim = Simulation::new();
    // Two remote sources (different chips) and one local source, all targeting
    // the exact same input. Different widths and sparse gaps exercise both banks.
    let a = sim.add("a", Placement::new(0, 0), Producer);
    let b = sim.add("b", Placement::new(1, 0), Producer);
    let c = sim.add("c", Placement::new(2, 0), Producer);
    let sink = sim.add("sink", Placement::new(2, 1), Consumer);
    for (src, delay, value) in [(c, 1, 30), (b, 13, 20), (a, 7, 10)] {
        sim.connect(src, 0, sink, 0, Link::new(delay)).unwrap();
        for due in [14, 15, 16, 20, 21, 22, 28, 29, 35, 42, 1 << 40, Tick::MAX] {
            sim.inject(src, 0, due - delay, value).unwrap();
        }
    }
    sim.run(opts).unwrap()
}

#[test]
fn multi_source_boundary_and_final_batch_match_serial() {
    let base = fan_in(Options {
        partition: Partition::Single,
        trace: true,
        ..Default::default()
    });
    assert_eq!(base.events, 12 * 9);
    for (transport, synchronizer) in MODES {
        for workers in 1..=4 {
            let r = fan_in(Options {
                workers,
                transport,
                synchronizer,
                mapper: Mapper::RoundRobin,
                trace: true,
                partition: Partition::Core,
                ..Default::default()
            });
            assert_eq!(r.trace, base.trace);
            assert_eq!(r.last_tick, Tick::MAX);
            assert_eq!(r.cross_events, 12 * 6);
            assert!(r.outer_windows < 100);
        }
    }
}

struct Relay;
impl Model<u16> for Relay {
    fn on_event(&mut self, ctx: &mut Context<u16>, batch: &[Event<u16>]) -> Result<(), Error> {
        for e in batch {
            if e.payload > 0 {
                ctx.send(0, e.payload - 1)?
            }
        }
        Ok(())
    }
}

// 0 --1--> 1 --7--> 2 --3--> 3 --feedback--> 0.
// Both chips span both workers. Inner windows need not divide outer ones.
fn ring(feedback: Tick, options: Options) -> Report<u16> {
    let mut sim = Simulation::new();
    for i in 0..4 {
        sim.add(format!("r{i}"), Placement::new(i / 2, i % 2), Relay);
    }
    for (i, delay) in [1, 7, 3, feedback].into_iter().enumerate() {
        sim.connect(i, 0, (i + 1) % 4, 0, Link::new(delay)).unwrap();
    }
    for t in 0..21 {
        sim.inject(0, 0, t, 12).unwrap();
    }
    sim.run(options).unwrap()
}

#[test]
fn group_windows_respect_reverse_link_and_exchange_after_idle() {
    for feedback in [2, 10] {
        let base = ring(
            feedback,
            Options {
                partition: Partition::Single,
                trace: true,
                ..Default::default()
            },
        );
        let mut outer = [0, 0];
        for (transport, synchronizer) in MODES {
            let report = ring(
                feedback,
                Options {
                    transport,
                    synchronizer,
                    trace: true,
                    workers: 2,
                    partition: Partition::Core,
                    mapper: Mapper::Manual(vec![0, 1, 0, 1]),
                    ..Default::default()
                },
            );
            assert_eq!(report.trace, base.trace);
            assert_eq!(report.cross_events, 21 * 12);
            assert_eq!(report.last_tick, 20 + 3 * (1 + 7 + 3 + feedback));
            match synchronizer {
                Synchronizer::Global => {
                    assert_eq!(report.windows, report.outer_windows);
                    outer[0] = report.outer_windows;
                }
                Synchronizer::Hierarchical => {
                    assert!(report.windows > report.outer_windows);
                    let width = feedback.min(7);
                    assert_eq!(report.outer_windows, report.last_tick / width + 1);
                    outer[1] = report.outer_windows;
                }
            }
        }
        assert!(outer[1] < outer[0]);
    }
}

#[test]
fn one_chip_can_pass_its_inner_barrier_while_another_is_busy() {
    struct Fast(mpsc::Sender<()>);
    impl Model<u16> for Fast {
        fn on_event(&mut self, ctx: &mut Context<u16>, _: &[Event<u16>]) -> Result<(), Error> {
            if ctx.now() == 0 {
                ctx.after(1, 0, 0)
            } else {
                self.0
                    .send(())
                    .map_err(|_| Error::Model("peer stopped".into()))
            }
        }
    }
    struct Busy(mpsc::Receiver<()>);
    impl Model<u16> for Busy {
        fn on_event(&mut self, _: &mut Context<u16>, _: &[Event<u16>]) -> Result<(), Error> {
            self.0
                .recv_timeout(Duration::from_secs(5))
                .map_err(|_| Error::Model("unnecessary global barrier".into()))
        }
    }
    for transport in [Transport::Central, Transport::Direct] {
        let mut sim = Simulation::new();
        let (tx, rx) = mpsc::channel();
        let a = sim.add("a", Placement::new(0, 0), Fast(tx));
        let b = sim.add("b", Placement::new(0, 1), Relay);
        let c = sim.add("c", Placement::new(1, 0), Busy(rx));
        sim.connect(a, 0, b, 0, Link::new(1)).unwrap();
        sim.connect(b, 0, c, 0, Link::new(300)).unwrap();
        sim.inject(a, 0, 0, 0).unwrap();
        sim.inject(c, 0, 0, 0).unwrap();
        let report = sim
            .run(Options {
                transport,
                synchronizer: Synchronizer::Hierarchical,
                mapper: Mapper::RoundRobin,
                workers: 3,
                partition: Partition::Core,
                ..Default::default()
            })
            .unwrap();
        assert_eq!((report.windows, report.outer_windows), (3, 1));
    }
}

#[test]
fn final_interchip_event_is_delivered_without_a_second_local_wakeup() {
    for (transport, synchronizer) in MODES {
        let mut sim = Simulation::new();
        let a = sim.add("first", Placement::new(0, 0), Relay);
        let b = sim.add("middle", Placement::new(0, 1), Relay);
        let c = sim.add("last", Placement::new(1, 0), Relay);
        sim.connect(a, 0, b, 0, Link::new(1)).unwrap();
        sim.connect(b, 0, c, 0, Link::new(300)).unwrap();
        sim.inject(a, 0, 298, 2).unwrap();
        let r = sim
            .run(Options {
                transport,
                synchronizer,
                partition: Partition::Core,
                mapper: Mapper::Manual(vec![0, 1, 0]),
                workers: 2,
                trace: true,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(
            r.trace.iter().map(|e| e.at).collect::<Vec<_>>(),
            [298, 299, 599]
        );
        assert_eq!((r.events, r.cross_events), (3, 2));
    }
}

#[test]
fn bootstrap_and_off_edge_inputs_cross_a_group_boundary() {
    struct Clock;
    impl Model<u16> for Clock {
        fn setup(&self, setup: &mut gemn::Setup) {
            setup.clock(2);
            setup.start();
        }
        fn tick(&mut self, ctx: &mut Context<u16>, _: &[Event<u16>]) -> Result<(), Error> {
            ctx.send(0, 0)?;
            if ctx.now() < 4 {
                ctx.keep_active()?
            }
            Ok(())
        }
    }
    struct Slow;
    impl Model<u16> for Slow {
        fn setup(&self, setup: &mut gemn::Setup) {
            setup.clock(8)
        }
        fn tick(&mut self, ctx: &mut Context<u16>, batch: &[Event<u16>]) -> Result<(), Error> {
            let arrival: Vec<_> = batch.iter().map(|e| e.at).collect();
            match ctx.now() {
                8 => assert_eq!(arrival, [7]),
                16 => assert_eq!(arrival, [9, 11]),
                unexpected => panic!("unexpected edge {unexpected}"),
            }
            Ok(())
        }
    }
    for (transport, synchronizer) in MODES {
        let mut sim = Simulation::new();
        let a = sim.add("a", Placement::new(0, 0), Clock);
        let b = sim.add("b", Placement::new(0, 1), Relay);
        let c = sim.add("c", Placement::new(1, 0), Slow);
        sim.connect(a, 0, c, 0, Link::new(7)).unwrap();
        sim.connect(a, 1, b, 0, Link::new(1)).unwrap();
        let r = sim
            .run(Options {
                transport,
                synchronizer,
                workers: 2,
                mapper: Mapper::Manual(vec![0, 1, 1]),
                partition: Partition::Core,
                ..Default::default()
            })
            .unwrap();
        assert_eq!((r.events, r.cross_events, r.last_tick), (3, 3, 16));
        assert_eq!(r.stats.iter().map(|s| s.ticks).sum::<u64>(), 5);
    }
}

#[test]
fn an_isolated_infinite_clock_yields_to_another_group_on_the_same_worker() {
    struct Clock;
    impl Model<u16> for Clock {
        fn on_event(&mut self, ctx: &mut Context<u16>, _: &[Event<u16>]) -> Result<(), Error> {
            if ctx.id() == 0 {
                return ctx.after(1, 0, 0);
            }
            Err(Error::Model("neighbor ran".into()))
        }
    }
    let mut sim = Simulation::new();
    let a = sim.add("a", Placement::new(0, 0), Clock);
    let b = sim.add("b", Placement::new(1, 0), Clock);
    let c = sim.add("c", Placement::new(1, 1), Relay);
    sim.connect(b, 0, c, 0, Link::new(1)).unwrap();
    for id in [a, b] {
        sim.inject(id, 0, 0, 0).unwrap()
    }
    let err = sim
        .run(Options {
            synchronizer: Synchronizer::Hierarchical,
            workers: 1,
            max_events: 1024,
            partition: Partition::Core,
            ..Default::default()
        })
        .unwrap_err();
    assert!(err.to_string().contains("neighbor ran"), "{err}");
}

#[test]
fn local_windows_preserve_boundaries_and_counts_across_multiple_dispatches() {
    // The 21 consecutive injections span more than two local bursts of eight.
    // The group is owned by one worker, so the direct path can continue locally.
    let mut sim = Simulation::new();
    let a = sim.add("a", Placement::new(0, 0), Relay);
    let b = sim.add("b", Placement::new(0, 1), Relay);
    let c = sim.add("c", Placement::new(1, 0), Relay);
    sim.connect(a, 0, b, 0, Link::new(1)).unwrap();
    sim.connect(b, 0, c, 0, Link::new(19)).unwrap();
    for t in 0..21 {
        sim.inject(a, 0, t, 2).unwrap();
    }
    let r = sim
        .run(Options {
            transport: Transport::Direct,
            synchronizer: Synchronizer::Hierarchical,
            mapper: Mapper::Manual(vec![0, 0, 1]),
            workers: 2,
            partition: Partition::Core,
            trace: true,
            ..Default::default()
        })
        .unwrap();
    // A/B produce 22 non-empty inner windows. C receives in two outer windows.
    assert_eq!((r.windows, r.outer_windows), (24, 3));
    assert_eq!((r.events, r.cross_events), (63, 42));
    assert_eq!(
        r.trace
            .iter()
            .filter(|e| e.dst == c)
            .map(|e| e.at)
            .collect::<Vec<_>>(),
        (20..41).collect::<Vec<_>>()
    );
}
