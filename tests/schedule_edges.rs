//! Scheduling boundaries shared by the event, link and clock engines.
use gemn::{
    Context, Error, Event, Link, Mapper, Model, Options, Partition, Pins, Placement, Port, Setup,
    Simulation, Synchronizer, Tick, Transport,
};

#[test]
fn unrepresentable_receiver_edge_rejects_send_before_reserving_bandwidth() -> Result<(), Error> {
    struct Source;
    impl Model<u8> for Source {
        fn on_event(&mut self, ctx: &mut Context<u8>, _: &[Event<u8>]) -> Result<(), Error> {
            // Arrival at MAX fits. The next even sampling edge does not.
            let attempt = ctx.try_send_bytes(0, 2, 99);
            let ready = ctx.ready_at(0)?;
            assert_eq!((attempt, ready), (Err(Error::Overflow), ctx.now()));
            ctx.send(0, 42)
        }
    }
    struct Sink;
    impl Model<u8> for Sink {
        fn setup(&self, setup: &mut Setup) {
            setup.clock(2);
        }
        fn tick(&mut self, ctx: &mut Context<u8>, batch: &[Event<u8>]) -> Result<(), Error> {
            assert_eq!(ctx.now(), Tick::MAX - 1);
            assert_eq!(batch.len(), 1);
            assert_eq!((batch[0].seq, batch[0].payload), (0, 42));
            Ok(())
        }
    }
    for partition in [Partition::Single, Partition::Chip] {
        let mut sim = Simulation::new();
        let src = sim.add("source", Placement::new(0, 0), Source);
        let dst = sim.add("sink", Placement::new(1, 0), Sink);
        sim.connect(src, 0, dst, 0, Link::limited(0, 1))?;
        sim.inject(src, 0, Tick::MAX - 2, 0)?;
        let mut session = sim.start(Options {
            partition,
            workers: 2,
            trace: true,
            ..Default::default()
        })?;
        session.pause_at(Tick::MAX - 1)?;
        assert_eq!(session.next_due(), Some(Tick::MAX - 1));
        session.resize(1)?;
        let report = session.resume()?;
        assert_eq!(report.events, 2);
        assert_eq!(report.trace.len(), 2);
    }
    Ok(())
}

struct Sender {
    relay_copy: bool,
}
impl Model<u8> for Sender {
    fn on_event(&mut self, ctx: &mut Context<u8>, batch: &[Event<u8>]) -> Result<(), Error> {
        for event in batch {
            ctx.send(0, event.payload)?;
            if self.relay_copy {
                ctx.send(1, event.payload + 3)?;
            }
        }
        Ok(())
    }
}

// The two paths arrive two ticks apart, but on the same sampling edge.
// Encode their callback order as two digits and clear on the next idle edge.
struct Pulse;
impl Model<u8> for Pulse {
    fn setup(&self, setup: &mut Setup) {
        setup.clock(5);
        setup.output(0, &[]);
    }
    fn comb(&self, _: Port, _: &Pins, batch: &[Event<u8>]) -> Result<u64, Error> {
        Ok(batch.iter().fold(0, |v, e| 10 * v + u64::from(e.payload)))
    }
    fn tick(&mut self, _: &mut Context<u8>, batch: &[Event<u8>]) -> Result<(), Error> {
        assert_eq!(batch.len(), 2);
        Ok(())
    }
}

struct Probe(Vec<(Tick, u64)>);
impl Model<u8> for Probe {
    fn setup(&self, setup: &mut Setup) {
        setup.clock(5);
        setup.sensitive(0);
    }
    fn tick(&mut self, ctx: &mut Context<u8>, _: &[Event<u8>]) -> Result<(), Error> {
        self.0.push((ctx.now(), ctx.pin(0)?));
        Ok(())
    }
    fn finish(&self) -> Result<(), Error> {
        // Edge 15 repeats edge 10's value, so there must be no notification.
        assert_eq!(
            self.0,
            [
                (0, 0),
                (10, 14),
                (20, 0),
                (25, 25),
                (30, 0),
                (Tick::MAX, 36)
            ]
        );
        Ok(())
    }
}

fn pulse_network() -> Result<Simulation<u8>, Error> {
    let mut sim = Simulation::new();
    let src = sim.add("src", Placement::new(0, 0), Sender { relay_copy: true });
    let relay = sim.add("relay", Placement::new(0, 1), Sender { relay_copy: false });
    let pulse = sim.add("pulse", Placement::new(1, 0), Pulse);
    let probe = sim.add("probe", Placement::new(1, 0), Probe(Vec::new()));
    sim.connect(src, 0, pulse, 0, Link::new(7))?;
    sim.connect(src, 1, relay, 0, Link::new(2))?;
    sim.connect(relay, 0, pulse, 0, Link::new(7))?;
    sim.wire(pulse, 0, probe, 0)?;
    for (at, value) in [(1, 1), (6, 1), (14, 2), (Tick::MAX - 9, 3)] {
        sim.inject(src, 0, at, value)?;
    }
    Ok(sim)
}

#[test]
fn migration_preserves_off_edge_arrivals_and_idle_pulse_withdrawals() -> Result<(), Error> {
    let baseline = pulse_network()?.run(Options {
        partition: Partition::Single,
        trace: true,
        ..Default::default()
    })?;
    assert_eq!(baseline.events, 16);
    for transport in [Transport::Central, Transport::Direct] {
        for synchronizer in [Synchronizer::Global, Synchronizer::Hierarchical] {
            let mut session = pulse_network()?.start(Options {
                partition: Partition::Core,
                workers: 3,
                trace: true,
                transport,
                synchronizer,
                ..Default::default()
            })?;
            // Cut between sends, arrivals and samples, including a refresh
            // without any events and the last legal edge.
            for (cut, workers) in [
                (2, 1),
                (9, 3),
                (10, 2),
                (15, 1),
                (19, 3),
                (20, 2),
                (26, 1),
                (30, 3),
                (Tick::MAX - 1, 2),
                (Tick::MAX, 3),
            ] {
                session.pause_at(cut)?;
                session.remap(workers, Mapper::RoundRobin)?;
                if matches!(cut, 10 | 15 | 20 | 30 | Tick::MAX) {
                    assert_eq!(session.next_due(), Some(cut));
                }
            }
            let report = session.resume()?;
            assert_eq!(report.trace, baseline.trace);
            assert_eq!(report.cross_events, 12);
            assert_eq!(report.last_tick, Tick::MAX);
        }
    }
    Ok(())
}

// Chip 0 is isolated. Chips 1 and 2 supply both levels of synchronization,
// but their link delay must not determine when chip 0 yields the worker.
fn isolated_clock(stress: bool) -> Result<Simulation<u8>, Error> {
    struct Clock;
    impl Model<u8> for Clock {
        fn on_event(&mut self, ctx: &mut Context<u8>, batch: &[Event<u8>]) -> Result<(), Error> {
            match batch[0].payload {
                0 => Ok(()),
                1 => ctx.after(1, 0, 1),
                _ => Err(Error::Model("neighbor ran".into())),
            }
        }
    }
    let mut sim = Simulation::new();
    let clock = sim.add("clock", Placement::new(0, 0), Clock);
    let peer = sim.add("peer", Placement::new(1, 0), Clock);
    let relay = sim.add("relay", Placement::new(1, 1), Clock);
    let dst = sim.add("dst", Placement::new(2, 0), Clock);
    sim.connect(peer, 0, relay, 0, Link::new(1))?;
    sim.connect(relay, 0, dst, 0, Link::new(Tick::MAX))?;
    if stress {
        sim.inject(clock, 0, 0, 1)?;
        sim.inject(peer, 0, 0, 2)?;
    } else {
        sim.inject(clock, 0, 0, 0)?;
        sim.inject(clock, 0, Tick::MAX - 1, 0)?;
    }
    Ok(sim)
}

#[test]
fn unrelated_long_link_does_not_starve_a_neighbor_on_a_shared_worker() -> Result<(), Error> {
    for transport in [Transport::Central, Transport::Direct] {
        let err = isolated_clock(true)?
            .run(Options {
                partition: Partition::Core,
                workers: 1,
                synchronizer: Synchronizer::Hierarchical,
                transport,
                max_events: 1024,
                ..Default::default()
            })
            .unwrap_err();
        assert!(
            matches!(&err, Error::Model(msg) if msg.contains("neighbor ran")),
            "{err}"
        );
    }
    Ok(())
}

#[test]
fn fairness_quantum_skips_idle_ticks_and_leaves_dedicated_workers_alone() -> Result<(), Error> {
    for (workers, windows) in [(1, 2), (4, 1)] {
        let report = isolated_clock(false)?.run(Options {
            partition: Partition::Core,
            workers,
            mapper: Mapper::RoundRobin,
            synchronizer: Synchronizer::Hierarchical,
            ..Default::default()
        })?;
        assert_eq!((report.events, report.last_tick), (2, Tick::MAX - 1));
        assert_eq!((report.windows, report.outer_windows), (windows, 1));
    }
    Ok(())
}
