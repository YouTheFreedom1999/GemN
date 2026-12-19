//! Check resumable execution against a single-domain run and hand-written timing oracles.
use gemn::{
    Context, Error, Event, Link, Mapper, Model, Options, Partition, Pins, Placement, Port, Setup,
    Simulation, Synchronizer, Tick, Transport,
};

const MODES: [(Transport, Synchronizer); 4] = [
    (Transport::Central, Synchronizer::Global),
    (Transport::Direct, Synchronizer::Global),
    (Transport::Central, Synchronizer::Hierarchical),
    (Transport::Direct, Synchronizer::Hierarchical),
];

fn options(transport: Transport, synchronizer: Synchronizer) -> Options {
    Options {
        partition: Partition::Core,
        workers: 4,
        trace: true,
        transport,
        synchronizer,
        ..Default::default()
    }
}

// Deliberately !Clone. A cut must move pending messages, never regenerate them.
#[derive(Debug, PartialEq, Eq)]
struct Packet(u32, u32);
struct Relay;
impl Model<Packet> for Relay {
    fn on_event(
        &mut self,
        ctx: &mut Context<Packet>,
        batch: &[Event<Packet>],
    ) -> Result<(), Error> {
        for e in batch {
            let Packet(id, left) = e.payload;
            if left > 0 {
                ctx.send(0, Packet(id, left - 1))?;
            }
        }
        Ok(())
    }
}

fn ring() -> Result<Simulation<Packet>, Error> {
    let mut sim = Simulation::new();
    for i in 0..4 {
        sim.add(format!("r{i}"), Placement::new(i / 2, i % 2), Relay);
    }
    for (i, delay) in [1, 7, 3, 11].into_iter().enumerate() {
        sim.connect(i, 0, (i + 1) % 4, 0, Link::new(delay))?;
        for j in 0..12 {
            sim.inject(i, 0, j, Packet(i as u32 * 12 + j as u32, 16))?;
        }
    }
    Ok(sim)
}

#[test]
fn remapping_mid_flight_preserves_every_delivery_and_total() -> Result<(), Error> {
    let baseline = ring()?.run(Options {
        partition: Partition::Single,
        trace: true,
        ..Default::default()
    })?;
    for (transport, sync) in MODES {
        let mut opts = options(transport, sync);
        opts.profile.work.insert("r1".into(), 100);
        let mut session = ring()?.start(opts)?;
        let initial = session.plan().clone();
        for (t, workers) in [(1, 1), (5, 4), (7, 2), (10, 3), (15, 1), (50, 3), (54, 2)] {
            session.pause_at(t)?;
            assert_eq!(session.now(), t);
            assert!(session.next_due().is_some_and(|when| when >= t));
            session.resize(workers)?;
            assert_eq!(session.plan().workers, workers);
            if workers == 2 {
                // The original weighted profile must survive repeated remaps.
                assert_eq!(session.plan().assignment, [1, 0, 1, 1]);
            }
            assert_eq!(session.plan().domains, initial.domains);
            assert_eq!(session.plan().groups, initial.groups);
        }
        let r = session.resume()?;
        assert_eq!(r.trace, baseline.trace);
        assert_eq!(
            (r.last_tick, r.events, r.cross_events),
            (99, 48 * 17, 48 * 16)
        );
        assert_eq!(r.stats.len(), 2);
        assert_eq!(r.stats.iter().map(|w| w.events).sum::<u64>(), r.events);
        assert_eq!(
            r.stats.iter().map(|w| w.batches).sum::<u64>(),
            baseline.stats[0].batches
        );
    }
    Ok(())
}

#[test]
fn cut_preserves_serializer_wakes_and_off_edge_samples() -> Result<(), Error> {
    struct Source;
    impl Model<Tick> for Source {
        fn setup(&self, s: &mut Setup) {
            s.clock(1);
            s.start();
            s.watch_link(0);
        }
        fn tick(&mut self, ctx: &mut Context<Tick>, batch: &[Event<Tick>]) -> Result<(), Error> {
            match ctx.now() {
                0 | 2 | 4 => {
                    assert!(batch.is_empty());
                    ctx.send_bytes(0, 8, ctx.now())?;
                }
                1 => {
                    assert_eq!(batch.len(), 1);
                    assert_eq!(ctx.try_send_bytes(0, 8, 99)?, Err(99));
                }
                6 => assert!(batch.is_empty()),
                other => panic!("extra wake {other}"),
            }
            Ok(())
        }
    }
    struct Sink;
    impl Model<Tick> for Sink {
        fn setup(&self, s: &mut Setup) {
            s.clock(8);
        }
        fn tick(&mut self, ctx: &mut Context<Tick>, batch: &[Event<Tick>]) -> Result<(), Error> {
            let records: Vec<_> = batch.iter().map(|e| (e.at, e.seq, e.payload)).collect();
            match ctx.now() {
                8 => assert_eq!(records, [(7, 0, 0)]),
                16 => assert_eq!(records, [(9, 1, 2), (11, 2, 4)]),
                _ => panic!("off-edge callback"),
            }
            Ok(())
        }
    }
    for (transport, sync) in MODES {
        let mut sim = Simulation::new();
        let a = sim.add("a", Placement::new(0, 0), Source);
        let b = sim.add("b", Placement::new(1, 0), Sink);
        // This unused one-tick edge triggers two-level scheduling.
        let peer = sim.add("peer", Placement::new(0, 1), Sink);
        sim.connect(a, 0, b, 0, Link::limited(5, 4))?;
        sim.connect(a, 1, peer, 0, Link::new(1))?;
        let mut s = sim.start(options(transport, sync))?;
        s.step()?;
        s.resize(1)?;
        s.inject(a, 0, 1, 0)?;
        s.run_for(6)?;
        assert_eq!((s.now(), s.next_due()), (7, Some(8)));
        s.resize(3)?;
        s.run_until(9)?;
        assert_eq!(s.next_due(), Some(16));
        s.run_until(16)?;
        assert!(!s.is_idle());
        s.step()?;
        assert!(s.is_idle());
        let r = s.resume()?;
        assert_eq!((r.last_tick, r.events, r.cross_events), (16, 4, 3));
        assert_eq!(r.stats.iter().map(|w| w.ticks).sum::<u64>(), 7);
    }
    Ok(())
}

#[test]
fn pause_carries_unbounded_domains_and_refresh_only_edges() -> Result<(), Error> {
    struct Pulse;
    impl Model<()> for Pulse {
        fn setup(&self, s: &mut Setup) {
            s.clock(1);
            s.output(0, &[]);
        }
        fn comb(&self, _: Port, _: &Pins, batch: &[Event<()>]) -> Result<u64, Error> {
            Ok(u64::from(!batch.is_empty()))
        }
        fn tick(&mut self, _: &mut Context<()>, _: &[Event<()>]) -> Result<(), Error> {
            Ok(())
        }
    }
    struct Sink(Vec<(Tick, u64)>);
    impl Model<()> for Sink {
        fn setup(&self, s: &mut Setup) {
            s.clock(1);
            s.sensitive(0);
        }
        fn tick(&mut self, ctx: &mut Context<()>, _: &[Event<()>]) -> Result<(), Error> {
            self.0.push((ctx.now(), ctx.pin(0)?));
            Ok(())
        }
        fn finish(&self) -> Result<(), Error> {
            assert_eq!(self.0, [(0, 0), (5, 1), (6, 0)]);
            Ok(())
        }
    }
    let mut sim = Simulation::new();
    let a = sim.add("a", Placement::new(0, 0), Pulse);
    let b = sim.add("b", Placement::new(1, 0), Sink(Vec::new()));
    sim.add("spare", Placement::new(2, 0), Pulse);
    sim.wire(a, 0, b, 0)?;
    let mut s = sim.start(options(Transport::Direct, Synchronizer::Hierarchical))?;
    assert_eq!(s.plan().window, None);
    s.run_until(5)?;
    assert!(s.is_idle()); // Quiescence must not invoke finish.
    s.inject(a, 0, 5, ())?;
    s.step()?;
    s.resize(1)?;
    assert_eq!(s.next_due(), Some(6));
    s.step()?;
    assert!(s.is_idle());
    assert_eq!(s.resume()?.last_tick, 6);
    Ok(())
}

#[test]
fn invalid_control_requests_leave_the_cut_reusable() -> Result<(), Error> {
    let mut sim = Simulation::new();
    let a = sim.add("a", Placement::new(0, 0), Relay);
    sim.add("b", Placement::new(1, 0), Relay);
    sim.inject(a, 0, Tick::MAX, Packet(0, 0))?;
    let mut s = sim.start(Options {
        mapper: Mapper::Manual(vec![1, 0]),
        workers: 2,
        trace: true,
        ..Default::default()
    })?;
    let old = s.plan().clone();
    assert!(s.resize(0).is_err());
    assert!(s.resize(1).is_err());
    assert_eq!(s.plan(), &old);
    s.remap(1, Mapper::RoundRobin)?;
    s.resize(20)?;
    assert_eq!(s.plan().workers, 2);
    s.run_until(Tick::MAX)?;
    assert!(s.run_until(0).is_err());
    assert!(s.inject(a, 0, 0, Packet(1, 0)).is_err());
    assert!(s.inject(42, 0, Tick::MAX, Packet(1, 0)).is_err());
    assert_eq!(s.step(), Err(Error::Overflow));
    s.inject(a, 0, Tick::MAX, Packet(1, 0))?;
    s.run_for(0)?;
    let r = s.resume()?;
    assert_eq!(r.last_tick, Tick::MAX);
    assert_eq!(
        r.trace
            .iter()
            .map(|e| (e.seq, e.payload.0))
            .collect::<Vec<_>>(),
        [(0, 0), (1, 1)]
    );
    Ok(())
}

#[test]
fn event_budget_is_global_and_failure_prevents_resume() -> Result<(), Error> {
    struct Oscillator;
    impl Model<()> for Oscillator {
        fn setup(&self, s: &mut Setup) {
            s.clock(1);
            s.start();
        }
        fn tick(&mut self, ctx: &mut Context<()>, _: &[Event<()>]) -> Result<(), Error> {
            ctx.keep_active()
        }
    }
    let mut sim = Simulation::new();
    sim.add("a", Placement::new(0, 0), Oscillator);
    sim.add("b", Placement::new(1, 0), Oscillator);
    let mut s = sim.start(Options {
        workers: 2,
        max_events: 4,
        ..Default::default()
    })?;
    s.step()?;
    s.resize(1)?;
    s.step()?;
    assert!(matches!(s.step(), Err(Error::Limit(_))));
    assert!(s.resize(2).is_err());
    assert!(s.inject(0, 0, 2, ()).is_err());
    assert!(s.resume().is_err());
    Ok(())
}
