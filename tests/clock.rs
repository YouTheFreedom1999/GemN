//! Edge-level oracles, including ordering across mixed event and clocked models.
use gemn::{
    Context, Error, Event, Link, Mapper, Model, Options, Partition, Pins, Placement, Port, Reg,
    Setup, Simulation, Synchronizer, Transport, registers,
};

const A: Placement = Placement::new(0, 0);
const B: Placement = Placement::new(1, 0);

struct Source(Reg<u64>);
impl Model<u64> for Source {
    registers!(0);
    fn setup(&self, s: &mut Setup) {
        s.clock(1);
        s.output(0, &[]);
    }
    fn comb(&self, _: Port, _: &Pins, _: &[Event<u64>]) -> Result<u64, Error> {
        Ok(self.0.read())
    }
    fn tick(&mut self, _: &mut Context<u64>, batch: &[Event<u64>]) -> Result<(), Error> {
        self.0.write(batch[0].payload);
        Ok(())
    }
}

struct PlusOne(bool);
impl Model<u64> for PlusOne {
    fn setup(&self, s: &mut Setup) {
        s.clock(1);
        s.output(0, if self.0 { &[0] } else { &[] });
    }
    fn comb(&self, _: Port, pins: &Pins, _: &[Event<u64>]) -> Result<u64, Error> {
        Ok(pins.get(0)? + 1)
    }
}

#[derive(Default)]
struct Reader(Vec<(u64, u64)>);
impl Model<u64> for Reader {
    fn setup(&self, s: &mut Setup) {
        s.clock(1);
        s.sensitive(0);
    }
    fn tick(&mut self, ctx: &mut Context<u64>, _: &[Event<u64>]) -> Result<(), Error> {
        self.0.push((ctx.now(), ctx.pin(0)?));
        Ok(())
    }
    fn finish(&self) -> Result<(), Error> {
        assert_eq!(self.0, [(0, 5), (11, 11)]);
        Ok(())
    }
}
#[test]
fn reverse_registered_chain_wakes_only_on_initial_value_and_change() -> Result<(), Error> {
    let mut sim = Simulation::new();
    let sink = sim.add("sink", B, Reader::default());
    let b = sim.add("plusB", B, PlusOne(true));
    let a = sim.add("plusA", A, PlusOne(true));
    let src = sim.add("src", A, Source(Reg::new(3)));
    sim.wire(src, 0, a, 0)?;
    sim.wire(a, 0, b, 0)?;
    sim.wire(b, 0, sink, 0)?;
    sim.inject(src, 0, 10, 9)?;
    sim.inject(src, 0, 20, 9)?;
    assert!(
        sim.plan(&Options {
            strict: true,
            ..Default::default()
        })
        .is_err()
    );
    let r = sim.run(Options::default())?;
    assert_eq!(r.plan.assignment.len(), 1);
    assert_eq!(r.stats[0].ticks, 4);
    Ok(())
}

#[test]
fn cycle_reports_complete_signal_path() -> Result<(), Error> {
    let mut sim = Simulation::new();
    let a = sim.add("a", A, PlusOne(true));
    let b = sim.add("b", B, PlusOne(true));
    let c = sim.add("c", B, PlusOne(true));
    sim.wire(a, 0, b, 0)?;
    sim.wire(b, 0, c, 0)?;
    sim.wire(c, 0, a, 0)?;
    let e = sim.plan(&Options::default()).unwrap_err();
    assert!(e.to_string().contains("a:0 -> b:0 -> c:0 -> a:0"), "{e}");
    Ok(())
}

#[test]
fn reject_bad_declarations_and_hidden_reads() -> Result<(), Error> {
    for expected in [
        "multiple drivers",
        "unconnected wire",
        "same clock",
        "zero-delay clocked",
        "undeclared combinational",
    ] {
        let mut sim = Simulation::new();
        let a = sim.add("src", A, Source(Reg::new(4)));
        let b = sim.add("dst", B, PlusOne(expected != "undeclared combinational"));
        if expected != "unconnected wire" {
            sim.wire(a, 0, b, 0)?;
        }
        match expected {
            "multiple drivers" => sim.wire(a, 0, b, 0)?,
            "same clock" => {
                let c = sim.add("slow", B, Sampler);
                sim.wire(a, 0, c, 0)?;
            }
            "zero-delay clocked" => sim.connect(a, 1, b, 0, Link::new(0))?,
            _ => {}
        }
        let e = sim.run(Options::default()).unwrap_err();
        assert!(e.to_string().contains(expected), "{e}");
    }
    Ok(())
}

struct Pipe {
    reverse: bool,
    a: Reg<u64>,
    b: Reg<u64>,
    edges: Reg<u64>,
}
impl Model<u64> for Pipe {
    registers!(a, b, edges);
    fn setup(&self, s: &mut Setup) {
        s.clock(2);
        s.start();
    }
    fn active(&self) -> bool {
        self.edges.read() < 3
    }
    fn tick(&mut self, ctx: &mut Context<u64>, batch: &[Event<u64>]) -> Result<(), Error> {
        self.edges.write(self.edges.read() + 1);
        match ctx.now() {
            0 => {
                if self.reverse {
                    self.b.write(self.a.read());
                }
                self.a.write(7);
                self.a.write(9);
                if !self.reverse {
                    self.b.write(self.a.read());
                }
                ctx.keep_active()?;
                ctx.keep_active()?;
                ctx.after_cycles(1, 100)?;
                ctx.at(2, 200)?;
                ctx.at(1_000_000, 300)?;
            }
            2 => {
                assert_eq!((self.a.read(), self.b.read()), (9, 3));
                assert_eq!(
                    batch.iter().map(|e| e.payload).collect::<Vec<_>>(),
                    [100, 200]
                );
            }
            4 => assert!(batch.is_empty()),
            1_000_000 => assert_eq!(batch[0].payload, 300),
            t => panic!("unexpected edge {t}"),
        }
        Ok(())
    }
    fn finish(&self) -> Result<(), Error> {
        assert_eq!(self.edges.read(), 4);
        Ok(())
    }
}

#[test]
fn active_list_register_order_and_sparse_timers() -> Result<(), Error> {
    let mut sim = Simulation::new();
    for i in 0..100 {
        sim.add(
            format!("pipe{i}"),
            A,
            Pipe {
                reverse: i % 2 == 0,
                a: Reg::new(3),
                b: Reg::new(0),
                edges: Reg::new(0),
            },
        );
    }
    let r = sim.run(Options::default())?;
    assert_eq!(
        (r.stats[0].ticks, r.events, r.last_tick),
        (400, 300, 1_000_000)
    );
    Ok(())
}

struct Sampler;
impl Model<u64> for Sampler {
    fn setup(&self, s: &mut Setup) {
        s.clock(4);
    }
    fn tick(&mut self, ctx: &mut Context<u64>, batch: &[Event<u64>]) -> Result<(), Error> {
        assert_eq!(ctx.now(), 4);
        assert_eq!(
            batch
                .iter()
                .map(|e| (e.at, e.round, e.payload))
                .collect::<Vec<_>>(),
            [(1, 0, 10), (3, 0, 30), (4, 0, 40), (4, 1, 41)]
        );
        assert!(matches!(ctx.at(3, 0), Err(Error::Invalid(_))));
        assert!(matches!(ctx.after_cycles(0, 0), Err(Error::Invalid(_))));
        assert_eq!(ctx.after_cycles(u64::MAX, 0), Err(Error::Overflow));
        assert_eq!(ctx.at(u64::MAX, 0), Err(Error::Overflow));
        Ok(())
    }
}

struct Relay;
impl Model<u64> for Relay {
    fn on_event(&mut self, ctx: &mut Context<u64>, batch: &[Event<u64>]) -> Result<(), Error> {
        ctx.send(0, batch[0].payload)
    }
}
#[test]
fn off_edge_and_delta_round_inputs_are_sampled_together_across_workers() -> Result<(), Error> {
    let mut reference = None;
    for (partition, workers) in [
        (Partition::Single, 1),
        (Partition::Core, 1),
        (Partition::Core, 2),
    ] {
        for transport in [Transport::Central, Transport::Direct] {
            for synchronizer in [Synchronizer::Global, Synchronizer::Hierarchical] {
                for mapper in [Mapper::RoundRobin, Mapper::Balanced] {
                    let mut sim = Simulation::new();
                    let sink = sim.add("sink", A, Sampler);
                    let local = sim.add("local", A, Relay);
                    let remote = sim.add("remote", B, Relay);
                    sim.connect(local, 0, sink, 1, Link::new(0))?;
                    sim.connect(remote, 0, sink, 2, Link::new(2))?;
                    sim.inject(sink, 0, 1, 10)?;
                    sim.inject(sink, 0, 4, 40)?;
                    sim.inject(remote, 0, 1, 30)?;
                    sim.inject(local, 0, 4, 41)?;
                    let r = sim.run(Options {
                        partition,
                        workers,
                        transport,
                        synchronizer,
                        mapper,
                        trace: true,
                        ..Default::default()
                    })?;
                    assert_eq!(r.stats.iter().map(|w| w.ticks).sum::<u64>(), 1);
                    assert_eq!(r.events, 6);
                    assert_eq!(reference.get_or_insert_with(|| r.trace.clone()), &r.trace);
                }
            }
        }
    }
    Ok(())
}

#[test]
fn overflow_rounding_to_edge_and_runaway_empty_ticks() -> Result<(), Error> {
    let mut sim = Simulation::new();
    let sink = sim.add("slow", A, Sampler);
    sim.inject(sink, 0, u64::MAX, 0)?;
    assert_eq!(sim.run(Options::default()).unwrap_err(), Error::Overflow);
    struct Always;
    impl Model<u64> for Always {
        fn setup(&self, s: &mut Setup) {
            s.clock(1);
            s.start();
        }
        fn tick(&mut self, ctx: &mut Context<u64>, _: &[Event<u64>]) -> Result<(), Error> {
            ctx.keep_active()
        }
    }
    let mut sim = Simulation::new();
    sim.add("always", A, Always);
    assert!(matches!(
        sim.run(Options {
            max_events: 3,
            ..Default::default()
        }),
        Err(Error::Limit(_))
    ));
    Ok(())
}

#[test]
fn overflow_in_link_wakeup_leaves_no_reservation() -> Result<(), Error> {
    struct Last;
    impl Model<u64> for Last {
        fn setup(&self, s: &mut Setup) {
            s.clock(2);
            s.watch_link(0);
        }
        fn tick(&mut self, ctx: &mut Context<u64>, _: &[Event<u64>]) -> Result<(), Error> {
            assert_eq!(ctx.try_send_bytes(0, 1, 42), Err(Error::Overflow));
            assert!(ctx.ready(0)?);
            Ok(())
        }
    }
    let mut sim = Simulation::new();
    let src = sim.add("last", A, Last);
    let sink = sim.add("sink", B, Relay);
    sim.connect(src, 0, sink, 0, Link::limited(0, 1))?;
    sim.inject(src, 0, u64::MAX - 1, 0)?;
    assert_eq!(sim.run(Options::default())?.events, 1);
    Ok(())
}

#[test]
fn a_single_edge_pulse_falls_through_an_unscheduled_gate() -> Result<(), Error> {
    struct Pulse;
    impl Model<u64> for Pulse {
        fn setup(&self, s: &mut Setup) {
            s.clock(1);
            s.output(0, &[]);
        }
        fn comb(&self, _: Port, _: &Pins, batch: &[Event<u64>]) -> Result<u64, Error> {
            Ok(u64::from(!batch.is_empty()))
        }
        fn tick(&mut self, _: &mut Context<u64>, _: &[Event<u64>]) -> Result<(), Error> {
            Ok(())
        }
    }
    struct Probe(Vec<(u64, u64)>);
    impl Model<u64> for Probe {
        fn setup(&self, s: &mut Setup) {
            s.clock(1);
            s.sensitive(0);
        }
        fn tick(&mut self, ctx: &mut Context<u64>, _: &[Event<u64>]) -> Result<(), Error> {
            self.0.push((ctx.now(), ctx.pin(0)?));
            Ok(())
        }
        fn finish(&self) -> Result<(), Error> {
            assert_eq!(self.0, [(0, 1), (9, 2), (10, 1)]);
            Ok(())
        }
    }
    let mut sim = Simulation::new();
    let src = sim.add("pulse", A, Pulse);
    let gate = sim.add("gate", A, PlusOne(true));
    let sink = sim.add("probe", A, Probe(Vec::new()));
    sim.wire(src, 0, gate, 0)?;
    sim.wire(gate, 0, sink, 0)?;
    sim.inject(src, 0, 9, 77)?;
    let r = sim.run(Options::default())?;
    assert_eq!(r.stats[0].ticks, 4);
    Ok(())
}
