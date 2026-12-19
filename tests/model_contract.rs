//! Errors that model generators should catch before running a full system.
use gemn::{
    Context, Error, Event, Link, Model, Options, Placement, Profile, Reg, Setup, Simulation,
    registers,
};

struct Declare(fn(&mut Setup));
impl Model<()> for Declare {
    fn setup(&self, s: &mut Setup) {
        self.0(s);
    }
}

const POS: Placement = Placement::new(0, 0);

#[test]
fn invalid_clock_and_wakeup_declarations_fail_before_any_input() {
    let bad: [fn(&mut Setup); 7] = [
        |s| s.clock(0),
        |s| {
            s.clock(3);
            s.clock(2);
        },
        |s| s.start(),
        |s| s.sensitive(0),
        |s| {
            s.clock(1);
            s.output(1, &[]);
            s.output(1, &[]);
        },
        |s| {
            s.clock(1);
            s.watch_link(9);
        },
        |s| {
            s.clock(1);
            s.sensitive(3);
        },
    ];
    for setup in bad {
        let mut sim = Simulation::new();
        sim.add("chip.tile.cpu", POS, Declare(setup));
        let err = sim.plan(&Options::default()).unwrap_err();
        assert!(err.to_string().contains("chip.tile.cpu"), "{err}");
    }
}

#[test]
fn invalid_instance_and_wire_paths_are_identified() {
    for name in ["cpu", "cpu..decode", "", ".shared"] {
        let mut sim = Simulation::new();
        sim.add("cpu", POS, Declare(|_| {}));
        sim.add(name, POS, Declare(|_| {}));
        assert!(matches!(
            sim.plan(&Options::default()),
            Err(Error::Invalid(_))
        ));
    }
    let mut sim = Simulation::new();
    let a = sim.add("src", POS, Declare(|s| s.clock(1)));
    assert!(sim.wire(a, 5, 1234, 0).is_err());
    let b = sim.add("dst", POS, Declare(|s| s.clock(1)));
    assert!(sim.plan(&Options::default()).is_ok());
    sim.wire(a, 5, b, 0).unwrap();
    assert!(
        sim.plan(&Options::default())
            .unwrap_err()
            .to_string()
            .contains("src:5")
    );
}

#[test]
fn incomplete_models_cannot_succeed_when_called() {
    for (declare, error) in [
        (Declare(|_| {}), "on_event"),
        (
            Declare(|s| {
                s.clock(1);
                s.start();
            }),
            "on_event",
        ),
        (
            Declare(|s| {
                s.clock(1);
                s.output(0, &[]);
            }),
            "comb",
        ),
    ] {
        let mut sim = Simulation::new();
        let id = sim.add("model", POS, declare);
        sim.inject(id, 0, 0, ()).unwrap();
        assert!(
            sim.run(Options::default())
                .unwrap_err()
                .to_string()
                .contains(error)
        );
    }
}

struct Legacy;
impl Model<u64> for Legacy {
    fn on_event(&mut self, ctx: &mut Context<u64>, batch: &[Event<u64>]) -> Result<(), Error> {
        if batch[0].src.is_none() {
            assert!(matches!(ctx.keep_active(), Err(Error::Invalid(_))));
            assert!(ctx.pin(0).is_err());
            assert!(ctx.ready_at(2).is_err());
            assert!(ctx.try_send_bytes(1, 0, 42).is_err());
            assert!(ctx.ready(1)?);
            ctx.send_bytes(1, 2, 99)?;
            assert_eq!(ctx.try_send_bytes(1, 1, 88)?, Err(88));
            let e = ctx.send(1, 10).unwrap_err();
            assert!(e.to_string().contains("busy until tick 2"));
            ctx.at(3, 101)?;
        }
        Ok(())
    }
}
#[test]
fn failed_operations_preserve_sequence_and_corrupted_traces_cannot_feed_mapping()
-> Result<(), Error> {
    let mut sim = Simulation::new();
    let src = sim.add("src", POS, Legacy);
    let dst = sim.add("dst", POS, Legacy);
    sim.connect(src, 1, dst, 0, Link::limited(2, 1))?;
    sim.inject(src, 0, 0, 1)?;
    let mut r = sim.run(Options {
        trace: true,
        ..Default::default()
    })?;
    assert_eq!(
        r.trace
            .iter()
            .map(|e| (e.at, e.seq, e.payload))
            .collect::<Vec<_>>(),
        [(0, 0, 1), (3, 1, 101), (4, 0, 99)]
    );
    let p = Profile::from_trace(&r)?;
    assert_eq!(p.traffic[&("src".into(), 1)], 1);
    r.trace[2].src = Some(999);
    assert!(Profile::from_trace(&r).is_err());
    r.trace[2].src = Some(src);
    r.trace[2].dst = 999;
    assert!(Profile::from_trace(&r).is_err());
    r.trace[2].dst = dst;
    r.plan.names[dst] = "src".into();
    assert!(Profile::from_trace(&r).is_err());
    Ok(())
}

#[test]
fn non_copy_register_reads_old_state_until_the_next_commit() -> Result<(), Error> {
    struct Buffer(Reg<String>);
    impl Model<()> for Buffer {
        registers!(0);
        fn setup(&self, s: &mut Setup) {
            s.clock(2);
            s.start();
        }
        fn tick(&mut self, ctx: &mut Context<()>, _: &[Event<()>]) -> Result<(), Error> {
            if ctx.now() == 0 {
                self.0.write("new".to_string());
                assert_eq!(self.0.get(), "old");
                ctx.keep_active()?;
            } else {
                assert_eq!(self.0.get(), "new");
            }
            Ok(())
        }
    }
    let mut sim = Simulation::new();
    sim.add("buffer", POS, Buffer(Reg::new("old".to_string())));
    assert_eq!(sim.run(Options::default())?.stats[0].ticks, 2);
    Ok(())
}

#[cfg(feature = "config")]
#[test]
fn runtime_options_are_explicit_and_typos_are_rejected() -> Result<(), Error> {
    use gemn::{Mapper, Synchronizer, Transport, assembly::System};
    let opts =
        Options::from_toml("mapper='balanced'\ntransport='direct'\nsynchronizer='hierarchical'")?;
    assert_eq!(opts.mapper, Mapper::Balanced);
    assert_eq!(opts.transport, Transport::Direct);
    assert_eq!(opts.synchronizer, Synchronizer::Hierarchical);
    for s in [
        "transport='shared'",
        "synchronizer='local'",
        "workers=1\nworker=8",
    ] {
        assert!(Options::from_toml(s).is_err());
    }
    let empty = System::default();
    assert!(empty.validate().is_err());
    assert!(empty.id("missing").is_err());
    Ok(())
}
