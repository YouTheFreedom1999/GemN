use gemn::{
    Context, Error, Event, Model, Options, Placement, Session, Setup, Simulation, Tick,
    external::{External, Mode, Sync},
};

struct Sink;
impl Model<u8> for Sink {
    fn setup(&self, setup: &mut Setup) {
        setup.clock(4);
    }

    fn tick(&mut self, ctx: &mut Context<u8>, batch: &[Event<u8>]) -> Result<(), Error> {
        assert!(batch.iter().all(|e| ctx.now() == e.at.next_multiple_of(4)));
        Ok(())
    }
}

fn start() -> Result<Session<u8>, Error> {
    let mut sim = Simulation::new();
    sim.add("sink", Placement::new(0, 0), Sink);
    sim.start(Options {
        trace: true,
        ..Default::default()
    })
}

#[test]
fn resolved_live_and_causal_times_replay_exactly_in_submission_order() -> Result<(), Error> {
    let mut session = start()?;
    let mut io = External::new();
    io.register(0, 0, Mode::Replay, Sync::Preloaded)?;
    io.register(0, 1, Mode::Causal { min_delay: 3 }, Sync::Lookahead(20))?;
    io.register(0, 2, Mode::Live, Sync::Window(4))?;
    io.replay(&mut session, 0, 0, 8, 80)?;
    io.replay(&mut session, 0, 0, 3, 30)?;
    assert_eq!(io.advance(&mut session, 9)?, 3); // unseen requests may cause a response at 3
    assert_eq!(io.advance(&mut session, 9)?, 4); // aligned window, tick 4 not yet executed
    io.causal(&mut session, 0, 1, 1, 4, 41)?;
    io.live(&mut session, 0, 2, 42)?;
    assert_eq!(io.records()[2].cause, Some(1));
    assert_eq!(io.records()[3].at, 4);
    let reference = session.resume()?;
    assert_eq!(
        reference
            .trace
            .iter()
            .map(|e| (e.at, e.seq, e.input, e.payload))
            .collect::<Vec<_>>(),
        [(3, 1, 0, 30), (4, 2, 1, 41), (4, 3, 2, 42), (8, 0, 0, 80)]
    );
    let mut copy = start()?;
    for record in io.records() {
        record.replay(&mut copy)?;
    }
    assert_eq!(copy.resume()?.trace, reference.trace);
    Ok(())
}

#[test]
fn every_call_returns_to_host_at_the_nearest_port_boundary() -> Result<(), Error> {
    let mut session = start()?;
    let mut io = External::new();
    io.register(0, 0, Mode::Live, Sync::Lookahead(3))?;
    io.register(0, 1, Mode::Live, Sync::Window(5))?;
    for t in [3, 5, 8, 10, 13, 14] {
        assert_eq!(io.advance(&mut session, 14)?, t);
        assert!(session.is_idle());
    }
    io.register(0, 2, Mode::Live, Sync::Lockstep)?;
    assert_eq!(io.advance(&mut session, 100)?, 15);
    assert_eq!(io.advance(&mut session, 100)?, 16);
    assert_eq!(io.advance(&mut session, 16)?, 16);
    assert!(io.advance(&mut session, 15).is_err());
    assert_eq!(session.now(), 16);
    Ok(())
}

#[test]
fn pending_external_inputs_survive_worker_migration_and_replay() -> Result<(), Error> {
    let start_pair = || {
        let mut sim = Simulation::new();
        sim.add("a", Placement::new(0, 0), Sink);
        sim.add("b", Placement::new(1, 0), Sink);
        sim.start(Options {
            trace: true,
            ..Default::default()
        })
    };
    let mut s = start_pair()?;
    let mut io = External::new();
    io.register(0, 0, Mode::Live, Sync::Lookahead(3))?;
    io.register(1, 0, Mode::Causal { min_delay: 2 }, Sync::Window(5))?;
    for t in [2, 4, 5, 7, 9, 10] {
        assert_eq!(io.advance(&mut s, 10)?, t);
        io.live(&mut s, 0, 0, 1)?;
        io.live(&mut s, 0, 0, 2)?; // same port and timestamp, distinct inputs
        io.causal(&mut s, 1, 0, t - 1, t + 1, 3)?;
        s.resize(3 - s.plan().workers)?;
    }
    let online = s.resume()?;
    assert_eq!(online.events, 18);
    let mut replay = start_pair()?;
    for record in io.records() {
        record.replay(&mut replay)?;
    }
    assert_eq!(online.trace, replay.resume()?.trace);
    Ok(())
}

#[test]
fn invalid_contracts_and_late_inputs_leave_no_record_or_sequence_gap() -> Result<(), Error> {
    let mut session = start()?;
    let mut io = External::new();
    for sync in [Sync::Preloaded, Sync::Window(0), Sync::Lookahead(0)] {
        assert!(io.register(0, 0, Mode::Live, sync).is_err());
    }
    io.register(0, 0, Mode::Replay, Sync::Lookahead(5))?;
    io.register(0, 1, Mode::Causal { min_delay: 2 }, Sync::Window(5))?;
    assert!(io.register(0, 0, Mode::Live, Sync::Lockstep).is_err());
    assert_eq!(io.advance(&mut session, 10)?, 2);
    assert!(io.live(&mut session, 0, 0, 1).is_err()); // wrong mode
    assert!(io.live(&mut session, 0, 2, 1).is_err()); // unregistered
    assert!(io.replay(&mut session, 0, 0, 1, 1).is_err()); // could still be sampled at 4
    assert!(io.causal(&mut session, 0, 1, 3, 5, 1).is_err()); // future request
    assert!(io.causal(&mut session, 0, 1, 2, 3, 1).is_err()); // insufficient delay
    assert!(io.records().is_empty());
    io.replay(&mut session, 0, 0, 2, 2)?;
    io.register(9, 0, Mode::Live, Sync::Lockstep)?;
    assert!(io.live(&mut session, 9, 0, 1).is_err());
    assert!(io.advance(&mut session, 10).is_err());
    assert_eq!(io.records().len(), 1);
    let report = session.resume()?;
    assert_eq!((report.events, report.trace[0].seq), (1, 0));
    Ok(())
}

#[test]
fn poll_saturates_at_max_but_causal_or_sampling_overflow_is_rejected() -> Result<(), Error> {
    let mut session = start()?;
    let mut io = External::new();
    io.register(0, 0, Mode::Replay, Sync::Preloaded)?;
    assert_eq!(io.advance(&mut session, Tick::MAX - 1)?, Tick::MAX - 1);
    io.register(0, 1, Mode::Causal { min_delay: 2 }, Sync::Lookahead(10))?;
    assert_eq!(io.advance(&mut session, Tick::MAX)?, Tick::MAX);
    assert_eq!(
        io.causal(&mut session, 0, 1, Tick::MAX - 1, Tick::MAX, 1),
        Err(Error::Overflow)
    );
    assert_eq!(
        io.replay(&mut session, 0, 0, Tick::MAX, 1),
        Err(Error::Overflow)
    );
    assert!(io.records().is_empty());
    assert_eq!(session.resume()?.events, 0);
    Ok(())
}
