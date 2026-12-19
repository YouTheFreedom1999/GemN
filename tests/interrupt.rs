use gemn::{Context, Error, Event, Model, Options, PauseHandle, Placement, Simulation};
use std::sync::mpsc;
#[test]
fn controller_pauses_at_a_drained_cut_then_continues() {
    struct Pulse(mpsc::SyncSender<()>, mpsc::Receiver<()>);
    impl Model<u8> for Pulse {
        fn on_event(&mut self, c: &mut Context<u8>, _: &[Event<u8>]) -> Result<(), Error> {
            if c.now() == 0 && c.round() == 0 {
                self.0.send(()).unwrap();
                self.1.recv().unwrap();
                c.after(0, 0, 1)?;
                c.after(3, 0, 2)?;
            }
            Ok(())
        }
    }
    let (start, started) = mpsc::sync_channel(0);
    let (ack, acked) = mpsc::sync_channel(0);
    let handle = PauseHandle::default();
    let control = handle.clone();
    let thread = std::thread::spawn(move || {
        started.recv().unwrap();
        control.pause();
        ack.send(()).unwrap();
    });
    let mut sim = Simulation::new();
    sim.add("pulse", Placement::new(0, 0), Pulse(start, acked));
    sim.inject(0, 0, 0, 0).unwrap();
    let mut s = sim
        .start(Options {
            trace: true,
            ..Default::default()
        })
        .unwrap();
    assert!(s.run_interruptible(10, 0, &handle).is_err());
    assert!(s.run_interruptible(10, 2, &handle).unwrap());
    thread.join().unwrap();
    assert_eq!((s.now(), s.next_due()), (2, Some(3)));
    assert!(!s.run_interruptible(u64::MAX, 2, &handle).unwrap());
    let times = s
        .resume()
        .unwrap()
        .trace
        .into_iter()
        .map(|e| (e.at, e.round))
        .collect::<Vec<_>>();
    assert_eq!(times, [(0, 0), (0, 1), (3, 0)]);
}

gemn::trace_define! { Progress { tick:u64 } }

#[test]
fn same_model_builds_with_or_without_custom_trace_and_levels_are_lazy() {
    struct M;
    impl Model<u8> for M {
        fn on_event(&mut self, _ctx: &mut Context<u8>, _: &[Event<u8>]) -> Result<(), Error> {
            gemn::trace!(_ctx, 2, Progress { tick: _ctx.now() })?;
            gemn::trace!(
                _ctx,
                3,
                Progress {
                    tick: "filtered".parse::<u64>().unwrap()
                }
            )?;
            Ok(())
        }
    }
    let mut sim = Simulation::new();
    sim.add("m", Placement::new(0, 0), M);
    sim.inject(0, 0, 10, 0).unwrap();
    let s = sim.start(Options::default()).unwrap();
    #[cfg(feature = "trace")]
    let s = {
        let mut s = s;
        let mut c = gemn::trace::TraceConfig::memory();
        c.max_level = 2;
        c.filter.kinds.push("Progress".into());
        let mut d = c.clone();
        d.max_level = 1;
        s.set_traces(vec![c, d]).unwrap();
        s
    };
    let r = s.resume().unwrap();
    assert_eq!(r.events, 1);
    #[cfg(feature = "trace")]
    assert_eq!(r.recording.records.len(), 1);
}
