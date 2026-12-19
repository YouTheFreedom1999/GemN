#![cfg(feature = "trace")]
use gemn::{
    Context, Error, Event, GemModel, Model, Options, Placement, Reg, Setup, Simulation, Trace,
    components::{Credit, Fifo},
    trace::{EventId, Filter, TraceConfig},
    trigger::{Precision, Trigger},
};

#[derive(Trace)]
struct Mark {
    packet: u8,
    stalled: bool,
}

gemn::trace_define! {
    pub Grant { packet:u8, dest:u16 }
    Empty {}
}

#[derive(GemModel)]
struct Port {
    #[writable]
    enabled: Reg<bool>,
    queue: Fifo<u8>,
    credit: Credit,
    #[inspect(skip)]
    deliberately_filtered: String,
}
impl Model<u8> for Port {
    gemn::schema!();
    gemn::registers!(enabled);
    fn setup(&self, s: &mut Setup) {
        s.clock(2);
        s.watch_link(0);
    }
    fn tick(&mut self, ctx: &mut Context<u8>, batch: &[Event<u8>]) -> Result<(), Error> {
        for e in batch {
            self.queue.push(e.payload)?;
        }
        if self.enabled.read()
            && let Some(&packet) = self.queue.front()
        {
            let result = ctx.try_send_bytes(0, 4, packet)?;
            ctx.trace(Mark {
                packet,
                stalled: result.is_err(),
            })?;
            if result.is_ok() {
                self.queue.pop();
                self.credit.consume(1)?;
                gemn::trace!(ctx, Grant { packet, dest: 1 })?;
            }
        }
        gemn::trace!(ctx, Empty {})?;
        gemn::trace!(
            ctx,
            Unused {
                value: self.deliberately_filtered.parse::<u8>().unwrap()
            }
        )?;
        Ok(())
    }
}
#[derive(Trace)]
struct Unused {
    value: u8,
}

struct Sink;
impl Model<u8> for Sink {
    fn setup(&self, s: &mut Setup) {
        s.clock(8);
    }
    fn tick(&mut self, _: &mut Context<u8>, _: &[Event<u8>]) -> Result<(), Error> {
        Ok(())
    }
}
fn pair() -> gemn::Session<u8> {
    let mut sim = Simulation::new();
    sim.add(
        "chip0.port",
        Placement::new(0, 0),
        Port {
            enabled: Reg::new(true),
            queue: Fifo::new(2).unwrap(),
            credit: Credit::new(3).unwrap(),
            deliberately_filtered: "do not evaluate".into(),
        },
    );
    sim.add("chip1.sink", Placement::new(1, 0), Sink);
    sim.connect(0, 0, 1, 0, gemn::Link::limited(1, 1)).unwrap();
    sim.inject(0, 0, 0, 7).unwrap();
    sim.inject(0, 0, 1, 8).unwrap();
    sim.start(Options {
        workers: 2,
        trace: true,
        ..Default::default()
    })
    .unwrap()
}

#[test]
fn state_after_commit_busy_and_cross_clock_delivery_survive_resize() {
    let mut s = pair();
    let mut c = TraceConfig::memory();
    c.filter.kinds = ["state", "Mark", "Grant", "busy", "send", "delivery", "tick"]
        .map(String::from)
        .to_vec();
    s.set_trace(c).unwrap();
    s.step().unwrap();
    assert_eq!(s.inspect(0).unwrap()["credit.balance"].value, 2);
    assert!(!s.inspect(0).unwrap().contains_key("deliberately_filtered"));
    s.resize(1).unwrap();
    s.run_until(4).unwrap();
    assert_eq!(s.inspect(0).unwrap()["queue.depth"].value, 1);
    s.resize(2).unwrap();
    let r = s.resume().unwrap();
    assert_eq!(r.events, 4);
    let rows = r.recording.query(&Filter::default()).unwrap();
    let times = |kind: &str| {
        rows.iter()
            .filter(|e| e.kind == kind)
            .map(|e| e.now)
            .collect::<Vec<_>>()
    };
    assert_eq!(times("Mark"), [0, 2, 4]);
    assert_eq!(times("Grant"), [0, 4]);
    assert_eq!(times("busy"), [2]);
    let sends = rows.iter().filter(|e| e.kind == "send").collect::<Vec<_>>();
    assert_eq!(sends[0].parents, [EventId { src: None, seq: 0 }]);
    let arrivals = rows
        .iter()
        .filter(|e| e.kind == "delivery" && e.node == 1)
        .map(|e| (e.at, e.now, e.transaction))
        .collect::<Vec<_>>();
    assert_eq!(
        arrivals,
        [(5, 8, sends[0].transaction), (9, 16, sends[1].transaction)]
    );
    let depths = rows
        .iter()
        .filter(|e| e.kind == "state")
        .flat_map(|e| {
            e.fields
                .iter()
                .filter(|(name, _)| name == "queue.depth")
                .map(move |(_, v)| (e.now, *v))
        })
        .collect::<Vec<_>>();
    assert_eq!(depths, [(0, 0), (2, 1), (4, 0)]);
}

#[test]
fn bounded_ring_and_strict_channel_remain_independent() {
    let mut s = pair();
    let mut ring = TraceConfig::ring(1);
    ring.filter.kinds = vec!["Mark".into()];
    let mut events = TraceConfig::memory();
    events.filter.kinds = vec!["Grant".into()];
    events.verify = true;
    s.set_traces(vec![ring, events]).unwrap();
    let mut rule = Trigger::on(0, "Mark");
    rule.fields.push(("stalled".into(), 1));
    let h = s
        .run_triggered(20, &rule, |session, hit| {
            assert_eq!(session.now(), hit.paused_at);
            assert_eq!(session.trace_snapshot()?.stats.overwritten, 2);
            Ok(())
        })
        .unwrap()
        .unwrap();
    assert_eq!((h.tick, h.paused_at), (2, 20));
    let r = s.resume().unwrap().recording;
    assert_eq!(r.records.len(), 3);
    assert_eq!(r.records.iter().filter(|r| r.kind == "Grant").count(), 2);
}

#[test]
fn inspect_is_read_only_unless_explicitly_writable() {
    let mut s = pair();
    assert!(s.modify(0, "queue.depth", 5).is_err());
    assert!(s.modify(0, "enabled", 2).is_err());
    assert!(s.edits().is_empty());
    s.modify(0, "enabled", 0).unwrap();
    s.run_until(3).unwrap();
    assert_eq!(s.inspect(0).unwrap()["queue.depth"].value, 2);
    s.modify(0, "enabled", 1).unwrap();
    assert_eq!(s.edits()[1].tick, 3);
    assert_eq!(s.inspect(0).unwrap()["enabled"].value, 1);
    let r = s.resume().unwrap();
    assert_eq!(
        r.trace
            .iter()
            .filter(|e| e.dst == 1)
            .map(|e| e.at)
            .collect::<Vec<_>>(),
        [9, 13]
    );
}

#[derive(GemModel)]
struct Flag {
    high: Reg<bool>,
}
impl Model<u8> for Flag {
    gemn::schema!();
    gemn::registers!(high);
    fn setup(&self, s: &mut Setup) {
        s.clock(1);
    }
    fn tick(&mut self, _: &mut Context<u8>, batch: &[Event<u8>]) -> Result<(), Error> {
        self.high.write(batch[0].payload != 0);
        Ok(())
    }
}
fn signals(b: u64) -> gemn::Session<u8> {
    let mut sim = Simulation::new();
    for i in 0..2 {
        sim.add(
            format!("chip{i}"),
            Placement::new(i, 0),
            Flag {
                high: Reg::new(false),
            },
        );
    }
    for (n, t, v) in [(0, 100, 1), (0, 104, 0), (1, b, 1), (1, 106, 0)] {
        sim.inject(n, 0, t, v).unwrap();
    }
    sim.start(Options {
        workers: 2,
        ..Default::default()
    })
    .unwrap()
}
#[test]
fn transient_cross_domain_condition_and_timer_in_idle_gap() {
    let mut rule = Trigger::when(0, "high", 1).and(1, "high", 1);
    rule.quantum = 10;
    let h = signals(102).run_until_hit(110, &rule).unwrap().unwrap();
    assert_eq!((h.tick, h.paused_at), (102, 110));
    rule.precision = Precision::Sampled;
    assert_eq!(signals(102).run_until_hit(110, &rule).unwrap(), None);
    rule.precision = Precision::Exact;
    rule.duration = 2;
    let mut s = signals(102);
    let h = s.run_until_hit(110, &rule).unwrap().unwrap();
    assert_eq!((h.tick, s.now()), (103, 104));
    assert_eq!(s.resume().unwrap().events, 4);
    rule.duration = 1;
    assert_eq!(signals(104).run_until_hit(110, &rule).unwrap(), None);
    rule.duration = 3;
    assert_eq!(signals(102).run_until_hit(110, &rule).unwrap(), None);
    rule.precision = Precision::Accurate;
    assert_eq!(signals(102).run_until_hit(110, &rule).unwrap(), None);
}

#[test]
fn empty_gaps_do_not_need_per_tick_evaluation() {
    let mut s = signals(102);
    let mut rule = Trigger::when(1, "high", 0);
    rule.duration = 40;
    rule.precision = Precision::Exact;
    assert_eq!(s.run_until_hit(1000, &rule).unwrap().unwrap().tick, 39);
    assert_eq!(s.now(), 40);
    assert_eq!(
        s.run_until_hit(100, &Trigger::when(0, "oops", 1))
            .unwrap_err(),
        Error::Invalid("unknown field oops".into())
    );
    assert_eq!(s.now(), 40);
}

#[derive(GemModel)]
struct Delta {
    high: bool,
}
impl Model<u8> for Delta {
    gemn::schema!();
    fn on_event(&mut self, ctx: &mut Context<u8>, batch: &[Event<u8>]) -> Result<(), Error> {
        self.high = batch[0].payload == 1;
        if self.high {
            ctx.after(0, 0, 0)?;
        }
        Ok(())
    }
}

#[test]
fn state_is_sampled_after_delta_rounds_and_each_channel_has_its_own_baseline() {
    let mut sim = Simulation::new();
    sim.add("delta", Placement::new(0, 0), Delta { high: false });
    for t in [0, 2, 4] {
        sim.inject(0, 0, t, 1).unwrap();
    }
    let mut s = sim.start(Options::default()).unwrap();
    let mut a = TraceConfig::memory();
    a.filter.kinds.push("state".into());
    let mut b = a.clone();
    b.filter.start = 2;
    s.set_traces(vec![a, b]).unwrap();
    assert_eq!(s.run_until_hit(5, &Trigger::on(0, "state")).unwrap(), None);
    let rows = s
        .resume()
        .unwrap()
        .recording
        .query(&Filter::default())
        .unwrap();
    assert_eq!(
        rows.iter()
            .map(|r| (r.now, r.fields[0].1))
            .collect::<Vec<_>>(),
        [(0, 0), (2, 0)]
    );
}

#[test]
fn manual_merge_and_timer_causality_do_not_depend_on_recording() {
    struct Join;
    impl Model<u8> for Join {
        fn on_event(&mut self, ctx: &mut Context<u8>, batch: &[Event<u8>]) -> Result<(), Error> {
            if ctx.now() == 0 {
                let parents = [EventId::from(&batch[0]), EventId::from(&batch[1])];
                ctx.trace_cause(parents[1], &parents);
                gemn::trace!(
                    ctx,
                    Grant {
                        packet: ctx.now() as u8,
                        dest: 0
                    }
                )?;
                ctx.after(3, 0, 1)?;
            } else if ctx.now() == 3 {
                ctx.at(7, 2)?;
            }
            Ok(())
        }
    }
    let run = |record: bool| {
        let mut sim = Simulation::new();
        sim.add("merge", Placement::new(0, 0), Join);
        sim.inject(0, 0, 0, 7).unwrap();
        sim.inject(0, 0, 0, 8).unwrap();
        let mut s = sim
            .start(Options {
                trace: true,
                ..Default::default()
            })
            .unwrap();
        if record {
            s.set_trace(TraceConfig::memory()).unwrap();
        }
        s.resume().unwrap()
    };
    let r = run(true);
    assert_eq!(r.trace, run(false).trace);
    let root = EventId { src: None, seq: 1 };
    let f = Filter {
        transaction: Some(root),
        kinds: vec!["timer".into(), "Grant".into()],
        ..Default::default()
    };
    let rows = r.recording.query(&f).unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].parents, [EventId { src: None, seq: 0 }, root]);
    assert_eq!(rows[1].parents, rows[0].parents);
    assert_eq!(rows[2].parents, [rows[1].event.unwrap()]);
    assert_eq!(r.trace[3].transaction, Some(root));
}

#[test]
fn a_sampled_watch_skips_trillions_of_empty_samples_without_shifting_phase() {
    let mut sim = Simulation::new();
    sim.add(
        "distant",
        Placement::new(0, 0),
        Flag {
            high: Reg::new(false),
        },
    );
    let t = 1u64 << 48;
    sim.inject(0, 0, t, 1).unwrap();
    let mut s = sim.start(Options::default()).unwrap();
    let mut rule = Trigger::when(0, "high", 1);
    rule.precision = Precision::Sampled;
    rule.quantum = 10;
    let hit = s.run_until_hit(t + 20, &rule).unwrap().unwrap();
    assert_eq!(hit.paused_at, (t / 10 + 1) * 10);
    assert_eq!(hit.tick, hit.paused_at - 1);
}

#[test]
fn private_watch_does_not_renumber_exported_rows() -> Result<(), Error> {
    let run = |watch| {
        let mut s = pair();
        let mut c = TraceConfig::memory();
        c.filter.kinds = vec!["Grant".into()];
        s.set_trace(c)?;
        if watch {
            let hit = s.run_until_hit(5, &Trigger::on(0, "Mark"))?.unwrap();
            assert_eq!(hit.tick, 0);
        } else {
            s.run_until(5)?;
        }
        s.resume()?.recording.query(&Filter::default())
    };
    let baseline = run(false)?;
    assert_eq!(baseline.len(), 2);
    assert_eq!(run(true)?, baseline);
    Ok(())
}
