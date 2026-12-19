//! Compare GemN's sparse, edge-driven execution against an independent dense
//! tick-by-tick reference. A change is observable through a real output link.
use gemn::{
    Context, Error, Event, Link, Model, Options, Partition, Pins, Placement, Port, Reg, Setup,
    Simulation, Tick, registers,
};

const FLIGHT: Tick = 5;
const WORK: Port = 0;
const PULSE: Port = 1;

// Process one old job per edge. Every external job schedules one follow-up:
// odd costs use a local cycle count, even costs use an absolute timestamp.
struct Queue {
    period: Tick,
    jobs: Reg<u64>,
}
impl Model<u64> for Queue {
    registers!(jobs);
    fn setup(&self, s: &mut Setup) {
        s.clock(self.period);
        s.output(WORK, &[]);
        s.output(PULSE, &[]);
    }
    fn comb(&self, port: Port, _: &Pins, batch: &[Event<u64>]) -> Result<u64, Error> {
        Ok(match port {
            WORK => self.jobs.read(),
            PULSE => batch.iter().map(|e| e.payload).sum(),
            _ => unreachable!(),
        })
    }
    fn tick(&mut self, ctx: &mut Context<u64>, batch: &[Event<u64>]) -> Result<(), Error> {
        for e in batch.iter().filter(|e| e.src.is_none()) {
            if e.payload % 2 == 1 {
                ctx.after_cycles(3, e.payload)?;
            } else {
                ctx.at(ctx.now() + self.period + 1, e.payload)?;
            }
        }
        self.jobs
            .write(self.jobs.read().saturating_sub(1) + batch.len() as u64);
        Ok(())
    }
    fn active(&self) -> bool {
        self.jobs.read() != 0
    }
    fn finish(&self) -> Result<(), Error> {
        assert_eq!(self.jobs.read(), 0, "undrained work");
        Ok(())
    }
}

// Pure combinational logic receives both changing inputs. The observer only
// subscribes to their sum, while also sampling the unsubscribed job count.
struct Sum(Tick);
impl Model<u64> for Sum {
    fn setup(&self, s: &mut Setup) {
        s.clock(self.0);
        s.output(0, &[WORK, PULSE]);
    }
    fn comb(&self, _: Port, pins: &Pins, _: &[Event<u64>]) -> Result<u64, Error> {
        Ok(pins.get(WORK)? + pins.get(PULSE)?)
    }
}

struct Observer(Tick);
impl Model<u64> for Observer {
    fn setup(&self, s: &mut Setup) {
        s.clock(self.0);
        s.sensitive(2);
    }
    fn tick(&mut self, ctx: &mut Context<u64>, _: &[Event<u64>]) -> Result<(), Error> {
        ctx.send(0, (ctx.pin(2)? << 32) | ctx.pin(WORK)?)
    }
}

struct Log;
impl Model<u64> for Log {
    fn on_event(&mut self, _: &mut Context<u64>, _: &[Event<u64>]) -> Result<(), Error> {
        Ok(())
    }
}

#[derive(Default)]
struct Expected {
    callbacks: u64,
    outputs: Vec<(Tick, u64)>,
    timers: Vec<(Tick, u64)>,
}

// Scan *every* integer time, including all idle intervals. Follow-up jobs
// are inserted directly into the time array. No event heap or GemN clock API.
fn reference(period: Tick, inputs: &[(Tick, u64)]) -> Expected {
    let last = inputs.iter().map(|x| x.0).max().unwrap_or(0);
    // At most two jobs per input, plus the last timer and drain/reset edges.
    let end = last + (2 * inputs.len() as u64 + 7) * period;
    let mut calendar = vec![vec![]; end as usize + 1];
    for &(time, cost) in inputs {
        calendar[time as usize].push((cost, true));
    }
    let mut result = Expected::default();
    let mut incoming = vec![];
    let mut previous = None;
    let mut pending = std::collections::VecDeque::new();
    for t in 0..=end {
        incoming.append(&mut calendar[t as usize]);
        if t % period != 0 {
            continue;
        }
        let jobs = pending.len() as u64;
        let mut sum = jobs;
        for &(cost, external) in &incoming {
            sum += cost;
            if external {
                let due = if cost % 2 == 0 {
                    t + period + 1
                } else {
                    t + 3 * period
                };
                calendar[due as usize].push((cost, false));
                result.timers.push((due, cost));
            }
        }
        if previous.replace(sum) != Some(sum) {
            result.outputs.push((t + FLIGHT, (sum << 32) | jobs));
            result.callbacks += 1;
        }
        if jobs > 0 || !incoming.is_empty() {
            result.callbacks += 1;
        }
        pending.pop_front();
        pending.extend(incoming.drain(..));
    }
    assert_eq!((pending.len(), previous), (0, Some(0)));
    result.timers.sort_by_key(|&(due, _)| due);
    result
}

fn compare(period: Tick, inputs: &[(Tick, u64)], label: &str) -> Result<(), Error> {
    let expected = reference(period, inputs);
    for (partition, workers) in [(Partition::Single, 1), (Partition::Core, 2)] {
        let mut sim = Simulation::new();
        let log = sim.add("log", Placement::new(1, 0), Log);
        let observer = sim.add("observer", Placement::new(0, 0), Observer(period));
        let gate = sim.add("sum", Placement::new(0, 1), Sum(period));
        let queue = sim.add(
            "queue",
            Placement::new(0, 2),
            Queue {
                period,
                jobs: Reg::new(0),
            },
        );
        sim.wire(queue, WORK, gate, WORK)?;
        sim.wire(queue, PULSE, gate, PULSE)?;
        sim.wire(queue, WORK, observer, WORK)?;
        sim.wire(gate, 0, observer, 2)?;
        sim.connect(observer, 0, log, 0, Link::new(FLIGHT))?;
        for &(time, cost) in inputs {
            sim.inject(queue, 0, time, cost)?;
        }
        let report = sim.run(Options {
            partition,
            workers,
            trace: true,
            max_events: 100_000,
            ..Default::default()
        })?;
        let case = format!("{label} period={period} {partition:?}");
        assert_eq!(report.plan.workers, workers, "{case}");
        assert_eq!(report.plan.assignment.len(), workers, "{case}");
        assert_eq!(
            report.events as usize,
            2 * inputs.len() + expected.outputs.len(),
            "{case}"
        );
        let mut timers = vec![];
        let mut outputs = vec![];
        for e in &report.trace {
            if e.dst == log {
                outputs.push((e.at, e.payload));
            } else if e.src == Some(queue) {
                timers.push((e.at, e.payload));
            }
        }
        assert_eq!(timers.len(), expected.timers.len(), "{case}");
        for (i, t) in timers.iter().enumerate() {
            assert_eq!(*t, expected.timers[i], "{case} timer {i}");
        }
        assert_eq!(outputs.len(), expected.outputs.len(), "{case}");
        for (i, v) in outputs.iter().enumerate() {
            assert_eq!(*v, expected.outputs[i], "{case} output {i}");
        }
        assert_eq!(
            report.last_tick,
            expected.outputs.last().unwrap().0,
            "{case}"
        );
        assert_eq!(
            report.stats.iter().map(|s| s.ticks).sum::<u64>(),
            expected.callbacks,
            "{case}"
        );
    }
    Ok(())
}

#[test]
fn dense_and_sparse_bursts_match_every_edge_of_the_reference() -> Result<(), Error> {
    for seed in [7_u64, 1337, 0xcafe] {
        for gap in [2, 257] {
            let mut state = seed;
            let mut inputs = vec![];
            for t in 0..2048 {
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                if (state >> 32) % gap == 0 {
                    for i in 0..=state % 3 {
                        inputs.push((t, 1 + ((state >> 16) + i) % 8));
                    }
                }
            }
            inputs.reverse(); // Injection order cannot stand in for arrival time.
            for period in [1, 3, 7] {
                compare(period, &inputs, &format!("seed={seed} gap={gap}"))?;
            }
        }
    }
    Ok(())
}

#[test]
fn simultaneous_pin_changes_cancel_without_a_transient_wakeup() -> Result<(), Error> {
    // At t=0 the sum is 0 + 1. At t=1 it is 1 + 0. The observer
    // should see no change at t=1, even though both gate inputs changed.
    compare(1, &[(0, 1)], "cancelling inputs")?;
    compare(5, &[], "untriggered queue")
}

#[test]
fn registered_feedback_refreshes_at_the_last_representable_edge() -> Result<(), Error> {
    struct Feedback(Reg<u64>);
    impl Model<u64> for Feedback {
        registers!(0);
        fn setup(&self, s: &mut Setup) {
            s.clock(5);
            s.output(0, &[]);
            s.sensitive(0);
        }
        fn comb(&self, _: Port, _: &Pins, _: &[Event<u64>]) -> Result<u64, Error> {
            Ok(self.0.read())
        }
        fn tick(&mut self, ctx: &mut Context<u64>, batch: &[Event<u64>]) -> Result<(), Error> {
            if let Some(e) = batch.first() {
                self.0.write(e.payload);
            }
            assert_eq!(ctx.pin(0)?, if ctx.now() == Tick::MAX { 11 } else { 0 });
            Ok(())
        }
    }
    let mut sim = Simulation::new();
    let id = sim.add("feedback", Placement::new(0, 0), Feedback(Reg::new(0)));
    sim.wire(id, 0, id, 0)?;
    sim.inject(id, 0, Tick::MAX - 5, 11)?;
    let r = sim.run(Options::default())?;
    assert_eq!((r.stats[0].ticks, r.events, r.last_tick), (3, 1, Tick::MAX));
    Ok(())
}
