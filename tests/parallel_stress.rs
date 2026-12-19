//! Four simultaneous closed credit loops at unrelated clock rates.
//! GEMN_STRESS_SEEDS=32 cargo test --release --test parallel_stress
use gemn::{
    Context, Error, Event, Link, Mapper, Model, Options, Partition, Placement, Report, Setup,
    Simulation, Synchronizer, Tick, Transport,
};
use std::collections::{BTreeMap, VecDeque};

const FLOWS: usize = 4;
const MODES: [(Transport, Synchronizer); 4] = [
    (Transport::Direct, Synchronizer::Hierarchical),
    (Transport::Direct, Synchronizer::Global),
    (Transport::Central, Synchronizer::Hierarchical),
    (Transport::Central, Synchronizer::Global),
];

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Packet {
    stream: usize,
    id: usize,
    bytes: u64,
}

#[derive(Clone, Copy)]
enum Stage {
    Source,
    Forward,
    Sink,
}

// The oracle lists the exact input batch for every callback, including empty
// wakeups. A report sorted at the end cannot expose split or reordered batches.
type Schedule = BTreeMap<Tick, Vec<(Tick, u16, Packet)>>;
struct Station {
    stage: Stage,
    period: Tick,
    expected: Schedule,
    queue: VecDeque<Packet>,
    limit: usize,
    outstanding: usize,
    inject_fault: bool,
}

impl Model<Packet> for Station {
    fn setup(&self, s: &mut Setup) {
        s.clock(self.period);
        if !matches!(self.stage, Stage::Sink) {
            s.watch_link(0);
        }
    }
    fn tick(&mut self, ctx: &mut Context<Packet>, batch: &[Event<Packet>]) -> Result<(), Error> {
        let actual: Vec<_> = batch.iter().map(|e| (e.at, e.input, e.payload)).collect();
        let expected = self.expected.remove(&ctx.now());
        if expected.as_ref() != Some(&actual) {
            return Err(Error::Model(format!(
                "expected {expected:?}, got {actual:?}"
            )));
        }
        for e in batch {
            if self.inject_fault && e.payload.id == 7 {
                return Err(Error::Model("receiver fault during traffic".into()));
            }
            match self.stage {
                Stage::Source if e.input == 1 => {
                    self.outstanding = self
                        .outstanding
                        .checked_sub(1)
                        .ok_or_else(|| Error::Model("extra credit".into()))?;
                }
                Stage::Sink => ctx.send(0, e.payload)?,
                _ => self.queue.push_back(e.payload),
            }
        }
        while self.outstanding < self.limit
            && let Some(&p) = self.queue.front()
        {
            if let Err(returned) = ctx.try_send_bytes(0, p.bytes, p)? {
                if returned != p || ctx.ready(0)? {
                    return Err(Error::Model(
                        "busy send lost packet or reported ready".into(),
                    ));
                }
                break;
            }
            self.queue.pop_front();
            if matches!(self.stage, Stage::Source) {
                self.outstanding += 1;
            }
        }
        Ok(())
    }
    fn finish(&self) -> Result<(), Error> {
        if !self.expected.is_empty() || !self.queue.is_empty() || self.outstanding != 0 {
            return Err(Error::Model(format!(
                "missing callbacks {:?}, queued {}, outstanding {}",
                self.expected.first_key_value(),
                self.queue.len(),
                self.outstanding
            )));
        }
        Ok(())
    }
}

fn edge(t: Tick, period: Tick) -> Tick {
    t + (period - t % period) % period
}

fn network(seed: u64, count: usize, fault: bool) -> Result<Simulation<Packet>, Error> {
    let mut state = seed;
    let mut draw = |n| {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        (state >> 32) % n
    };
    let mut sim = Simulation::new();
    for stream in 0..FLOWS {
        let [tx_clock, fwd_clock, rx_clock] = [1 + draw(4), 1 + draw(5), 2 + draw(7)];
        let rate = 1 + draw(8);
        let out_rate = 1 + draw(4);
        let local = stream as u64;
        let remote = 17 + draw(23);
        // Some cases force outer windows shorter than most inner windows.
        let feedback = if stream == 0 && seed.is_multiple_of(2) {
            1
        } else {
            19 + draw(19)
        };
        let credits = [1, 3, 8, 16][stream];
        let mut offers = Vec::new();
        let mut acks: Vec<Tick> = Vec::new();
        let (mut tx, mut fwd, mut rx) = (Schedule::new(), Schedule::new(), Schedule::new());

        // Independent per-packet recurrence. Serialized stages preserve order,
        // so packet i waits for ACK(i - capacity) and the previous reservation.
        let (mut at, mut tx_free, mut fwd_free) = (0, 0, 0);
        for id in 0..count {
            if id == count / 2 {
                at += 1 << 47;
            }
            at += draw(3);
            let p = Packet {
                stream,
                id,
                bytes: 1 + draw(29),
            };
            offers.push((at, p));
            tx.entry(edge(at, tx_clock)).or_default().push((at, 0, p));
            let credit_at = if id < credits { 0 } else { acks[id - credits] };
            let send = edge(at.max(tx_free).max(credit_at), tx_clock);
            tx_free = send + p.bytes.div_ceil(rate);
            tx.entry(edge(tx_free, tx_clock)).or_default();
            let arrival = tx_free + local;
            fwd.entry(edge(arrival, fwd_clock))
                .or_default()
                .push((arrival, 0, p));
            fwd_free = edge(arrival.max(fwd_free), fwd_clock) + p.bytes.div_ceil(out_rate);
            fwd.entry(edge(fwd_free, fwd_clock)).or_default();
            let received = fwd_free + remote;
            let sampled = edge(received, rx_clock);
            rx.entry(sampled).or_default().push((received, 0, p));
            let ack = sampled + feedback;
            acks.push(ack);
            tx.entry(edge(ack, tx_clock)).or_default().push((ack, 1, p));
        }
        for batch in tx.values_mut() {
            // Initial stimuli precede remote credits at the same timestamp.
            batch.sort_unstable();
        }

        let chip = stream as u32;
        let peer = ((stream + 1) % FLOWS) as u32;
        let mut add = |stage, period, expected, chip, core| {
            sim.add(
                format!("chip{chip}.core{core}"),
                Placement::new(chip, core),
                Station {
                    stage,
                    period,
                    expected,
                    queue: VecDeque::new(),
                    limit: credits,
                    outstanding: 0,
                    inject_fault: fault && stream == 1 && matches!(stage, Stage::Sink),
                },
            )
        };
        let src = add(Stage::Source, tx_clock, tx, chip, 0);
        let relay = add(Stage::Forward, fwd_clock, fwd, chip, 1);
        let sink = add(Stage::Sink, rx_clock, rx, peer, 2);
        sim.connect(src, 0, relay, 0, Link::limited(local, rate))?;
        sim.connect(relay, 0, sink, 0, Link::limited(remote, out_rate))?;
        sim.connect(sink, 0, src, 1, Link::new(feedback))?;
        for (at, p) in offers {
            sim.inject(src, 0, at, p)?;
        }
    }
    Ok(sim)
}

fn check(seed: u64, count: usize, opts: Options, base: Option<&Report<Packet>>) -> Report<Packet> {
    let case = format!("seed={seed}, count={count}, {opts:?}");
    let report = network(seed, count, false)
        .and_then(|sim| {
            sim.run(Options {
                trace: true,
                max_events: (count * FLOWS * 6) as u64,
                ..opts
            })
        })
        .unwrap_or_else(|e| panic!("{case}: {e}"));
    assert_eq!(report.events, (count * FLOWS * 4) as u64, "{case}");
    if let Some(reference) = base {
        assert_eq!(report.cross_events, (count * FLOWS * 3) as u64, "{case}");
        assert!(report.stats.iter().all(|s| s.ticks > 0), "{case}");
        assert_eq!(report.last_tick, reference.last_tick, "{case}");
        assert_eq!(report.trace.len(), reference.trace.len(), "{case}");
        for (i, (a, b)) in report.trace.iter().zip(&reference.trace).enumerate() {
            assert_eq!(a, b, "{case}, event={i}");
        }
    }
    report
}

fn options(
    transport: Transport,
    synchronizer: Synchronizer,
    workers: usize,
    mapper: Mapper,
) -> Options {
    Options {
        partition: Partition::Core,
        transport,
        synchronizer,
        workers,
        mapper,
        ..Default::default()
    }
}

fn baseline(seed: u64, count: usize) -> Report<Packet> {
    check(
        seed,
        count,
        Options {
            partition: Partition::Single,
            ..Default::default()
        },
        None,
    )
}

// In registration order each triple is source, local relay, NEXT chip's sink.
// Chips 0 and 2 are exclusive, chip 1 spans workers 0/1, chip 3 spans 1/2.
fn mixed() -> Mapper {
    Mapper::Manual(vec![0, 0, 1, 0, 1, 2, 2, 2, 1, 1, 2, 0])
}

#[test]
fn randomized_credit_loops_match_analytical_schedule_and_single_domain() {
    let seeds = std::env::var("GEMN_STRESS_SEEDS")
        .map(|s| {
            s.parse::<u64>()
                .expect("GEMN_STRESS_SEEDS is a positive number")
        })
        .unwrap_or(2);
    assert!(seeds > 0);
    for seed in 1..=seeds {
        let base = baseline(seed, 32);
        for (transport, synchronizer) in MODES {
            for (workers, mapper) in [(2, Mapper::RoundRobin), (4, Mapper::Balanced), (3, mixed())]
            {
                check(
                    seed,
                    32,
                    options(transport, synchronizer, workers, mapper),
                    Some(&base),
                );
            }
        }
    }
}

#[test]
fn migrating_credit_loops_keep_every_batch_across_the_idle_gap() -> Result<(), Error> {
    // One seed with a slow credit return, one with a one-tick return path.
    for seed in [1, 2] {
        let base = baseline(seed, 32);
        for (transport, sync) in MODES {
            let mut opts = options(transport, sync, 3, mixed());
            opts.trace = true;
            let mut session = network(seed, 32, false)?.start(opts)?;
            session.run_until(3)?;
            session.remap(1, Mapper::Balanced)?;
            session.run_until(19)?;
            session.resize(4)?;
            session.run_until(1 << 47)?;
            session.resize(1)?;
            session.run_for(33)?;
            session.remap(2, Mapper::RoundRobin)?;
            let report = session.resume()?;
            let case = format!("seed={seed}, {transport:?}, {sync:?}");
            assert_eq!(report.last_tick, base.last_tick, "{case}");
            assert_eq!(report.trace.len(), base.trace.len(), "{case}");
            for (i, (a, b)) in report.trace.iter().zip(&base.trace).enumerate() {
                assert_eq!(a, b, "{case}, event={i}");
            }
            let ticks: u64 = report.stats.iter().map(|s| s.ticks).sum();
            assert_eq!(ticks, base.stats[0].ticks, "{case}");
        }
    }
    Ok(())
}

#[test]
fn sustained_backpressure_and_long_idle_gap_drain_every_queue() {
    let base = baseline(71, 1024);
    check(
        71,
        1024,
        options(Transport::Direct, Synchronizer::Hierarchical, 3, mixed()),
        Some(&base),
    );
}

#[test]
fn cancellation_with_credits_in_flight_preserves_the_receiver_error() {
    for (transport, synchronizer) in MODES {
        let opts = options(transport, synchronizer, 3, mixed());
        let error = network(71, 32, true)
            .unwrap()
            .run(opts.clone())
            .unwrap_err();
        assert!(
            matches!(&error, Error::Model(message) if message.contains("receiver fault during traffic")),
            "{opts:?}, got {error}"
        );
    }
}

// Single worker fixes the order of the replies. At time 0 the source announces
// a cross-group event due at 12, while the receiver still has local work.
// Nine local windows exceed the direct path's eight-window continuation bound.
// The receiver must remember the future delivery until its release barrier.
#[test]
fn inner_progress_does_not_erase_the_next_outer_delivery() {
    struct Relay;
    impl Model<bool> for Relay {
        fn on_event(
            &mut self,
            ctx: &mut Context<bool>,
            events: &[Event<bool>],
        ) -> Result<(), Error> {
            if events[0].payload {
                ctx.send(0, false)?;
            }
            Ok(())
        }
    }
    for (transport, synchronizer) in MODES {
        let mut sim = Simulation::new();
        let a = sim.add("sender", Placement::new(0, 0), Relay);
        let b = sim.add("receiver", Placement::new(1, 0), Relay);
        let c = sim.add("peer", Placement::new(1, 1), Relay);
        sim.connect(a, 0, b, 0, Link::new(12)).unwrap();
        sim.connect(b, 0, c, 0, Link::new(1)).unwrap();
        sim.inject(a, 0, 0, true).unwrap();
        for t in 0..9 {
            sim.inject(b, 0, t, false).unwrap();
        }
        let report = sim
            .run(options(transport, synchronizer, 1, Mapper::RoundRobin))
            .unwrap();
        assert_eq!(
            (report.last_tick, report.events, report.cross_events),
            (12, 11, 1),
            "{transport:?} {synchronizer:?}"
        );
    }
}
