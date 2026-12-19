//! Clocked router with one round-robin grant per edge. An output is usable
//! only when its serializer is idle and the remote slot has been returned.
use gemn::{
    Context, Error, Event, Link, Model, Options, Partition, Placement, Report, Setup, Simulation,
    Tick,
    components::{Arbiter, Credit, Fifo, Policy},
};

const EAST: u8 = 1;
const SOUTH: u8 = 2;
const BOTH: u8 = EAST | SOUTH;
const BURST: u16 = 128;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Packet {
    id: u16,
    mask: u8,
}

struct Router {
    fifo: [Fifo<Packet>; 2],
    arb: Arbiter,
    credit: [Credit; 2],
    in_flight: [Option<(u16, Tick)>; 2],
}

impl Model<Packet> for Router {
    fn setup(&self, s: &mut Setup) {
        s.clock(1);
        s.watch_link(0);
        s.watch_link(1);
    }

    fn tick(&mut self, ctx: &mut Context<Packet>, batch: &[Event<Packet>]) -> Result<(), Error> {
        // Inputs 0/1 are requests. Inputs 2/3 carry per-output credit returns.
        for event in batch {
            let port = usize::from(event.input);
            if port < 2 {
                self.fifo[port].push(event.payload)?;
            } else {
                let out = port - 2;
                if self.in_flight[out].take().map(|(id, _)| id) != Some(event.payload.id) {
                    return Err(Error::Model(format!("unexpected credit on output {out}")));
                }
                self.credit[out].restore(1)?;
            }
        }

        // Check all destinations before modifying a FIFO, credit or link.
        let mut available = 0;
        for (out, credit) in self.credit.iter().enumerate() {
            if credit.available() && ctx.ready(out as u16)? {
                available |= 1 << out;
            }
        }
        let eligible = self
            .fifo
            .each_ref()
            .map(|q| q.front().is_some_and(|p| p.mask & available == p.mask));
        if let Some(winner) = self.arb.step(&eligible, true)? {
            let packet = self.fifo[winner].pop().unwrap();
            for (out, credit) in self.credit.iter_mut().enumerate() {
                if packet.mask & (1 << out) != 0 {
                    ctx.send_bytes(out as u16, 4, packet)?;
                    credit.consume(1)?;
                    self.in_flight[out] = Some((packet.id, ctx.now()));
                }
            }
            // A disjoint request might be eligible before any link wakes us.
            if self.fifo.iter().any(|q| !q.is_empty()) {
                ctx.keep_active()?;
            }
        }
        Ok(())
    }

    fn finish(&self) -> Result<(), Error> {
        for (out, pending) in self.in_flight.iter().enumerate() {
            if let Some((id, sent)) = pending {
                return Err(Error::Model(format!(
                    "missing credit on output {out}, packet {id}, sent at {sent}"
                )));
            }
            assert_eq!(self.credit[out].balance(), 1);
        }
        assert!(self.fifo.iter().all(Fifo::is_empty));
        Ok(())
    }
}

struct Sink {
    period: Tick,
    drop_ack: Option<u16>,
}

impl Model<Packet> for Sink {
    fn setup(&self, s: &mut Setup) {
        s.clock(self.period);
    }
    fn tick(&mut self, ctx: &mut Context<Packet>, batch: &[Event<Packet>]) -> Result<(), Error> {
        assert_eq!(batch.len(), 1); // one slot per destination
        let packet = batch[0].payload;
        if self.drop_ack != Some(packet.id) {
            ctx.send(0, packet)?;
        }
        Ok(())
    }
}

fn run(
    partition: Partition,
    workers: usize,
    drop_ack: Option<u16>,
) -> Result<Report<Packet>, Error> {
    let mut sim = Simulation::new();
    let router = sim.add(
        "router",
        Placement::new(0, 0),
        Router {
            fifo: [Fifo::new(64)?, Fifo::new(64)?],
            arb: Arbiter::new(2, Policy::RoundRobin)?,
            credit: [Credit::new(1)?, Credit::new(1)?],
            in_flight: [None; 2],
        },
    );
    let east = sim.add(
        "east",
        Placement::new(0, 1),
        Sink {
            period: 1,
            drop_ack: None,
        },
    );
    let south = sim.add(
        "south",
        Placement::new(1, 0),
        Sink {
            period: 4,
            drop_ack,
        },
    );
    sim.connect(router, 0, east, 0, Link::limited(2, 4))?;
    sim.connect(router, 1, south, 0, Link::limited(3, 2))?;
    sim.connect(east, 0, router, 2, Link::new(3))?;
    sim.connect(south, 0, router, 3, Link::new(7))?;

    // South is reserved by packet 0. Packet 4 waits for both ports, leaving
    // East available for all three unicasts from the other FIFO.
    sim.inject(router, 0, 0, Packet { id: 0, mask: SOUTH })?;
    sim.inject(router, 0, 0, Packet { id: 4, mask: BOTH })?;
    for id in 1..=3 {
        sim.inject(router, 1, 0, Packet { id, mask: EAST })?;
    }
    // The previous winner was input 0, so input 1 should win first.
    for i in 0..BURST {
        sim.inject(
            router,
            1 - i % 2,
            64,
            Packet {
                id: 5 + i,
                mask: BOTH,
            },
        )?;
    }
    sim.run(Options {
        partition,
        workers,
        trace: true,
        max_events: 4096,
        ..Default::default()
    })
}

#[test]
fn independent_backpressure_atomic_multicast_and_round_robin() -> Result<(), Error> {
    let base = run(Partition::Single, 1, None)?;
    // Reconstruct actual launch ticks from physical arrival times, independent
    // of the slow sink's sampling edge. Check both copies of each multicast.
    let mut launches = [vec![], vec![]];
    for e in base.trace.iter().filter(|e| e.src == Some(0)) {
        let out = usize::from(e.out);
        launches[out].push((e.payload.id, e.at - [3, 5][out]));
    }
    let mut expected = [
        vec![(1, 1), (2, 7), (3, 13), (4, 19)],
        vec![(0, 0), (4, 19)],
    ];
    // After the first grant at 64, South samples at 72 and returns credit at
    // 79. Each following grant is 12 ticks apart. East takes only six ticks.
    for i in 0..BURST {
        let at = if i == 0 { 64 } else { 67 + 12 * u64::from(i) };
        for port in &mut expected {
            port.push((5 + i, at));
        }
    }
    assert_eq!(launches, expected);
    assert_eq!(base.last_tick, 67 + 12 * u64::from(BURST));
    for (partition, workers) in [
        (Partition::Chip, 2),
        (Partition::Core, 1),
        (Partition::Core, 3),
    ] {
        let report = run(partition, workers, None)?;
        assert_eq!(report.trace, base.trace);
        assert_eq!(report.last_tick, base.last_tick);
    }
    Ok(())
}

#[test]
fn missing_credit_is_reported_even_after_the_last_packet_arrives() {
    for (partition, workers) in [(Partition::Single, 1), (Partition::Core, 3)] {
        let error = run(partition, workers, Some(132)).unwrap_err();
        assert!(
            error.to_string().contains(
                "router at finish: model: missing credit on output 1, packet 132, sent at 1591"
            ),
            "{error}"
        );
    }
}
