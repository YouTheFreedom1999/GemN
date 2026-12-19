use gemn::{
    Context, Error, Event, Link, Model, Options, Partition, Placement, Setup, Simulation, Tick,
    components::{Arbiter, Credit, Fifo, Pipeline, Policy, ReadyValid, Sram, Timer},
};

#[test]
fn invalid_dimensions_are_rejected() {
    assert!(Fifo::<u32>::new(0).is_err());
    assert!(Credit::new(0).is_err());
    assert!(Credit::with_balance(1, 2).is_err());
    assert!(Pipeline::<u32>::new(0).is_err());
    assert!(Sram::new(0, 0).is_err());
    assert!(Arbiter::new(0, Policy::Fixed).is_err());
}

#[test]
fn fifo_every_single_edge_at_depths_one_to_four() {
    for depth in 1..=4 {
        for len in 0..=depth {
            let mut initial = Fifo::new(depth).unwrap();
            for tag in 0..len {
                initial.push(tag).unwrap();
            }
            for pop in [false, true] {
                for push in [None, Some(99)] {
                    let mut f = initial.clone();
                    let result = f.step(pop, push);
                    let valid = (!pop || len > 0) && (push.is_none() || len < depth || pop);
                    assert_eq!(result.is_ok(), valid);
                    let mut expected = (0..len).collect::<Vec<_>>();
                    if valid {
                        let head = pop.then(|| expected.remove(0));
                        assert_eq!(result.unwrap(), head);
                        expected.extend(push);
                    }
                    assert_eq!(f.len(), expected.len());
                    assert_eq!(f.is_full(), expected.len() == depth);
                    assert_eq!(f.front(), expected.first());
                    for tag in expected {
                        assert_eq!(f.pop(), Some(tag));
                    }
                    assert!(f.is_empty());
                }
            }
        }
    }
}

#[test]
fn credit_returns_precede_spend_and_fail_atomically() {
    for capacity in 1..=4 {
        for balance in 0..=capacity {
            for give in 0..=capacity + 1 {
                for take in 0..=capacity + 1 {
                    let mut ledger = Credit::with_balance(capacity, balance).unwrap();
                    let valid = balance + give <= capacity && balance + give >= take;
                    assert_eq!(ledger.step(give, take).is_ok(), valid);
                    assert_eq!(
                        ledger.balance(),
                        if valid {
                            balance + give - take
                        } else {
                            balance
                        }
                    );
                    assert_eq!(ledger.available(), ledger.balance() > 0);
                }
            }
        }
    }
    let mut c = Credit::new(usize::MAX).unwrap();
    assert!(c.step(1, 1).is_err());
    assert_eq!(c.balance(), usize::MAX);
}

#[test]
fn source_keeps_payload_stable_when_stalled() {
    let mut rv = ReadyValid::default();
    assert!(!rv.valid());
    rv.offer(String::from("A")).unwrap();
    assert_eq!(rv.transfer(false), None);
    assert_eq!(rv.offer(String::from("B")), Err(String::from("B")));
    assert_eq!(rv.payload().map(String::as_str), Some("A"));
    assert_eq!(rv.transfer(true).as_deref(), Some("A"));
    assert!(!rv.valid());
    assert_eq!(rv.transfer(true), None);
}

#[test]
fn pipeline_delay_and_stall_preserve_bubbles() {
    let mut p = Pipeline::new(3).unwrap();
    assert_eq!(p.step(Some(1), true), Ok(None));
    assert_eq!(p.step(None, true), Ok(None));
    assert_eq!(p.step(Some(2), false), Ok(None));
    assert_eq!(p.output(), Some(&1));
    assert!(!p.input_ready(false));
    assert_eq!(p.step(Some(3), false), Err(3));
    assert_eq!(p.step(None, false), Ok(None));
    assert_eq!(p.step(Some(3), true), Ok(Some(1)));
    assert_eq!(p.step(None, true), Ok(None));
    assert_eq!(p.step(None, true), Ok(Some(2)));
    assert_eq!(p.step(None, true), Ok(Some(3)));
    assert!(p.is_empty());
}

#[test]
fn sram_read_before_write_and_illegal_edges() {
    let mut mem = Sram::new(2, 0).unwrap();
    mem.step(Some(0), Some((0, 11))).unwrap();
    assert_eq!(mem.output(), Some(&0));
    assert!(mem.step(Some(0), Some((2, 9))).is_err());
    assert!(mem.step(Some(2), Some((0, 8))).is_err());
    assert_eq!(mem.output(), Some(&0));
    mem.step(Some(0), None).unwrap();
    assert_eq!(mem.output(), Some(&11));
    mem.step(None, None).unwrap();
    assert_eq!(mem.output(), None);
}

#[test]
fn round_robin_only_rotates_on_a_real_grant() {
    let mut arb = Arbiter::new(3, Policy::RoundRobin).unwrap();
    let all = [true; 3];
    for i in 0..9 {
        assert!(arb.select(&[true]).is_err());
        assert_eq!(arb.step(&[false; 3], true).unwrap(), None);
        assert_eq!(arb.step(&all, false).unwrap(), None);
        assert_eq!(arb.select(&all).unwrap(), Some(i % 3));
        assert_eq!(arb.step(&all, true).unwrap(), Some(i % 3));
    }
    let mut fixed = Arbiter::new(3, Policy::Fixed).unwrap();
    for _ in 0..3 {
        assert_eq!(fixed.step(&[false, true, true], true).unwrap(), Some(1));
    }
}

#[test]
fn rearmed_and_cancelled_deadlines_ignore_old_notifications() {
    let mut t = Timer::default();
    assert_eq!(t.after(10, 2), Ok(12));
    t.at(17);
    assert_eq!(t.after(u64::MAX, 1), Err(Error::Overflow));
    assert_eq!(t.deadline(), Some(17));
    assert!(!t.fire(12));
    assert!(t.fire(17));
    assert!(!t.fire(17));
    t.at(21);
    t.cancel();
    assert!(!t.fire(21));
}

// Same model and all input patterns as formal/Backpressure.tla.
// Input 0 is a new packet, input 1 a returned credit.
struct Source {
    queued: Fifo<u8>,
    credit: Credit,
    awaiting_retry: bool,
}
impl Model<u8> for Source {
    fn setup(&self, setup: &mut Setup) {
        setup.clock(1);
        setup.watch_link(0);
    }
    fn tick(&mut self, ctx: &mut Context<u8>, batch: &[Event<u8>]) -> Result<(), Error> {
        for e in batch {
            match e.input {
                0 => self.queued.push(e.payload)?,
                1 => self.credit.restore(1)?,
                _ => return Err(Error::Model("unknown source input".into())),
            }
        }
        // A queued transmission and a correct refusal could give identical
        // arrival times. Check at the sender as well as at the destination.
        if ctx.now() == 1 {
            assert!(!ctx.ready(0)?);
            assert_eq!(ctx.ready_at(0)?, 2);
            self.awaiting_retry = true;
        } else if self.awaiting_retry {
            assert_eq!(ctx.now(), 2);
            assert_eq!(self.queued.front(), Some(&2));
            assert_eq!(self.credit.balance(), 1);
            self.awaiting_retry = false;
        }
        if self.credit.available()
            && let Some(&id) = self.queued.front()
        {
            let ready = ctx.ready(0)?;
            match ctx.try_send_bytes(0, 8, id)? {
                Ok(()) => {
                    assert!(ready);
                    assert_eq!(self.queued.pop(), Some(id));
                    self.credit.consume(1)?;
                }
                Err(retained) => {
                    assert!(!ready);
                    assert_eq!(self.queued.front(), Some(&retained));
                }
            }
        }
        Ok(())
    }
    fn finish(&self) -> Result<(), Error> {
        assert!(!self.awaiting_retry);
        assert!(self.queued.is_empty());
        assert_eq!(self.credit.balance(), 2);
        Ok(())
    }
}

struct Receiver;
impl Model<u8> for Receiver {
    fn on_event(&mut self, ctx: &mut Context<u8>, batch: &[Event<u8>]) -> Result<(), Error> {
        for e in batch {
            ctx.send(0, e.payload)?;
        }
        Ok(())
    }
}

fn deliveries(requests: &[Tick], mode: Partition, workers: usize) -> Vec<(Tick, u8)> {
    let mut sim = Simulation::new();
    let a = sim.add(
        "source",
        Placement::new(0, 0),
        Source {
            queued: Fifo::new(2).unwrap(),
            credit: Credit::new(2).unwrap(),
            awaiting_retry: false,
        },
    );
    let b = sim.add("receiver", Placement::new(1, 0), Receiver);
    sim.connect(a, 0, b, 0, Link::limited(7, 4)).unwrap();
    sim.connect(b, 0, a, 1, Link::new(3)).unwrap();
    for (i, &at) in requests.iter().enumerate() {
        sim.inject(a, 0, at, (i + 1) as u8).unwrap();
    }
    let report = sim
        .run(Options {
            workers,
            partition: mode,
            trace: true,
            ..Default::default()
        })
        .unwrap();
    report
        .trace
        .into_iter()
        .filter(|e| e.dst == b)
        .enumerate()
        .map(|(i, e)| {
            assert_eq!(e.seq, i as u64);
            (e.at, e.payload)
        })
        .collect()
}

#[test]
fn link_busy_keeps_fifo_head_until_ready_at_tick_two() {
    for (mode, n) in [
        (Partition::Single, 1),
        (Partition::Chip, 1),
        (Partition::Chip, 2),
    ] {
        assert_eq!(deliveries(&[0, 1], mode, n), [(9, 1), (11, 2)]);
    }
}

#[test]
fn bounded_backpressure_matches_tla_oracle() {
    for b in 1..=4 {
        for c in std::iter::once(None).chain((b + 1..=15).map(Some)) {
            let mut requests = vec![0, b];
            requests.extend(c);
            let mut expected = vec![(9, 1), (b.max(2) + 9, 2)];
            // Third packet is also gated by the return of credit 1 at tick 12.
            if let Some(t) = c {
                expected.push((t.max(12) + 9, 3));
            }
            for (mode, n) in [(Partition::Single, 1), (Partition::Chip, 2)] {
                assert_eq!(
                    deliveries(&requests, mode, n),
                    expected,
                    "{requests:?} {mode:?}"
                );
            }
        }
    }
}
