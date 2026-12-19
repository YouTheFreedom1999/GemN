//! One slot, two packets. The same model runs in all three execution modes.
use gemn::{Context, Error, Event, Link, Model, Options, Partition, Placement, Report, Simulation};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Msg {
    Start,
    Data(u8),
    Release(u8),
    Credit(u8),
}

struct Sender {
    issued: u8,
    free: bool,
}
impl Model<Msg> for Sender {
    fn on_event(&mut self, ctx: &mut Context<Msg>, batch: &[Event<Msg>]) -> Result<(), Error> {
        for e in batch {
            match e.payload {
                Msg::Start if self.issued == 0 => {}
                Msg::Credit(id) if id == self.issued && !self.free => self.free = true,
                _ => {
                    return Err(Error::Model(format!(
                        "unexpected {:?} on input {}",
                        e.payload, e.input
                    )));
                }
            }
        }
        if self.free && self.issued < 2 {
            self.free = false;
            self.issued += 1;
            ctx.send(0, Msg::Data(self.issued))?;
        }
        Ok(())
    }
    fn finish(&self) -> Result<(), Error> {
        if self.issued != 2 || !self.free {
            return Err(Error::Model("input 0 still waiting for credit".into()));
        }
        Ok(())
    }
}

#[derive(Default)]
struct Receiver {
    slot: Option<u8>,
}
impl Model<Msg> for Receiver {
    fn on_event(&mut self, ctx: &mut Context<Msg>, batch: &[Event<Msg>]) -> Result<(), Error> {
        for e in batch {
            match e.payload {
                Msg::Data(id) if self.slot.is_none() => {
                    self.slot = Some(id);
                    ctx.after(3, 0, Msg::Release(id))?;
                }
                Msg::Release(id) if self.slot == Some(id) => {
                    self.slot = None;
                    ctx.send(0, Msg::Credit(id))?;
                }
                _ => return Err(Error::Model("invalid slot transition".into())),
            }
        }
        Ok(())
    }
    fn finish(&self) -> Result<(), Error> {
        if self.slot.is_some() {
            return Err(Error::Model("slot occupied".into()));
        }
        Ok(())
    }
}

fn build() -> Result<Simulation<Msg>, Error> {
    let mut sim = Simulation::new();
    let a = sim.add(
        "A",
        Placement::new(0, 0),
        Sender {
            issued: 0,
            free: true,
        },
    );
    let b = sim.add("B", Placement::new(1, 0), Receiver::default());
    sim.connect(a, 0, b, 0, Link::new(7))?;
    sim.connect(b, 0, a, 0, Link::new(7))?;
    sim.inject(a, 0, 0, Msg::Start)?;
    Ok(sim)
}
fn run(partition: Partition, workers: usize) -> Result<Report<Msg>, Error> {
    build()?.run(Options {
        partition,
        workers,
        trace: true,
        ..Default::default()
    })
}

fn main() -> Result<(), Error> {
    let reference = run(Partition::Single, 1)?;
    for (mode, n) in [
        (Partition::Chip, 1),
        (Partition::Chip, 2),
        (Partition::Core, 2),
    ] {
        let r = run(mode, n)?;
        assert_eq!(reference.trace, r.trace);
        println!(
            "{mode:?}  {} 个线程  窗口 {:?}  跨域 {} 条，逐事件一致",
            r.plan.workers, r.plan.window, r.cross_events
        );
    }
    for e in &reference.trace {
        println!(
            "第 {:2} 拍  {} 收到 {:?}",
            e.at, reference.plan.names[e.dst], e.payload
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use Msg::*;

    #[test]
    fn s06_one_slot_two_packets() {
        let base = run(Partition::Single, 1).unwrap();
        assert_eq!(
            base.trace
                .iter()
                .map(|e| (e.at, e.payload))
                .collect::<Vec<_>>(),
            [
                (0, Start),
                (7, Data(1)),
                (10, Release(1)),
                (17, Credit(1)),
                (24, Data(2)),
                (27, Release(2)),
                (34, Credit(2))
            ]
        );
        for w in [1, 2, 4] {
            let report = run(Partition::Chip, w).unwrap();
            assert_eq!(report.trace, base.trace);
            assert_eq!(report.plan.window, Some(7));
            assert_eq!(report.cross_events, 4);
        }
    }

    #[test]
    fn s06_spurious_credit_is_rejected() {
        let mut sim = build().unwrap();
        sim.inject(0, 0, 17, Credit(1)).unwrap();
        let err = sim
            .run(Options {
                workers: 2,
                ..Default::default()
            })
            .unwrap_err();
        assert!(err.to_string().contains("unexpected Credit(1)"));
    }

    #[test]
    fn s06_missing_credit_is_reported_on_drain() {
        let mut sim = Simulation::new();
        sim.add(
            "stuck",
            Placement::new(0, 0),
            Sender {
                issued: 1,
                free: false,
            },
        );
        let err = sim.run(Options::default()).unwrap_err();
        assert!(err.to_string().contains("waiting for credit"));
    }
}
