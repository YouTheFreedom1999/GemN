//! A full one-entry FIFO can replace its head on the same edge as a pop.
//! Forward VALID/DATA and reverse READY have no combinational cycle.
use gemn::{
    Context, Error, Event, Model, Options, Partition, Pins, Placement, Port, Reg, Setup,
    Simulation, registers,
};
const VALID: Port = 0;
const DATA: Port = 1;
const READY: Port = 2;

struct Producer {
    valid: Reg<bool>,
}
impl Model<()> for Producer {
    registers!(valid);
    fn setup(&self, s: &mut Setup) {
        s.clock(1);
        s.output(VALID, &[]);
        s.output(DATA, &[]);
        s.sensitive(READY);
    }
    fn comb(&self, out: Port, _: &Pins<'_>, _: &[Event<()>]) -> Result<u64, Error> {
        Ok(if out == VALID {
            u64::from(self.valid.read())
        } else {
            42
        })
    }
    fn tick(&mut self, ctx: &mut Context<()>, _: &[Event<()>]) -> Result<(), Error> {
        if self.valid.read() && ctx.pin(READY)? != 0 {
            assert_eq!(ctx.now(), 10);
            self.valid.write(false);
        }
        Ok(())
    }
    fn finish(&self) -> Result<(), Error> {
        assert!(!self.valid.read());
        Ok(())
    }
}

struct Consumer {
    slot: Reg<Option<u64>>,
}
impl Model<()> for Consumer {
    registers!(slot);
    fn setup(&self, s: &mut Setup) {
        s.clock(1);
        s.output(READY, &[]);
        s.sensitive(VALID);
    }
    fn comb(&self, _: Port, _: &Pins<'_>, pop: &[Event<()>]) -> Result<u64, Error> {
        Ok(u64::from(self.slot.read().is_none() || !pop.is_empty()))
    }
    fn tick(&mut self, ctx: &mut Context<()>, pop: &[Event<()>]) -> Result<(), Error> {
        let can_accept = self.slot.read().is_none() || !pop.is_empty();
        if !pop.is_empty() {
            assert_eq!(self.slot.read(), Some(7));
            self.slot.write(None);
        }
        if can_accept && ctx.pin(VALID)? != 0 {
            assert_eq!(ctx.now(), 10);
            self.slot.write(Some(ctx.pin(DATA)?));
        }
        Ok(())
    }
    fn finish(&self) -> Result<(), Error> {
        assert_eq!(self.slot.read(), Some(42));
        Ok(())
    }
}

fn run(reverse: bool) -> Result<(), Error> {
    let mut sim = Simulation::new();
    let tx = |sim: &mut Simulation<()>| {
        sim.add(
            "tx",
            Placement::new(0, 0),
            Producer {
                valid: Reg::new(true),
            },
        )
    };
    let rx = |sim: &mut Simulation<()>| {
        sim.add(
            "rx",
            Placement::new(1, 0),
            Consumer {
                slot: Reg::new(Some(7)),
            },
        )
    };
    let (a, b) = if reverse {
        let b = rx(&mut sim);
        (tx(&mut sim), b)
    } else {
        (tx(&mut sim), rx(&mut sim))
    };
    sim.wire(a, VALID, b, VALID)?;
    sim.wire(a, DATA, b, DATA)?;
    sim.wire(b, READY, a, READY)?;
    sim.inject(b, 0, 10, ())?;
    let r = sim.run(Options {
        partition: Partition::Chip,
        workers: 2,
        ..Default::default()
    })?;
    assert_eq!(r.plan.domains[a], r.plan.domains[b]);
    println!("第 10 拍 FIFO 取出 7、接收 42，两个模块因组合依赖同域。");
    Ok(())
}
fn main() -> Result<(), Error> {
    run(false)
}
#[test]
fn full_fifo_can_pop_and_push_in_either_registration_order() {
    run(false).unwrap();
    run(true).unwrap();
}
