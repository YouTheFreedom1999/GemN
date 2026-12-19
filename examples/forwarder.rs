//! One local FIFO, one finite link. Each run creates fresh model state.
use gemn::{
    Context, Error, Event, Link, Model, Options, Partition, Placement, Setup, Simulation,
    components::Fifo,
};

struct Tx(Fifo<u32>);

impl Model<u32> for Tx {
    fn setup(&self, s: &mut Setup) {
        s.clock(1);
        s.watch_link(0);
    }

    fn tick(&mut self, ctx: &mut Context<u32>, batch: &[Event<u32>]) -> Result<(), Error> {
        for e in batch {
            self.0.push(e.payload)?;
        }
        if let Some(&id) = self.0.front()
            && ctx.try_send_bytes(0, 8, id)?.is_ok()
        {
            self.0.pop();
        }
        Ok(())
    }

    fn finish(&self) -> Result<(), Error> {
        if !self.0.is_empty() {
            return Err(Error::Model("unserved FIFO".into()));
        }
        Ok(())
    }
}

struct Rx;

impl Model<u32> for Rx {
    fn on_event(&mut self, ctx: &mut Context<u32>, batch: &[Event<u32>]) -> Result<(), Error> {
        assert_eq!(batch.len(), 1);
        assert!(matches!((ctx.now(), batch[0].payload), (9, 10) | (11, 20)));
        Ok(())
    }
}

fn run(partition: Partition, workers: usize) -> Result<Vec<Event<u32>>, Error> {
    let mut sim = Simulation::new();
    let a = sim.add("c0.tx", Placement::new(0, 0), Tx(Fifo::new(2)?));
    let b = sim.add("c1.rx", Placement::new(1, 0), Rx);
    sim.connect(a, 0, b, 0, Link::limited(7, 4))?;
    sim.inject(a, 0, 0, 10)?;
    sim.inject(a, 0, 1, 20)?;
    let r = sim.run(Options {
        partition,
        workers,
        trace: true,
        ..Default::default()
    })?;
    let output: Vec<_> = r
        .trace
        .iter()
        .filter(|e| e.dst == b)
        .map(|e| (e.at, e.payload))
        .collect();
    assert_eq!(output, [(9, 10), (11, 20)]);
    assert_eq!(r.last_tick, 11);
    Ok(r.trace)
}

fn main() -> Result<(), Error> {
    let reference = run(Partition::Single, 1)?;
    for n in [1, 2] {
        assert_eq!(run(Partition::Chip, n)?, reference);
    }
    println!("Packet 10 at 9, packet 20 at 11. All three traces match.");
    Ok(())
}

#[test]
fn no_hidden_buffer_or_lost_wakeup() -> Result<(), Error> {
    main()
}
