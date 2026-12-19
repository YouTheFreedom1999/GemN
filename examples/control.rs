//! Run with --features trace,rpc. Only JSON-RPC responses go to stdout.
use gemn::{Context, Error, Event, GemModel, Link, Model, Options, Placement, Simulation, rpc};

gemn::trace_define! { Counted { count:u64, tick:u64 } }

#[derive(GemModel)]
struct Counter {
    count: u64,
    forward: bool,
}
impl Model<u8> for Counter {
    gemn::schema!();
    fn on_event(&mut self, ctx: &mut Context<u8>, batch: &[Event<u8>]) -> Result<(), Error> {
        for e in batch {
            self.count += 1;
            gemn::trace!(
                ctx,
                Counted {
                    count: self.count,
                    tick: ctx.now()
                }
            )?;
            if self.forward {
                ctx.send(0, e.payload)?;
            }
        }
        Ok(())
    }
}
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut sim = Simulation::new();
    let src = sim.add(
        "chip0.src",
        Placement::new(0, 0),
        Counter {
            count: 0,
            forward: true,
        },
    );
    let dst = sim.add(
        "chip1.dst",
        Placement::new(1, 0),
        Counter {
            count: 0,
            forward: false,
        },
    );
    sim.connect(src, 0, dst, 0, Link::new(3))?;
    sim.inject(src, 0, 0, 7)?;
    sim.inject(src, 0, 4, 8)?;
    let mut s = sim.start(Options {
        workers: 2,
        ..Default::default()
    })?;
    rpc::serve(
        &mut s,
        rpc::Access::Control,
        std::io::stdin().lock(),
        std::io::stdout().lock(),
    )?;
    s.close_trace()?;
    Ok(())
}
