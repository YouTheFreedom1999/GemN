//! A two-register pipeline and two timers. One local cycle = two ticks.
use gemn::{Context, Error, Event, Model, Options, Placement, Reg, Setup, Simulation, registers};

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
enum Msg {
    Check,
    Done,
    Timeout,
}

struct Pipe {
    a: Reg<u32>,
    b: Reg<u32>,
    edges: Vec<u64>,
}

impl Model<Msg> for Pipe {
    registers!(a, b);
    fn setup(&self, s: &mut Setup) {
        s.clock(2);
        s.start();
    }

    fn tick(&mut self, ctx: &mut Context<Msg>, batch: &[Event<Msg>]) -> Result<(), Error> {
        self.edges.push(ctx.now());
        match ctx.now() {
            0 => {
                self.a.write(9);
                self.b.write(self.a.read()); // sees 3 until commit
                ctx.keep_active()?;
                ctx.at(2, Msg::Check)?; // same edge as keep_active
                ctx.after_cycles(3, Msg::Done)?;
                ctx.at(100, Msg::Timeout)?;
            }
            2 => {
                assert_eq!((self.a.read(), self.b.read()), (9, 3));
                assert_eq!(batch[0].payload, Msg::Check);
            }
            6 => assert_eq!(batch[0].payload, Msg::Done),
            100 => assert_eq!(batch[0].payload, Msg::Timeout),
            edge => panic!("unexpected edge {edge}"),
        }
        Ok(())
    }
    fn finish(&self) -> Result<(), Error> {
        assert_eq!(self.edges, [0, 2, 6, 100]);
        Ok(())
    }
}

fn main() -> Result<(), Error> {
    let mut sim = Simulation::new();
    sim.add(
        "pipe",
        Placement::new(0, 0),
        Pipe {
            a: Reg::new(3),
            b: Reg::new(0),
            edges: vec![],
        },
    );
    let r = sim.run(Options {
        trace: true,
        ..Default::default()
    })?;
    println!(
        "0 拍启动，2 拍读到 A=9、B=3。共执行 {} 次 tick。",
        r.stats[0].ticks
    );
    for event in r.trace {
        println!("{} {:?}", event.at, event.payload)
    }
    Ok(())
}
#[test]
fn clock_controls_timers_and_coalesces_wakeups() {
    main().unwrap()
}
