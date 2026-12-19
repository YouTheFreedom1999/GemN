//! cargo run --features config --example topology
use gemn::{Context, Error, Event, Model, Options, Simulation, config::Topology};

const EXAMPLE: &str = include_str!("topology.toml");
struct Source;
struct Sink;

impl Model<u32> for Source {
    fn on_event(&mut self, ctx: &mut Context<u32>, batch: &[Event<u32>]) -> Result<(), Error> {
        for e in batch {
            ctx.send_bytes(0, 8, e.payload)?;
        }
        Ok(())
    }
}
impl Model<u32> for Sink {
    fn on_event(&mut self, _: &mut Context<u32>, _: &[Event<u32>]) -> Result<(), Error> {
        Ok(())
    }
}

fn make(input: &str) -> Result<Simulation<u32>, Error> {
    let cfg = Topology::parse(input)?;
    let mut sim = cfg.build(|n| match n.kind.as_str() {
        "source" => Ok(Box::new(Source)),
        "sink" => Ok(Box::new(Sink)),
        kind => Err(Error::Invalid(format!("unknown node type {kind}"))),
    })?;
    sim.inject(cfg.id("cpu")?, 0, 0, 42)?;
    Ok(sim)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let text = match std::env::args().nth(1) {
        Some(path) => std::fs::read_to_string(path)?,
        None => EXAMPLE.to_owned(),
    };
    let sim = make(&text)?;
    let opts = Options {
        trace: true,
        workers: 2,
        ..Default::default()
    };
    println!("{:#?}", sim.plan(&opts)?);
    for e in sim.run(opts)?.trace {
        println!("{e:?}")
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn toml_wiring_obeys_serialization_and_propagation() {
        let r = make(EXAMPLE)
            .unwrap()
            .run(Options {
                trace: true,
                workers: 2,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(r.plan.window, Some(8));
        assert_eq!((r.events, r.last_tick, r.cross_events), (2, 9, 1));
        assert_eq!(r.trace[1].payload, 42);
    }

    #[test]
    fn reject_invalid_topologies() {
        for (a, b) in [
            ("out = 0", "out = 65536"),
            ("chip = 1", "chip = -1"),
            ("latency = 7", "latencyy = 7"),
            ("bytes_per_tick = 4", "bytes_per_tick = 0"),
            ("to = \"memory\"", "to = \"absent\""),
            ("name = \"memory\"", "name = \"cpu\""),
            ("kind = \"sink\"", "kind = \"other\""),
        ] {
            assert!(make(&EXAMPLE.replace(a, b)).is_err(), "{b}");
        }
    }
}
