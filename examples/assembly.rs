//! cargo run --features config --example assembly
//! Optional arguments: run-options TOML, then hardware TOML.
use gemn::{
    Context, Error, Event, Model, Options, Partition, Port, Profile, Report, assembly::System,
};
use std::collections::BTreeMap;

const TILES: &str = r#"
[[nodes]]
name = "chip{chip}.tile{core}.cpu"
kind = "Core"

[[nodes]]
name = "chip{chip}.tile{core}.router"
kind = "Router"

[[links]]
from = "chip{chip}.tile{core}.cpu"
out = 0
to = "chip{chip}.tile{core}.router"
input = 0
latency = 1

[[links]]
from = "chip{chip}.tile{core}.router"
out = 1
to = "chip{chip}.tile{core}.router"
input = 1
latency = 7
"#;

#[derive(Debug, PartialEq)]
enum Msg {
    Start,
    Forward,
    Delivered,
}

struct Probe {
    ports: Vec<Port>,
}

impl Model<Msg> for Probe {
    fn on_event(&mut self, ctx: &mut Context<Msg>, batch: &[Event<Msg>]) -> Result<(), Error> {
        for e in batch {
            match e.payload {
                Msg::Start => ctx.send(0, Msg::Forward)?,
                Msg::Forward => {
                    for &out in &self.ports {
                        ctx.send(out, Msg::Delivered)?
                    }
                }
                Msg::Delivered => {}
            }
        }
        Ok(())
    }
}

fn run(system: &System, options: Options) -> Result<Report<Msg>, Error> {
    let mut ports = BTreeMap::<&str, Vec<Port>>::new();
    for link in &system.links {
        ports.entry(&link.from).or_default().push(link.out);
    }
    let mut sim = system.build(|n| {
        Ok(Box::new(Probe {
            ports: ports.remove(n.name.as_str()).unwrap_or_default(),
        }))
    })?;
    for (id, n) in system.nodes.iter().enumerate() {
        if n.kind == "Core" {
            sim.inject(id, 0, 0, Msg::Start)?;
        }
    }
    sim.run(options)
}

fn compare(system: &System, options: Options) -> Result<Report<Msg>, Error> {
    let base = run(
        system,
        Options {
            partition: Partition::Single,
            trace: true,
            ..Default::default()
        },
    )?;
    let r = run(
        system,
        Options {
            trace: true,
            profile: Profile::from_trace(&base)?,
            ..options
        },
    )?;
    assert_eq!(r.trace, base.trace);
    assert_eq!(r.last_tick, base.last_tick);
    let count = |kind| system.nodes.iter().filter(|n| n.kind == kind).count();
    let chips = system
        .nodes
        .iter()
        .map(|n| n.chip)
        .collect::<std::collections::BTreeSet<_>>()
        .len();
    println!(
        "{} 片，{} 个核，{} 个 Router，{} 个域，{} 个工作线程，{} 条事件与单域一致",
        chips,
        count("Core"),
        count("Router"),
        r.plan.assignment.len(),
        r.plan.workers,
        r.events
    );
    Ok(r)
}

fn demos(options: Options) -> Result<(), Error> {
    for (chips, pattern, edges) in [
        (48, "topology='ring'", 48),
        (64, "topology='mesh'\ncolumns=8", 224),
    ] {
        // Each layer of equally indexed routers is its own ring or mesh.
        let toml = format!("[grid]\nchips={chips}\ncores=10\n{TILES}\n{pattern}");
        let system = System::parse(&toml)?;
        assert_eq!(system.nodes.len(), chips * 10 * 2);
        assert_eq!(system.links.len(), (chips + edges) * 10);

        let r = compare(&system, options.clone())?;
        assert_eq!(r.last_tick, 8);
        assert_eq!(r.events, ((2 * chips + edges) * 10) as u64);
    }
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let settings = match args.next() {
        Some(path) => std::fs::read_to_string(path)?,
        None => "workers=4\ndepth=2".into(),
    };
    let options = Options::from_toml(&settings)?;
    if let Some(path) = args.next() {
        let system = System::parse(&std::fs::read_to_string(path)?)?;
        compare(&system, options)?;
    } else {
        demos(options)?;
    }
    Ok(())
}

#[test]
fn both_topologies_match_serial() {
    demos(Options::from_toml("workers=4\ndepth=2").unwrap()).unwrap();
}
