use gemn::{
    Context, Error, Event, Link, Mapper, Model, Options, Partition, Placement, Profile, Simulation,
};

struct Relay;
impl Model<u8> for Relay {
    fn on_event(&mut self, ctx: &mut Context<u8>, batch: &[Event<u8>]) -> Result<(), Error> {
        for e in batch {
            if e.payload > 0 {
                ctx.send(0, e.payload - 1)?
            }
        }
        Ok(())
    }
}

fn options() -> Options {
    Options {
        workers: 2,
        partition: Partition::Core,
        trace: true,
        ..Default::default()
    }
}

fn ring() -> Simulation<u8> {
    let mut sim = Simulation::new();
    for i in 0..4 {
        sim.add(format!("n{i}"), Placement::new(i / 2, i % 2), Relay);
    }
    for i in 0..4 {
        sim.connect(i, 0, (i + 1) % 4, 0, Link::new(3)).unwrap();
        sim.inject(i, 0, 0, 4).unwrap();
    }
    sim
}

#[test]
fn mappings_keep_trace_and_profile_can_be_reused() {
    let base = ring()
        .run(Options {
            partition: Partition::Single,
            ..options()
        })
        .unwrap();
    let profile = Profile::from_trace(&base).unwrap();
    assert_eq!(profile.work["n0"], 5);
    assert_eq!(profile.traffic[&("n0".into(), 0)], 4);
    for (mapper, expected) in [
        (Mapper::RoundRobin, vec![0, 1, 0, 1]),
        (Mapper::Balanced, vec![0, 0, 1, 1]),
        (Mapper::Manual(vec![1, 0, 0, 1]), vec![1, 0, 0, 1]),
    ] {
        let r = ring()
            .run(Options {
                mapper,
                profile: profile.clone(),
                ..options()
            })
            .unwrap();
        assert_eq!(r.plan.assignment, expected);
        assert_eq!(r.trace, base.trace);
        assert_eq!(r.last_tick, 12);
    }
    assert!(Profile::from_trace(&ring().run(Options::default()).unwrap()).is_err());
    #[cfg(feature = "config")]
    assert_eq!(
        Profile::from_toml(&profile.to_toml().unwrap()).unwrap(),
        profile
    );
}

#[test]
fn mapper_metrics_for_uniform_and_hot_loads() {
    for hot in [false, true] {
        let setup = || {
            let mut s = ring();
            for t in 1..=256 {
                for id in 0..4 {
                    s.inject(id, 0, t, 1).unwrap();
                    // Keep the same edge traffic but add local work at n0, n2.
                    if hot && id % 2 == 0 {
                        for _ in 0..4 {
                            s.inject(id, 0, t, 0).unwrap();
                        }
                    }
                }
            }
            s
        };
        let base = setup()
            .run(Options {
                partition: Partition::Single,
                ..options()
            })
            .unwrap();
        for mapper in [
            Mapper::RoundRobin,
            Mapper::Balanced,
            Mapper::Manual(vec![1, 0, 0, 1]),
        ] {
            let opts = Options {
                mapper: mapper.clone(),
                profile: Profile::from_trace(&base).unwrap(),
                ..options()
            };
            let sim = setup();
            let start = std::time::Instant::now();
            let r = sim.run(opts).unwrap();
            let elapsed = start.elapsed();
            assert_eq!(r.trace, base.trace);
            assert_eq!(r.last_tick, base.last_tick);
            let busiest = r.stats.iter().map(|s| s.active).max().unwrap();
            let worker = |i: usize| r.plan.assignment[r.plan.domains[i]];
            let sent = r
                .trace
                .iter()
                .filter(|e| e.src.is_some_and(|src| worker(src) != worker(e.dst)))
                .count();
            // 4 links × (256 one-hop sends + 4 sends from ring's initial packets).
            assert_eq!(
                sent,
                if mapper == Mapper::RoundRobin {
                    1040
                } else {
                    520
                }
            );
            println!(
                "hot={hot} {mapper:?} busiest={busiest:?} cross_worker={sent} elapsed={elapsed:?}"
            );
        }
    }
}

#[test]
fn balanced_mapping_accounts_for_hot_nodes_and_hot_edges() {
    let mut opts = options();
    opts.profile.work.insert("n0".into(), 10);
    opts.profile.work.insert("n2".into(), 10);
    let map = ring().plan(&opts).unwrap().assignment;
    assert_ne!(map[0], map[2]); // round robin would put both on worker 0
    assert_ne!(map[1], map[3]);

    let mut sim = Simulation::new();
    for i in 0..4 {
        sim.add(format!("n{i}"), Placement::new(0, i), Relay);
    }
    for i in 0..2 {
        sim.connect(i, 0, 2, 0, Link::new(3)).unwrap()
    }
    for hot in [0, 1] {
        let mut opts = options();
        opts.profile.traffic.insert((format!("n{hot}"), 0), 25);
        let m = sim.plan(&opts).unwrap().assignment;
        assert_eq!(m[hot], m[2]);
        assert_ne!(m[0], m[1]);
    }
}

#[test]
fn invalid_maps_and_selectors_fail_before_execution() {
    for mapper in [Mapper::Manual(vec![0]), Mapper::Manual(vec![0, 1, 0, 2])] {
        assert!(
            ring()
                .plan(&Options {
                    mapper,
                    ..options()
                })
                .is_err()
        );
    }
    for groups in [
        vec![vec!["unknown".into()]],
        vec![vec![]],
        vec![vec!["n0".into()], vec!["n0".into()]],
    ] {
        assert!(
            ring()
                .plan(&Options {
                    groups,
                    ..options()
                })
                .is_err()
        );
    }
    let mut opts = options();
    opts.profile.traffic.insert(("n2".into(), 42), 95);
    assert!(ring().plan(&opts).is_err());
    assert!(
        ring()
            .plan(&Options {
                partition: Partition::Depth(0),
                ..options()
            })
            .is_err()
    );
}

#[test]
fn regrouping_subtrees_does_not_duplicate_shared_memory() {
    struct Memory(usize);
    impl Model<u8> for Memory {
        fn on_event(&mut self, _: &mut Context<u8>, batch: &[Event<u8>]) -> Result<(), Error> {
            self.0 += batch.len();
            Ok(())
        }
        fn finish(&self) -> Result<(), Error> {
            assert_eq!(self.0, 2);
            Ok(())
        }
    }
    let run = |partition, groups| {
        let mut s = Simulation::new();
        let mem = s.add("board.chip.ram", Placement::new(0, 2), Memory(0));
        for i in [1, 10] {
            let p = Placement::new(0, i);
            let c = s.add(format!("board.chip.tile{i}.core"), p, Relay);
            let r = s.add(format!("board.chip.tile{i}.router"), p, Relay);
            s.connect(c, 0, r, 0, Link::new(1)).unwrap();
            s.connect(r, 0, mem, 0, Link::new(1)).unwrap();
            s.inject(c, 0, 0, 2).unwrap();
        }
        s.run(Options {
            partition,
            groups,
            ..options()
        })
        .unwrap()
    };
    let base = run(Partition::Chip, vec![]);
    let tiles = run(Partition::Depth(3), vec![]);
    assert_eq!(tiles.plan.domains, [0, 1, 1, 2, 2]);
    let paired = run(
        Partition::Depth(4),
        vec![vec![
            "board.chip.tile1".into(),
            "board.chip.tile10.router".into(),
        ]],
    );
    assert_eq!(paired.plan.domains, [0, 1, 1, 2, 1]);
    assert_eq!(tiles.trace, base.trace);
    assert_eq!(paired.trace, base.trace);
}

#[test]
fn zero_delay_cannot_be_split_by_custom_groups() {
    let mut s = ring();
    s.connect(0, 1, 2, 0, Link::new(0)).unwrap();
    let mut opts = Options {
        groups: vec![vec!["n0".into()]],
        ..options()
    };
    let p = s.plan(&opts).unwrap();
    assert_eq!(p.domains, [0, 1, 0, 2]);
    assert_eq!(p.groups, [0, 0, 0]);
    opts.strict = true;
    assert!(s.plan(&opts).is_err());
}

#[cfg(feature = "config")]
mod config {
    use super::*;
    use gemn::{
        Synchronizer, Transport,
        assembly::{LinkSpec, NodeSpec, System},
    };
    const PAIR: &str = r#"
        [grid]
        chips=2
        cores=1

        [[nodes]]
        name="chip{chip}.router"
        kind="Router"
        params={depth=8}

        [[links]]
        from="chip{chip}.router"
        out=0
        to="chip{chip}.router"
        input=0
        topology="ring"
        latency=2
    "#;

    #[test]
    fn rust_and_toml_build_identical_models() {
        let mut rust = System::default();
        for chip in 0..2 {
            let name = format!("chip{chip}.router");
            let mut n = NodeSpec::new(&name, "Router", Placement::new(chip, 0));
            n.params.insert("depth".into(), 8);
            rust.nodes.push(n);
            rust.links.push(LinkSpec {
                from: name,
                out: 0,
                to: format!("chip{}.router", 1 - chip),
                input: 0,
                latency: 2,
                bytes_per_tick: None,
            });
        }
        let parsed = System::parse(PAIR).unwrap();
        assert_eq!(parsed, rust);
        let run = |ir: &System| {
            let mut s = ir
                .build(|n| {
                    assert_eq!(n.params["depth"], 8);
                    Ok(Box::new(Relay))
                })
                .unwrap();
            s.inject(ir.id("chip0.router").unwrap(), 0, 0, 3).unwrap();
            s.run(options()).unwrap()
        };
        let a = run(&rust);
        let b = run(&parsed);
        assert_eq!(a.trace, b.trace);
        assert_eq!((a.events, a.last_tick), (4, 6));
    }

    #[test]
    fn overrides_must_select_an_existing_output_explicitly() {
        let duplicate = format!(
            "{PAIR}\n[[links]]\nfrom='chip1.router'\nout=0\nto='chip0.router'\ninput=1\nlatency=15"
        );
        assert!(
            System::parse(&duplicate)
                .unwrap_err()
                .to_string()
                .contains("chip1.router:0")
        );
        let text = format!("{duplicate}\nreplace=true");
        let s = System::parse(&text).unwrap();
        assert_eq!(s.links.len(), 2);
        assert_eq!((s.links[1].input, s.links[1].latency), (1, 15));
        assert!(System::parse(&text.replace("out=0\nto=", "out=3\nto=")).is_err());
        assert!(System::parse_with_limit(PAIR, 3).is_err());
        assert!(System::parse(&PAIR.replace("{chip}", "{typo}")).is_err());
    }

    #[test]
    fn mesh_matches_neighbors_and_opposite_ports() {
        let text = PAIR
            .replace("chips=2", "chips=4")
            .replace("\"ring\"", "\"mesh\"\ncolumns=2");
        let mesh = System::parse(&text).unwrap();
        assert_eq!(mesh.links.len(), 8);
        let dir: Vec<_> = mesh
            .links
            .iter()
            .map(|e| {
                (
                    mesh.id(&e.from).unwrap(),
                    e.out,
                    mesh.id(&e.to).unwrap(),
                    e.input,
                )
            })
            .collect();
        assert_eq!(
            dir,
            [
                (0, 0, 1, 1),
                (0, 2, 2, 3),
                (1, 1, 0, 0),
                (1, 2, 3, 3),
                (2, 0, 3, 1),
                (2, 3, 0, 2),
                (3, 1, 2, 0),
                (3, 3, 1, 2)
            ]
        );
        assert!(System::parse(&text.replace("columns=2", "columns=3")).is_err());
        assert!(System::parse(&text.replace("out=0", "out=65535")).is_err());
    }

    #[test]
    fn runtime_settings_are_separate_from_topology() {
        let opts = Options::from_toml(
            r#"
            workers=2
            depth=1
            groups=[["n0","n2"]]
            assignment=[1,0,1]
            synchronizer="global"
            transport="central"
        "#,
        )
        .unwrap();
        let p = ring().plan(&opts).unwrap();
        assert_eq!(p.domains, [0, 1, 0, 2]);
        assert_eq!(p.assignment, [1, 0, 1]);
        assert_eq!(opts.synchronizer, Synchronizer::Global);
        assert_eq!(opts.transport, Transport::Central);
        for bad in [
            "depth=0",
            "workers=0",
            "worker=4",
            "mapper='manual'",
            "partition='core'\ndepth=3",
            "mapper='balanced'\nassignment=[0]",
        ] {
            assert!(Options::from_toml(bad).is_err(), "{bad}");
        }
    }
}

#[cfg(feature = "config")]
#[test]
fn declared_wires_merge_endpoints_and_sample_on_the_same_edge() {
    use gemn::{Pins, Port, Setup, assembly::System};
    struct Probe {
        driver: bool,
    }
    impl Model<u8> for Probe {
        fn setup(&self, s: &mut Setup) {
            s.clock(1);
            if self.driver {
                s.output(7, &[])
            } else {
                s.sensitive(3)
            }
        }
        fn comb(&self, _: Port, _: &Pins<'_>, _: &[Event<u8>]) -> Result<u64, Error> {
            Ok(42)
        }
        fn tick(&mut self, ctx: &mut Context<u8>, _: &[Event<u8>]) -> Result<(), Error> {
            assert!(!self.driver);
            assert_eq!((ctx.now(), ctx.pin(3)?), (0, 42));
            Ok(())
        }
    }
    let mut system = System::parse(
        r#"
        [grid]
        chips=2
        cores=1
        [[nodes]]
        name="c{chip}.source"
        kind="Source"
        [[nodes]]
        name="c{chip}.sink"
        kind="Sink"
        [[wires]]
        from="c{chip}.source"
        out=7
        to="c{chip}.sink"
        input=3
    "#,
    )
    .unwrap();
    let sim = system
        .build(|n| {
            Ok(Box::new(Probe {
                driver: n.kind == "Source",
            }))
        })
        .unwrap();
    let r = sim
        .run(Options {
            partition: Partition::Depth(2),
            ..options()
        })
        .unwrap();
    assert_eq!(r.plan.domains, [0, 1, 0, 1]);
    assert_eq!(r.plan.merges.len(), 2);
    assert_eq!(r.stats.iter().map(|s| s.ticks).sum::<u64>(), 2);
    system.wires.push(system.wires[0].clone());
    assert!(system.validate().is_err());
}
