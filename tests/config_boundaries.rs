//! Independent routing oracle and failure cases for the two assembly front ends.
use gemn::{
    Context, Error, Event, Mapper, Model, Options, Partition, Placement, Profile, Tick,
    assembly::{LinkSpec, NodeSpec, System},
};

struct Relay;
impl Model<u16> for Relay {
    fn on_event(&mut self, ctx: &mut Context<u16>, batch: &[Event<u16>]) -> Result<(), Error> {
        for e in batch {
            if e.payload > 0 {
                ctx.send(u16::MAX, e.payload - 1)?;
            }
        }
        Ok(())
    }
}

fn chain() -> System {
    let mut s = System::default();
    for chip in 0..4 {
        s.nodes.push(NodeSpec::new(
            format!("c{chip}.cpu"),
            "Cpu",
            Placement::new(chip, 0),
        ));
        if chip > 0 {
            s.links.push(LinkSpec {
                from: format!("c{}.cpu", chip - 1),
                to: format!("c{chip}.cpu"),
                out: u16::MAX,
                input: u16::MAX,
                latency: u64::from(chip == 3),
                bytes_per_tick: (chip == 2).then_some(2),
            });
        }
    }
    s
}

#[test]
fn invalid_rust_graph_is_rejected_before_any_factory_side_effect() {
    let bad: [fn(&mut System); 8] = [
        |s| s.nodes[1].kind = " ".into(),
        |s| s.nodes[0].name = "c..cpu".into(),
        |s| s.nodes.push(s.nodes[0].clone()),
        |s| s.links[1].from = "unknown".into(),
        |s| s.links[1].to = "unknown".into(),
        |s| s.links[1].bytes_per_tick = Some(0),
        |s| s.links[1].latency = Tick::MAX,
        |s| s.links.push(s.links[0].clone()),
    ];
    for (i, mutation) in bad.into_iter().enumerate() {
        let mut s = chain();
        mutation(&mut s);
        let err = s.build::<u16>(|_| panic!("constructed a model for bad case {i}"));
        assert!(err.is_err(), "case {i}");
    }
}

#[test]
fn manual_mapping_uses_merged_domains_and_preserves_finite_zero_latency_edges() {
    let s = chain();
    let build = || {
        let mut sim = s.build(|_| Ok(Box::new(Relay))).unwrap();
        sim.inject(0, 0, 0, 3).unwrap();
        sim
    };
    let mut opts = Options {
        partition: Partition::Core,
        workers: 9,
        trace: true,
        mapper: Mapper::Manual(vec![2, 1, 0, 1]),
        ..Default::default()
    };
    assert!(build().plan(&opts).is_err());
    opts.mapper = Mapper::Manual(vec![2, 1, 0]);
    let r = build().run(opts).unwrap();
    assert_eq!(r.plan.domains, [0, 0, 1, 2]);
    assert_eq!(r.plan.merges, [(0, u16::MAX, 1, u16::MAX)]);
    assert_eq!(r.plan.assignment, [2, 1, 0]);
    assert_eq!(r.plan.window, Some(1));
    assert_eq!(r.plan.workers, 3);
    let seen: Vec<_> = r
        .trace
        .iter()
        .map(|e| (e.at, e.round, e.dst, e.input, e.payload))
        .collect();
    assert_eq!(
        seen,
        [
            (0, 0, 0, 0, 3),
            (0, 1, 1, u16::MAX, 2),
            (1, 0, 2, u16::MAX, 1),
            (2, 0, 3, u16::MAX, 0)
        ]
    );
}

#[test]
fn large_weights_and_idle_domains_keep_a_valid_reproducible_mapping() {
    let s = chain();
    let sim = s.build(|_| Ok(Box::new(Relay))).unwrap();
    let mut profile = Profile::default();
    for n in &s.nodes {
        profile.work.insert(n.name.clone(), u64::MAX);
    }
    for e in &s.links {
        profile.traffic.insert((e.from.clone(), e.out), u64::MAX);
    }
    let mut opts = Options {
        workers: 2,
        profile,
        ..Default::default()
    };
    for w in [u64::MAX, 0] {
        opts.profile.work.values_mut().for_each(|v| *v = w);
        let p = sim.plan(&opts).unwrap();
        assert_eq!(p, sim.plan(&opts).unwrap());
        assert!(p.assignment.contains(&0) && p.assignment.contains(&1));
    }
    opts.profile.work.insert("removed.core".into(), 0);
    assert!(sim.plan(&opts).is_err());
}

#[cfg(feature = "config")]
mod toml {
    use super::*;

    const ONE: &str = r#"
        [grid]
        chips=1
        cores=1
        [[nodes]]
        name="c{chip}"
        kind="Router"
        [[links]]
        from="c{chip}"
        to="c{chip}"
        out=0
        input=1
        latency=2
    "#;
    const OVERRIDE: &str = r#"
        [[links]]
        from="c0"
        to="c0"
        out=0
        input=4
        latency=5
        replace=true
    "#;

    #[test]
    fn reject_duplicate_override_instead_of_silently_using_the_last_entry() {
        let text = format!(
            "{ONE}{OVERRIDE}{}",
            OVERRIDE.replace("latency=5", "latency=6")
        );
        let err = System::parse(&text).unwrap_err().to_string();
        assert!(err.contains("c0:0"), "{err}");
    }

    #[test]
    fn a_replacement_does_not_hide_an_invalid_template() {
        let text = format!("{ONE}{OVERRIDE}");
        for bad in [
            text.replace("to=\"c{chip}\"", "to=\"absent{chip}\""),
            text.replace("latency=2", "latency=2\nbytes_per_tick=0"),
        ] {
            assert!(System::parse(&bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn isolated_mesh_validates_endpoints_even_without_generated_edges() {
        let text = format!("{ONE}topology='mesh'\ncolumns=1");
        let s = System::parse(&text).unwrap();
        assert_eq!((s.nodes.len(), s.links.len()), (1, 0));
        for bad in [
            text.replace("to=\"c{chip}\"", "to=\"absent{chip}\""),
            text.replace("from=\"c{chip}\"", "from=\"absent{chip}\""),
            format!("{text}\nbytes_per_tick=0"),
        ] {
            assert!(System::parse(&bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn two_distinct_overrides_keep_ports_and_times_in_all_run_modes() {
        let template = ONE
            .replace("chips=1", "chips=4")
            .replace("out=0", "out=65535");
        let a = OVERRIDE
            .replace("out=0", "out=65535")
            .replace("to=\"c0\"", "to=\"c2\"");
        let b = a
            .replace("from=\"c0\"", "from=\"c2\"")
            .replace("to=\"c2\"", "to=\"c1\"")
            .replace("latency=5", "latency=3");
        let text = format!("{template}topology='ring'\n{a}{b}");
        let s = System::parse_with_limit(&text, 10).unwrap();
        assert!(System::parse_with_limit(&text, 9).is_err());
        assert_eq!(s.links.len(), 4);
        let mut reference = None;
        for settings in [
            "partition='single'",
            "partition='chip'\nmapper='round_robin'\nsynchronizer='global'\ntransport='central'",
            "depth=1\nassignment=[0,1,0,1]",
            "partition='core'\ngroups=[['c0','c1']]",
        ] {
            let opts = Options::from_toml(&format!("workers=2\ntrace=true\n{settings}")).unwrap();
            let mut sim = s.build(|_| Ok(Box::new(Relay))).unwrap();
            sim.inject(0, 0, 0, 3).unwrap();
            let r = sim.run(opts).unwrap();
            let seen: Vec<_> = r.trace.iter().map(|e| (e.dst, e.input, e.at)).collect();
            assert_eq!(
                seen,
                [(0, 0, 0), (2, 4, 5), (1, 4, 8), (2, 1, 10)],
                "{settings}"
            );
            assert_eq!(reference.get_or_insert_with(|| r.trace.clone()), &r.trace);
        }
    }

    #[test]
    fn rectangular_mesh_pairs_each_neighbor_once_at_the_same_core_index() {
        use std::collections::BTreeSet;
        for rows in 1..=3 {
            for cols in 1..=4 {
                let template = ONE
                    .replace("chips=1", &format!("chips={}", rows * cols))
                    .replace("cores=1", "cores=3")
                    .replace("c{chip}", "c{chip}.r{core}")
                    .replace("out=0", "out=11")
                    .replace("input=1", "input=17");
                let s =
                    System::parse(&format!("{template}topology='mesh'\ncolumns={cols}")).unwrap();
                let mut expected = BTreeSet::new();
                // Derive links by coordinate differences, independent of template expansion.
                for i in 0..rows * cols {
                    for j in 0..rows * cols {
                        let (dx, dy) = (j % cols - i % cols, j / cols - i / cols);
                        let offset = match (dx, dy) {
                            (1, 0) => 0,
                            (-1, 0) => 1,
                            (0, 1) => 2,
                            (0, -1) => 3,
                            _ => continue,
                        };
                        for core in 0..3 {
                            expected.insert((
                                format!("c{i}.r{core}"),
                                11 + offset,
                                format!("c{j}.r{core}"),
                                17 + (offset ^ 1),
                            ));
                        }
                    }
                }
                let actual: BTreeSet<_> = s
                    .links
                    .iter()
                    .map(|e| (e.from.clone(), e.out, e.to.clone(), e.input))
                    .collect();
                assert_eq!(actual.len(), s.links.len());
                assert_eq!(actual, expected, "{rows}x{cols}");
            }
        }
    }

    #[test]
    fn invalid_placeholders_dimensions_and_profiles_never_fall_back_to_defaults() {
        for bad in [
            ONE.replace("chips=1", "chips=0"),
            ONE.replace("cores=1", "cores=0"),
            ONE.replace("kind=", "chip=0\nkind="),
            ONE.replace("c{chip}", "c{core}")
                .replace("kind=", "core=0\nkind="),
            ONE.replace("c{chip}", "c{{chip}}"),
            format!("{ONE}topology='pair'\ncolumns=1"),
            format!("{ONE}topology='mesh'\ncolumns=0"),
            format!("{ONE}topology='ring'").replace("to=\"c{chip}\"", "to=\"c0\""),
            format!("{ONE}replace=true"),
            format!("{ONE}[[wires]]\nfrom='c0'\nto='bad'\nout=0\ninput=1"),
        ] {
            assert!(System::parse(&bad).is_err(), "{bad}");
        }
        let p = "[[traffic]]\nfrom='芯片0.核'\nout=65535\ncount=42\n";
        assert!(Profile::from_toml(&format!("{p}{p}")).is_err());
        let settings = format!("[work]\n'芯片0.核'=0\n{p}");
        let profile = Profile::from_toml(&settings).unwrap();
        assert_eq!(
            Profile::from_toml(&profile.to_toml().unwrap()).unwrap(),
            profile
        );
    }
}
