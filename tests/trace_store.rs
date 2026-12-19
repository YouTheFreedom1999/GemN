#![cfg(feature = "trace")]
use gemn::{
    Event,
    trace::{EventId, Filter, Overflow, Record, Recorder, TraceConfig, TraceOutput},
};
use std::{fs, path::PathBuf};

struct Temp(PathBuf);
impl Temp {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("gemn-trace-{}-{name}", std::process::id()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn event(at: u64, seq: u64) -> Event<()> {
    Event {
        at,
        seq,
        round: 2,
        src: Some(1),
        dst: 2,
        out: 3,
        input: 4,
        payload: (),
        transaction: None,
    }
}

#[test]
fn preserved_fields_arrival_and_execution_times_are_independent() {
    let e = event(11, 7);
    let send = Record::send(4, &e);
    let recv = Record::delivery(16, &e);
    assert_eq!(send.event, recv.event);
    assert_eq!(send.kind, "send");
    assert_eq!(recv.kind, "delivery");
    assert_eq!((send.now, send.at, recv.at, recv.now), (4, 11, 11, 16));
    assert_eq!(
        (
            send.node, send.dst, recv.node, recv.out, recv.input, recv.round
        ),
        (1, 2, 2, 3, 4, 2)
    );
    let local = Event { dst: 1, ..e };
    assert_eq!(Record::send(4, &local).kind, "timer");
    let id = EventId::from(&local);
    assert_eq!(
        id,
        EventId {
            src: Some(1),
            seq: 7
        }
    );
}

#[test]
fn filters_apply_before_retention_and_stats_count_only_matches() {
    let id = EventId { src: None, seq: 5 };
    let mut cfg = TraceConfig::stats();
    cfg.filter = Filter {
        nodes: vec![5],
        kinds: vec!["grant".into()],
        start: 3,
        end: Some(5),
        fields: vec![("vc".into(), 3)],
        transaction: Some(id),
    };
    let mut recorder = Recorder::new(cfg, 0).unwrap();
    assert!(!recorder.enabled(4, 3, "grant"));
    assert!(!recorder.enabled(5, 3, "busy"));
    assert!(!recorder.enabled(5, 2, "grant"));
    assert!(recorder.enabled(5, 3, "grant"));
    assert!(!recorder.enabled(5, 5, "grant"));
    for t in 0..10 {
        for tx in [None, Some(id)] {
            for vc in [0, 3] {
                let mut r = Record::new(5, t, "grant").field("vc", vc);
                r.transaction = tx;
                recorder.record(r).unwrap();
            }
        }
    }
    let out = recorder.finish().unwrap();
    assert_eq!(out.stats.accepted, 2);
    assert_eq!(out.stats.counts[&(5, "grant".into())], 2);
    assert!(out.records.is_empty());
}

#[test]
fn overflow_and_ring_dump_track_lost_time_even_for_out_of_order_entries() {
    let t = Temp::new("ring");
    for mode in [Overflow::Overwrite, Overflow::Drop, Overflow::Aggregate] {
        let cfg = TraceConfig {
            overflow: mode,
            ..TraceConfig::ring(2)
        };
        let mut recorder = Recorder::new(cfg, 0).unwrap();
        for now in [10, 5, 30, 20] {
            recorder
                .record(Record::state(1, now, "depth", now + 1))
                .unwrap();
        }
        let dump = t.0.join(format!("{mode:?}.gnt"));
        recorder.dump(&dump).unwrap();
        let output = recorder.finish().unwrap();
        let result = output.query(&Filter::default()).unwrap();
        let read = TraceOutput {
            files: vec![dump],
            ..Default::default()
        };
        assert_eq!(result, read.query(&Filter::default()).unwrap());
        assert_eq!(output.stats.accepted, 4);
        if mode == Overflow::Overwrite {
            assert_eq!((output.stats.overwritten, output.stats.dropped), (2, 0));
            assert_eq!(output.stats.loss_range, Some((5, 10)));
            assert_eq!(result[0].now, 20);
        } else {
            assert_eq!((output.stats.overwritten, output.stats.dropped), (0, 2));
            assert_eq!(output.stats.loss_range, Some((20, 30)));
            assert_eq!(result[0].now, 5);
        }
        assert_eq!(
            output.stats.counts.values().sum::<u64>(),
            if mode == Overflow::Aggregate { 2 } else { 0 }
        );
    }
}

#[test]
fn indexed_merge_matches_memory_for_disordered_shards_and_overlapping_blocks() {
    let tmp = Temp::new("merge");
    let id = EventId {
        src: None,
        seq: u64::MAX,
    };
    let mut expected = Vec::new();
    let mut output = TraceOutput::default();
    for shard in 0..3 {
        let cfg = match shard {
            0 => TraceConfig::file(&tmp.0, 3),
            1 => TraceConfig::async_file(&tmp.0, 5, 1),
            _ => TraceConfig::memory(),
        };
        let mut w = Recorder::new(cfg, shard).unwrap();
        for i in 0..150 {
            let now = if i == 0 { u64::MAX } else { (i * 97 + 2) % 71 };
            let mut e = event(now.saturating_sub(1), i);
            e.dst = shard;
            let mut r = Record::delivery(now, &e)
                .field("packet", i % 4)
                .field("test", u64::MAX);
            r.kind = if i % 3 == 0 {
                "事件".into()
            } else {
                "sample".into()
            };
            r.parents = vec![id, EventId::from(&event(0, i))];
            if i % 2 == 0 {
                r.transaction = Some(id);
            }
            r.order = 150 - i;
            expected.push(r.clone());
            w.record(r).unwrap();
            if i == 33 {
                w.flush().unwrap();
                assert_eq!(w.snapshot().query(&Filter::default()).unwrap().len(), 34);
            }
        }
        output.merge(w.finish().unwrap());
    }
    assert_eq!(output.files.len(), 2);
    assert_eq!(output.stats.accepted, 450);
    expected.sort_by_key(|r| (r.now, r.node, r.order));
    assert_eq!(output.query(&Filter::default()).unwrap(), expected);
    let subset = Filter {
        nodes: vec![0, 1],
        kinds: vec!["sample".into()],
        start: 5,
        end: Some(60),
        fields: vec![("packet".into(), 0)],
        transaction: Some(id),
    };
    expected.retain(|r| subset.matches(r));
    assert!(!expected.is_empty());
    assert_eq!(output.query(&subset).unwrap(), expected);
}

#[test]
fn invalid_lossy_or_unbounded_configs_fail_before_io() {
    let t = Temp::new("invalid");
    assert!(Recorder::new(TraceConfig::ring(0), 0).is_err());
    assert!(Recorder::new(TraceConfig::file(&t.0, 0), 0).is_err());
    for cfg in [
        TraceConfig::ring(2),
        TraceConfig::stats(),
        TraceConfig {
            overflow: Overflow::Drop,
            ..TraceConfig::async_file(&t.0, 2, 1)
        },
    ] {
        assert!(
            Recorder::new(
                TraceConfig {
                    verify: true,
                    ..cfg
                },
                0
            )
            .is_err()
        );
    }
    assert_eq!(fs::read_dir(&t.0).unwrap().count(), 0);
}

#[test]
fn existing_files_are_preserved_and_uncommitted_or_malformed_files_rejected() {
    let t = Temp::new("damage");
    let cfg = TraceConfig::file(&t.0, 1);
    let mut w = Recorder::new(cfg.clone(), 0).unwrap();
    w.record(Record::new(0, 1, "row")).unwrap();
    assert!(w.snapshot().query(&Filter::default()).is_err());
    let out = w.finish().unwrap();
    let path = &out.files[0];
    let bytes = fs::read(path).unwrap();
    assert!(Recorder::new(cfg, 0).is_err());
    assert_eq!(fs::read(path).unwrap(), bytes);
    for end in [0, 8, 16, bytes.len() - 1] {
        fs::write(path, &bytes[..end]).unwrap();
        assert!(out.query(&Filter::default()).is_err());
    }
    for pos in [0, 16, 24, bytes.len() - 1] {
        let mut bad = bytes.clone();
        bad[pos] = 255;
        fs::write(path, bad).unwrap();
        assert!(out.query(&Filter::default()).is_err());
    }
}

#[test]
fn async_queue_never_silently_loses_rows() {
    let t = Temp::new("async");
    for (shard, overflow) in [Overflow::Block, Overflow::Drop, Overflow::Aggregate]
        .into_iter()
        .enumerate()
    {
        let cfg = TraceConfig {
            overflow,
            ..TraceConfig::async_file(&t.0, 1, 1)
        };
        let mut w = Recorder::new(cfg, shard).unwrap();
        for i in 0..1000 {
            w.record(Record::new(1, i, "packet")).unwrap();
        }
        let out = w.finish().unwrap();
        let rows = out.query(&Filter::default()).unwrap();
        assert_eq!(out.stats.accepted, 1000);
        assert_eq!(rows.len() as u64 + out.stats.dropped, 1000);
        if overflow == Overflow::Block {
            assert_eq!(rows.len(), 1000);
        }
        if overflow == Overflow::Aggregate {
            assert_eq!(out.stats.counts.values().sum::<u64>(), out.stats.dropped);
        }
    }
}

#[test]
fn subtree_is_resolved_once_and_must_match_a_complete_segment() {
    use gemn::{Model, Options, Placement, Simulation};
    struct Empty;
    impl Model<u8> for Empty {}
    let mut sim = Simulation::new();
    for name in ["chip0", "chip0.router", "chip01.router", "chip1.router.in"] {
        sim.add(name, Placement::new(0, 0), Empty);
    }
    let plan = sim.plan(&Options::default()).unwrap();
    assert_eq!(Filter::subtree(&plan, "chip0").unwrap().nodes, [0, 1]);
    assert_eq!(Filter::subtree(&plan, "chip1").unwrap().nodes, [3]);
    for typo in ["", "chip", "other", "chip0.*"] {
        assert!(Filter::subtree(&plan, typo).is_err());
    }
}

#[test]
fn file_dump_includes_partial_block_and_writer_errors_reach_caller() {
    let t = Temp::new("io");
    for queue in [0, 1] {
        let cfg = TraceConfig::async_file(&t.0, 8, queue);
        let mut w = Recorder::new(cfg, queue).unwrap();
        w.record(Record::new(3, 12, "sample")).unwrap();
        let dump = t.0.join(format!("snapshot-{queue}.gnt"));
        w.dump(&dump).unwrap();
        let out = TraceOutput {
            files: vec![dump],
            ..TraceOutput::default()
        };
        assert_eq!(out.query(&Filter::default()).unwrap().len(), 1);
        w.record(Record::new(3, 42, "sample").field("a".repeat(4097), 1))
            .unwrap();
        let err = w.finish().unwrap_err();
        assert!(err.to_string().contains("4096"), "{err}");
    }
}

#[test]
fn pending_async_files_and_node_ordinals_survive_shrink_and_growth() {
    use gemn::{Context, Error, Link, Model, Options, Placement, Simulation};
    struct Relay;
    impl Model<u8> for Relay {
        fn on_event(&mut self, ctx: &mut Context<u8>, batch: &[Event<u8>]) -> Result<(), Error> {
            for e in batch {
                if e.src.is_none() {
                    ctx.send(0, e.payload)?;
                }
            }
            Ok(())
        }
    }

    let tmp = Temp::new("resize");
    let mut sim = Simulation::new();
    let a = sim.add("chip0.tx", Placement::new(0, 0), Relay);
    let b = sim.add("chip1.rx", Placement::new(1, 0), Relay);
    sim.connect(a, 0, b, 0, Link::new(3)).unwrap();
    for tick in [0, 1, 6, 10] {
        sim.inject(a, 0, tick, 0).unwrap();
    }
    let mut s = sim
        .start(Options {
            workers: 2,
            ..Options::default()
        })
        .unwrap();
    s.set_traces(vec![
        TraceConfig::memory(),
        TraceConfig::async_file(&tmp.0, 3, 1),
    ])
    .unwrap();
    s.run_until(2).unwrap();
    s.resize(1).unwrap();
    s.run_until(7).unwrap();
    let paused = s.trace_snapshot().unwrap();
    assert_eq!(paused.files.len(), 2);
    assert_eq!(paused.query(&Filter::default()).unwrap().len(), 2 * 8);
    s.resize(2).unwrap();

    let mut output = s.resume().unwrap().recording;
    assert_eq!(output.files.len(), 2);
    let disk = TraceOutput {
        files: std::mem::take(&mut output.files),
        ..TraceOutput::default()
    };
    let rows = disk.query(&Filter::default()).unwrap();
    assert_eq!(rows.len(), 12);
    assert_eq!(rows, output.query(&Filter::default()).unwrap());
    let receiver: Vec<_> = rows
        .iter()
        .filter(|r| r.node == b)
        .map(|r| (r.now, r.order))
        .collect();
    assert_eq!(receiver, [(3, 0), (4, 1), (9, 2), (13, 3)]);
}
