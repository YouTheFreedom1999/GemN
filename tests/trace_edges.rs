#![cfg(feature = "trace")]
use gemn::{
    Context, Error, Event, Link, Model, Options, Placement, Session, Simulation,
    trace::{Filter, TraceConfig},
};
use std::{fs, path::PathBuf};

struct Endpoint;
impl Model<u8> for Endpoint {
    fn on_event(&mut self, ctx: &mut Context<u8>, _: &[Event<u8>]) -> Result<(), Error> {
        if ctx.id() == 0 {
            if ctx.round() == 0 {
                ctx.send_bytes(7, 3, 1)?;
                ctx.after(0, 0, 2)?;
            } else {
                assert_eq!(ctx.try_send_bytes(7, 3, 9)?, Err(9));
            }
        }
        Ok(())
    }
}

fn start(workers: usize) -> Session<u8> {
    let mut sim = Simulation::new();
    for chip in 0..3 {
        sim.add(format!("chip{chip}"), Placement::new(chip, 0), Endpoint);
    }
    sim.connect(0, 7, 1, 11, Link::limited(1, 1)).unwrap();
    sim.inject(0, 0, 5, 0).unwrap();
    sim.start(Options {
        workers,
        ..Default::default()
    })
    .unwrap()
}

#[test]
fn busy_retry_keeps_round_and_peer_without_allocating_an_event() {
    let mut session = start(2);
    session.set_trace(TraceConfig::memory()).unwrap();
    let rows = session
        .resume()
        .unwrap()
        .recording
        .query(&Filter::default())
        .unwrap();
    let busy = rows.iter().find(|r| r.kind == "busy").unwrap();
    let timer = rows.iter().find(|r| r.kind == "timer").unwrap();
    assert_eq!(
        (
            busy.now, busy.round, busy.node, busy.out, busy.dst, busy.input
        ),
        (5, 1, 0, 7, 1, 11)
    );
    assert_eq!(busy.event, None);
    assert_eq!(busy.parents, [timer.event.unwrap()]);
}

struct Temp(PathBuf);
impl Temp {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("gemn-edge-{}-{name}", std::process::id()));
        fs::create_dir(&dir).unwrap();
        Self(dir)
    }
    fn with_collision(name: &str) -> Self {
        let dir = Self::new(name);
        fs::write(dir.0.join("trace-2.gnt"), b"previous").unwrap();
        dir
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn failed_expansion_does_not_publish_or_retain_an_extra_shard() {
    let dir = Temp::with_collision("resize");
    let mut session = start(1);
    session
        .set_trace(TraceConfig::async_file(&dir.0, 1, 1))
        .unwrap();
    let before = session.trace_snapshot().unwrap();
    assert!(session.resize(3).is_err());
    assert_eq!(session.trace_snapshot().unwrap().files, before.files);
    assert!(!dir.0.join("trace-1.gnt").exists());
    assert_eq!(fs::read(dir.0.join("trace-2.gnt")).unwrap(), b"previous");
    fs::remove_file(dir.0.join("trace-2.gnt")).unwrap();
    session.resize(3).unwrap();
    let out = session.resume().unwrap().recording;
    assert_eq!(out.files.len(), 3);
    for shard in 0..3 {
        assert!(
            out.files
                .contains(&dir.0.join(format!("trace-{shard}.gnt")))
        );
    }
    let mut baseline = start(1);
    baseline.set_trace(TraceConfig::memory()).unwrap();
    let expected = baseline.resume().unwrap().recording;
    assert_eq!(
        out.query(&Filter::default()).unwrap(),
        expected.query(&Filter::default()).unwrap()
    );
}

#[test]
fn failed_channel_switch_preserves_old_recorder_and_removes_only_new_files() {
    let dir = Temp::with_collision("replace");
    let mut session = start(1);
    session.set_trace(TraceConfig::memory()).unwrap();
    let cfg = TraceConfig::file(&dir.0, 8);
    assert!(session.set_traces(vec![cfg.clone(), cfg]).is_err());
    assert_eq!(fs::read(dir.0.join("trace-2.gnt")).unwrap(), b"previous");
    assert!(!dir.0.join("trace-1.gnt").exists());
    let out = session.resume().unwrap().recording;
    assert!(out.files.is_empty());
    assert!(out.records.iter().any(|r| r.kind == "busy"));
}

#[test]
fn empty_block_bitmaps_are_invalid_even_if_the_query_would_skip_the_block() {
    let dir = Temp::new("index");
    let mut session = start(1);
    session.set_trace(TraceConfig::file(&dir.0, 8)).unwrap();
    let output = session.resume().unwrap().recording;
    let path = &output.files[0];
    let original = fs::read(path).unwrap();
    let filter = Filter {
        nodes: vec![0],
        kinds: vec!["busy".into()],
        ..Default::default()
    };
    assert_eq!(output.query(&filter).unwrap().len(), 1);
    // GEMNTR01 header (16 bytes), then block length, count, lo, hi, nodes, kinds.
    for start in [48, 56] {
        let mut bytes = original.clone();
        bytes[start..start + 8].fill(0);
        fs::write(path, bytes).unwrap();
        assert!(output.query(&filter).is_err());
    }
}
