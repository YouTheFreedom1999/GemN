//! Optional scale --trace-cost. Build once with defaults, then with --features trace.
use super::{Error, HOPS, Instant, N, Options, Partition, network};
use std::collections::BTreeMap;

const WAVES: usize = 32;
const STREAMS: usize = HOPS.len() * WAVES;

#[cfg(feature = "trace")]
fn verify(out: &gemn::trace::TraceOutput) -> Result<(), Error> {
    use gemn::trace::Record;
    let expected = network::<STREAMS>()?.run(Options {
        partition: Partition::Single,
        trace: true,
        ..Options::default()
    })?;
    let mut rows = out.query(&Default::default())?;
    // Report.trace uses arrival order. Every clock in this workload has period 1.
    rows.sort_unstable_by_key(|r| {
        let event = r.event.unwrap();
        (r.at, r.round, r.dst, event.src, r.out, event.seq, r.input)
    });
    assert_eq!(rows.len(), expected.trace.len());
    for (row, e) in rows.iter().zip(&expected.trace) {
        let mut reference = Record::delivery(e.at, e);
        reference.transaction = e.transaction.or(reference.event);
        reference.order = row.order; // absent from Report.trace
        assert_eq!(row, &reference);
    }
    Ok(())
}

pub(super) fn measure() -> Result<(), Error> {
    #[cfg(not(feature = "trace"))]
    let modes = ["default", "legacy"];
    #[cfg(feature = "trace")]
    let modes = ["off", "file", "async"];
    #[cfg(feature = "trace")]
    let dir = std::env::temp_dir().join(format!("gemn-scale-{}", std::process::id()));

    #[cfg(feature = "trace")]
    std::fs::create_dir(&dir).expect("create fresh trace benchmark directory");
    let mut times = BTreeMap::new();
    for round in 0..=9 {
        for workers in if round % 2 == 0 { [1, 4] } else { [4, 1] } {
            for shift in 0..modes.len() {
                let mode = modes[(round + shift) % modes.len()];
                let sim = network::<STREAMS>()?;
                let opts = Options {
                    partition: if workers == 1 {
                        Partition::Single
                    } else {
                        Partition::Chip
                    },
                    workers,
                    trace: mode == "legacy",
                    ..Options::default()
                };
                let start = Instant::now();
                #[cfg(not(feature = "trace"))]
                let report = sim.run(opts)?;
                #[cfg(feature = "trace")]
                let report = if mode == "off" {
                    sim.run(opts)?
                } else {
                    let mut session = sim.start(opts)?;
                    let queue = if mode == "async" { 2 } else { 0 };
                    let mut cfg = gemn::trace::TraceConfig::async_file(&dir, 1024, queue);
                    cfg.filter.kinds.push("delivery".into());
                    cfg.verify = true;
                    session.set_trace(cfg)?;
                    session.resume()?
                };
                let ms = start.elapsed().as_secs_f64() * 1000.0;
                assert_eq!(
                    report.events,
                    (WAVES * N * (HOPS.iter().sum::<usize>() + 6)) as u64
                );
                assert_eq!(report.plan.workers, workers);
                assert_eq!(
                    report.trace.len() as u64,
                    if mode == "legacy" { report.events } else { 0 }
                );
                #[cfg(feature = "trace")]
                if mode != "off" {
                    let out = &report.recording;
                    assert_eq!(out.stats.accepted, report.events);
                    assert_eq!(out.files.len(), workers);
                    if round == 0 {
                        verify(out)?;
                        let bytes: u64 =
                            out.files.iter().map(|p| p.metadata().unwrap().len()).sum();
                        println!(
                            "workers={workers} {mode}: verified {} records, {bytes} bytes",
                            report.events
                        );
                    }
                    for path in &out.files {
                        std::fs::remove_file(path).unwrap();
                    }
                }
                if round != 0 {
                    times
                        .entry((workers, mode))
                        .or_insert_with(Vec::new)
                        .push(ms);
                }
            }
        }
    }
    #[cfg(feature = "trace")]
    std::fs::remove_dir(&dir).unwrap();
    for ((workers, mode), mut t) in times {
        t.sort_by(f64::total_cmp);
        println!(
            "workers={workers} {mode}: median={:.2} ms, range={:.2}..{:.2} ms",
            t[4], t[0], t[8]
        );
    }
    Ok(())
}
