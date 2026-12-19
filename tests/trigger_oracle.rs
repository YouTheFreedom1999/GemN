#![cfg(feature = "trace")]
use gemn::{
    Context, Error, Event, GemModel, Model, Options, Placement, Simulation,
    trigger::{Precision, Trigger},
};
#[derive(GemModel)]
struct Pin {
    high: bool,
}
impl Model<u8> for Pin {
    gemn::schema!();
    fn on_event(&mut self, _: &mut Context<u8>, batch: &[Event<u8>]) -> Result<(), Error> {
        self.high = batch[0].payload == 1;
        Ok(())
    }
}
// The oracle visits every integer tick even in gaps. It has no knowledge of
// the session's event heap, recording state or observation cuts.
#[test]
fn compare_sparse_watches_to_a_tick_by_tick_reference() -> Result<(), Error> {
    let mut checked = 0;
    for i in 0..64u64 {
        let mut r = i + 333;
        let mut pin = [false; 2];
        let mut expected = vec![];
        let mut sends = Vec::new();
        let start = i % 11;
        for t in 0..100u64 {
            for (n, b) in pin.iter_mut().enumerate() {
                r = r.wrapping_mul(6364136223846793005).wrapping_add(1);
                if r.is_multiple_of(7) {
                    *b = r.is_multiple_of(3);
                    sends.push((n, t, *b as u8));
                }
            }
            expected.push(pin == [true, true]);
        }
        for duration in [1, 2, 7, 17] {
            for precision in [Precision::Accurate, Precision::Exact, Precision::Sampled] {
                if precision == Precision::Sampled && duration != 1 {
                    continue;
                }
                for quantum in [1, 4, 23, 105] {
                    let mut sim = Simulation::new();
                    for n in 0..2 {
                        sim.add(
                            format!("node{n}"),
                            Placement::new(n, 0),
                            Pin { high: false },
                        );
                    }
                    for &(n, t, x) in &sends {
                        sim.inject(n, 0, t, x)?;
                    }
                    let mut s = sim.start(Options {
                        workers: if i.is_multiple_of(16) { 2 } else { 1 },
                        ..Default::default()
                    })?;
                    s.run_until(start)?;
                    let mut rule = Trigger::when(0, "high", 1).and(1, "high", 1);
                    rule.duration = duration;
                    rule.quantum = quantum;
                    rule.precision = precision;
                    let answer = (start + duration - 1..100).find(|&tick| {
                        let sampled = precision != Precision::Sampled
                            || (tick - start + 1).is_multiple_of(quantum)
                            || tick == 99;
                        sampled && (tick + 1 - duration..=tick).all(|k| expected[k as usize])
                    });
                    let hit = s.run_until_hit(100, &rule)?;
                    assert_eq!(
                        answer,
                        hit.map(|h| h.tick),
                        "seed={i} d={duration} q={quantum} precision={precision:?}"
                    );
                    if let Some(h) = hit {
                        assert_eq!(s.now(), h.paused_at);
                        assert!(
                            (1..=quantum).contains(&(h.paused_at - h.tick)),
                            "seed={i} d={duration} q={quantum} precision={precision:?} {h:?}"
                        );
                    }
                    if precision == Precision::Exact {
                        assert_eq!(s.now(), answer.map_or(100, |t| t + 1));
                    }
                    assert_eq!(s.resume()?.events, sends.len() as u64);
                    checked += 1;
                }
            }
        }
    }
    assert_eq!(checked, 2304);
    Ok(())
}

#[test]
fn accurate_stops_in_the_hit_window_even_in_an_idle_gap() -> Result<(), Error> {
    let far = 1_u64 << 48;
    // True at arm, true after a callback, and a final window truncated by end.
    for (initial, first, duration, end, tick, paused_at) in [
        (true, far, 3, u64::MAX, 2, 8),
        (false, 3, 10, far, 12, 19),
        (true, far, 10, 11, 9, 11),
        (true, u64::MAX, u64::MAX, u64::MAX, u64::MAX - 1, u64::MAX),
    ] {
        let mut sim = Simulation::new();
        sim.add("pin", Placement::new(0, 0), Pin { high: initial });
        sim.inject(0, 0, first, u8::from(!initial))?;
        let mut session = sim.start(Options::default())?;
        let mut rule = Trigger::when(0, "high", 1);
        rule.duration = duration;
        rule.quantum = 8;
        let hit = session.run_until_hit(end, &rule)?.unwrap();
        assert_eq!((hit.tick, hit.paused_at), (tick, paused_at));
        assert_eq!(session.now(), paused_at);
        assert_eq!(session.resume()?.events, 1);
    }
    Ok(())
}
