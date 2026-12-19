//! cargo run --example router
//! A 同时要东、南，B 只要东。先收齐本轮请求，再从能完整转发的队首中选一个。
use gemn::{
    Context, Error, Event, Link, Model, Options, Partition, Placement, Port, Simulation, Tick,
};
use std::collections::VecDeque;

const EAST: Port = 0;
const SOUTH: Port = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Msg {
    A,
    B,
    SouthReady,
    Retry,
}

#[derive(Default)]
struct Router {
    inputs: [VecDeque<(Tick, Msg)>; 2],
    south_busy: bool,
    east_used_at: Option<Tick>,
}

impl Router {
    fn candidate(&self) -> Option<usize> {
        // 每个输入只接一个发送方，同拍时编号小的优先。
        self.inputs
            .iter()
            .enumerate()
            .filter_map(|(port, fifo)| {
                let &(arrival, packet) = fifo.front()?;
                (packet != Msg::A || !self.south_busy).then_some((arrival, port))
            })
            .min()
            .map(|(_, port)| port)
    }
}

impl Model<Msg> for Router {
    fn on_event(&mut self, ctx: &mut Context<Msg>, batch: &[Event<Msg>]) -> Result<(), Error> {
        for e in batch {
            match e.payload {
                Msg::A | Msg::B => self.inputs[e.input as usize].push_back((e.at, e.payload)),
                Msg::SouthReady => self.south_busy = false,
                Msg::Retry => {}
            }
        }
        // 两种包都需要东口。即使同一拍被再次唤醒，东口也只能用一次。
        let Some(port) = self.candidate() else {
            return Ok(());
        };
        if self.east_used_at != Some(ctx.now()) {
            let (_, packet) = self.inputs[port].pop_front().unwrap();
            self.east_used_at = Some(ctx.now());
            ctx.send(EAST, packet)?;
            if packet == Msg::A {
                ctx.send(SOUTH, packet)?;
            }
        }
        // 只在还有可发包时预约下一拍。若仅剩 A 且南口忙，等 SouthReady。
        if self.candidate().is_some() {
            ctx.after(1, 0, Msg::Retry)?;
        }
        Ok(())
    }

    fn finish(&self) -> Result<(), Error> {
        if self.inputs.iter().any(|q| !q.is_empty()) {
            return Err(Error::Model("Router 停机时仍有待发包".into()));
        }
        Ok(())
    }
}

struct Source;
impl Model<Msg> for Source {
    fn on_event(&mut self, ctx: &mut Context<Msg>, batch: &[Event<Msg>]) -> Result<(), Error> {
        for e in batch {
            ctx.send(0, e.payload)?;
        }
        Ok(())
    }
}

struct Sink;
impl Model<Msg> for Sink {
    fn on_event(&mut self, _: &mut Context<Msg>, _: &[Event<Msg>]) -> Result<(), Error> {
        Ok(())
    }
}

fn scenario(south_busy: bool) -> Result<Vec<(Tick, Port, Msg)>, Error> {
    let run = |partition, workers| {
        let mut sim = Simulation::new();
        let a = sim.add("A", Placement::new(0, 0), Source);
        let b = sim.add("B", Placement::new(1, 0), Source);
        let router = sim.add(
            "R",
            Placement::new(0, 1),
            Router {
                south_busy,
                ..Default::default()
            },
        );
        let sink = sim.add("sink", Placement::new(1, 1), Sink);
        sim.connect(a, 0, router, 0, Link::new(1))?;
        sim.connect(b, 0, router, 1, Link::new(1))?;
        for port in [EAST, SOUTH] {
            sim.connect(router, port, sink, port, Link::new(1))?;
        }
        // B 先注入。第 1 拍，R 同时收到来自本域的 A 和跨域的 B。
        sim.inject(b, 0, 0, Msg::B)?;
        sim.inject(a, 0, 0, Msg::A)?;
        if south_busy {
            sim.inject(router, 0, 3, Msg::SouthReady)?;
        }
        let report = sim.run(Options {
            partition,
            workers,
            trace: true,
            ..Default::default()
        })?;
        Ok::<_, Error>((report, sink))
    };
    let (serial, _) = run(Partition::Single, 1)?;
    let (parallel, sink) = run(Partition::Chip, 2)?;
    assert_eq!(parallel.plan.workers, 2);
    assert_eq!(parallel.cross_events, 4); // B 入站一次，A 和 B 合计出站三次
    assert_eq!(serial.trace, parallel.trace);
    let retries = serial
        .trace
        .iter()
        .filter(|e| e.payload == Msg::Retry)
        .count();
    assert_eq!(retries, usize::from(!south_busy)); // 南口忙时等通知，不逐拍轮询
    Ok(parallel
        .trace
        .into_iter()
        .filter(|e| e.dst == sink)
        .map(|e| (e.at, e.input, e.payload))
        .collect())
}

fn main() -> Result<(), Error> {
    for busy in [false, true] {
        let deliveries = scenario(busy)?;
        println!(
            "南口初始{}，单域与双线程的事件完全一致",
            if busy { "忙" } else { "空闲" }
        );
        for (tick, port, packet) in deliveries {
            println!(
                "  第 {tick} 拍，{}口收到 {packet:?}",
                if port == EAST { "东" } else { "南" }
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use Msg::{A, B};

    #[test]
    fn multicast_wins_both_outputs() {
        assert_eq!(
            scenario(false).unwrap(),
            [(2, EAST, A), (2, SOUTH, A), (3, EAST, B)]
        );
    }

    #[test]
    fn blocked_multicast_releases_east_then_wakes() {
        assert_eq!(
            scenario(true).unwrap(),
            [(2, EAST, B), (4, EAST, A), (4, SOUTH, A)]
        );
    }
}
