# 外部输入与回放

让主机驱动在 [Session 暂停点](session.md) 轮询外设，再把输入交给模型。主机执行快慢不参与仿真时间计算。一个运行实例使用一个 `External<M>`，每个 `(dst, input)` 只注册一次。

## 先区分输入的时间来源

| 端口模式 | 提交方法 | 规则 |
|---|---|---|
| `Mode::Replay` | `replay(&mut s, dst, input, at, msg)` | 保留给定的绝对时间 |
| `Mode::Causal { min_delay }` | `causal(&mut s, dst, input, cause, at, msg)` | 已知请求发生在 cause，回复在 at 到达。要求 `cause <= s.now()` 且 `at >= cause + min_delay` |
| `Mode::Live` | `live(&mut s, dst, input, msg)` | 在暂停点取到的输入记到 `s.now()`，即下一次执行的首拍 |

所有时间以全局 Tick 表示。抵达时间早于暂停点、时间溢出、模式错误都拒绝，不自动延后，也不记入输入日志。模型仍在自己的时钟沿采样。

## 每次最多能跑多久

`io.advance(&mut s, target)?` 只跑到 target 和所有端口同步点中**最早**的一个，返回新的 `s.now()`。该拍尚未执行。即使仿真当前空闲，主机也要在每次推进前检查外设，先提交已知输入。

| 同步方式 | 本次最多推进 |
|---|---|
| `Sync::Lookahead(n)` | 主机承诺接下来 n 拍没有漏交的输入，从当前边界算起 |
| `Sync::Window(n)` | 到下一个 n 的整数倍。当前在 3，窗口 4，就停在 4 |
| `Sync::Lockstep` | 一拍。无法给出更长承诺时使用 |
| `Sync::Preloaded` | 不额外限速。只适用于事先全部入队的回放端口 |

n 必须为正。因果端口还把推进长度限制在最小回复延迟以内，避免跨过新请求的最早回复。延迟设为 0 时逐拍同步，已经执行过的拍不能补交回复。

## 最小例子

```rust
use gemn::{Context, Error, Event, Model, Placement, Session, Simulation};
use gemn::external::{External, Mode, Sync};

struct Sink;
impl Model<u8> for Sink {
    fn on_event(&mut self, ctx: &mut Context<u8>, batch: &[Event<u8>]) -> Result<(), Error> {
        assert_eq!(ctx.now(), 4);
        assert_eq!((batch[0].payload, batch[1].payload), (10, 20));
        Ok(())
    }
}

fn start() -> Result<Session<u8>, Error> {
    let mut sim = Simulation::new();
    sim.add("sink", Placement::new(0, 0), Sink);
    sim.start(Default::default())
}

fn main() -> Result<(), Error> {
    let mut s = start()?;
    let mut io = External::new();
    io.register(0, 0, Mode::Causal { min_delay: 3 }, Sync::Lookahead(10))?;
    io.register(0, 1, Mode::Live, Sync::Window(4))?;
    assert_eq!(io.advance(&mut s, 9)?, 3);
    io.causal(&mut s, 0, 0, 1, 4, 10)?; // 驱动已看到第 1 拍的请求
    assert_eq!(io.advance(&mut s, 9)?, 4);
    io.live(&mut s, 0, 1, 20)?;
    assert_eq!(s.resume()?.events, 2); // 已确认不会再有外部输入

    let mut copy = start()?;
    for input in io.records() {
        input.replay(&mut copy)?;
    }
    assert_eq!(copy.resume()?.events, 2);
    Ok(())
}
```

**回放与边界。** 日志按提交顺序保存目标、端口、请求时间、实际到达时间和载荷。用相同拓扑、初态和初始输入重建 Session，按原顺序重放，同拍顺序就能保留。日志保存在内存中，记录时复制一份载荷，要求 `M: Clone`。长跑要自行控制内存。

驱动负责真实设备通信、请求配对和稳定的输入顺序。框架只校验提供的时间关系，无法核实设备是否兑现承诺。同步约束仅在 `External::advance` 中生效，外部输入结束后再直接调用 `Session::resume`。没有自动轮询、持久化或回滚。

[测试用例](../tests/external.rs) 可用 `cargo test --locked --test external` 运行。
