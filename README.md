# GemN

用 Rust 写的离散事件仿真内核。模型只负责硬件行为。把模拟器从单线程切到按片或按核并行，只需要改运行选项。

## 先跑一次

使用 Rust stable，工程采用 2024 edition。内核只用标准库，读取 TOML 时才开启 `config` 功能。

```sh
cargo run --example credit
cargo run --example router
cargo run --features config --example topology
cargo test --locked --all-features --all-targets
cargo run --release --example scale
```

先看 [credit.rs](examples/credit.rs)。A 只有一个发送额度，第 0 拍发出第一包。B 第 7 拍收到，第 10 拍腾出空位。第 17 拍额度才回到 A，A 当拍就能发第二包。例子会自动比对单域、多域单线程和双线程的每一条事件。

## 最小模型

```rust
use gemn::{Context, Error, Event, Model, Options, Placement, Simulation};

struct Timer;
impl Model<u32> for Timer {
    fn on_event(&mut self, ctx: &mut Context<u32>, batch: &[Event<u32>]) -> Result<(), Error> {
        for e in batch {
            if e.payload > 0 {
                ctx.after(3, 0, e.payload - 1)?;
            }
        }
        Ok(())
    }
}

fn main() -> Result<(), Error> {
    let mut sim = Simulation::new();
    let timer = sim.add("timer", Placement::new(0, 0), Timer);
    sim.inject(timer, 0, 0, 2)?;
    let report = sim.run(Options { trace: true, ..Default::default() })?;
    assert_eq!((report.events, report.last_tick), (3, 6));
    Ok(())
}
```

接入另一个模块时，用 `sim.connect(a, 0, b, 1, Link::new(7))?` 把 A 的 0 号输出接到 B 的 1 号输入。A 在回调中调用 `ctx.send(0, msg)?`。若还要反馈，再接一条反向 Link。两端通过事件通信，不互相读写状态。

## 切换运行方式

| 运行选项 | 执行方式 |
|---|---|
| `Partition::Single`，1 个线程 | 全部模块进同一个域，作为时序基准 |
| `Partition::Chip`，1 个线程 | 按 Chip 分域，单线程也会执行跨域消息交换。默认配置 |
| `Partition::Chip`，多个线程 | 一个线程可以轮流处理多片 |
| `Partition::Core`，多个线程 | 相同 Chip、Core 编号的模块放在一起。核和本地 Router 使用相同位置即可 |

给 `Options` 设置 `partition` 和 `workers`。调用 `sim.plan(&options)?` 可以在运行前查看节点所属域、各域使用的工作线程、自动合并的端口和窗口长度。实际工作线程数最多等于非空域数，多线程时另有一个协调线程。一次 `run` 消耗一个实例，比较不同模式时要用相同输入重新建模。

## 四条时序规则

1. **同拍先收齐再处理。** 同一个目标在同一拍、同一轮只回调一次。初始输入按注入顺序排在最前，随后按来源模块、输出端口、序号排序。零延迟消息进入同拍下一轮。换拍时轮次归零。
2. **链路只算一次延迟。** `Link::new(7)` 只计传播时间。`Link::limited(7, 4)` 每拍发送 4 字节，8 字节数据占 2 拍，再传播 7 拍。每条有向链路独立排队，发包结束即可开始发下一包。用户模型用额度或其他协议表达接收容量。
3. **不能跨过最早的反馈。** 零延迟边会让两端自动合域，`strict: true` 则直接报错。其余跨域边中，最短的保证延迟决定同步窗口。发送端先写发件箱，窗口结束后按目标域交换。交换只搬运消息，不修改生效拍数。
4. **结束前要查业务状态。** 所有队列和发件箱清空后，内核调用每个模型的 `finish`。模型要在这里检查未完成的任务、占用的槽位和丢失的额度。内核无法从空队列推断业务已经完成。

## 看代码与查问题

- [模型接口](src/lib.rs) · [链路与定时器](src/link.rs) · [分域](src/plan.rs) · [窗口与线程](src/runtime.rs) · [TOML 装配](src/config.rs)
- [双出口仲裁](examples/router.rs) · [配置样例](examples/topology.toml) · [48 片合成负载](examples/scale.rs)
- [测试与验收方案](docs/验收方案.md) · [本次回归记录](docs/回归记录.md) · [TLA+ 小实验](formal/README.md)

调试时先选单域，打开 `trace: true` 核对事件。默认关闭跟踪，避免长仿真保留全部消息。时间和完成条件都要由模型确定，不依赖宿主机时钟、共享可变变量或线程先后。持续自唤醒的模型需设计退出条件。可用 `max_events` 限制异常长跑，它是全局失败上限，不能用作复现前 N 条事件的截断点。`max_rounds` 默认 1024，防止同拍循环。回调本身必须能返回。

```sh
# 故意制造模型异常，检查调用栈和同伴线程退出
RUST_BACKTRACE=1 cargo test --test regression p06 -- --nocapture
# 对正常发送路径下断点，macOS 可能要求本机开发者工具授权
cargo build --example credit
rust-lldb target/debug/examples/credit
```

进入 LLDB 后依次使用 `breakpoint set -r 'credit::Sender.*on_event'`、`run`、`frame variable self` 和 `continue`。

首版支持单机、多线程和静态拓扑。规模例子中的 Core 和 Router 只生成、转发并核对合成流量。完整芯片行为、跨服务器传输和真实负载性能尚未验证。
