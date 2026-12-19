# GemN

用 Rust 写硬件仿真模型。你描述一拍内的行为，内核负责找出下一次需要工作的模块。通过运行选项可以把同一份模型放在一个域里跑，也可以按 Chip、Core 或自定义层次分域并行。

## 给 AI 编写模拟器

从 [AI 建模指南](docs/AI建模指南.md) 开始。用 [最小转发模块](examples/forwarder.rs) 跑通反压和三种运行方式，再用 [Router 集成用例](tests/router_flow.rs) 参考双出口授权、额度跟踪和异常定位。最新验证见 [扩展验收](docs/扩展验收.md)。

```sh
cargo run --locked --example forwarder
```

## 先跑三个例子

使用 Rust stable，工程采用 2024 edition。内核运行只依赖标准库。用 TOML 装配时再启用 `config`。

```sh
cargo run --locked --example clocked
cargo run --locked --example handshake
cargo run --locked --features config --example assembly
```

1. [流水线和定时器](examples/clocked.rs) 中 A、B 两个寄存器串联。第 0 个时间单位同时写 A 和 B，下一拍看到 A 为 9、B 为 3。整个模型只在 0、2、6、100 执行。
2. [同拍握手](examples/handshake.rs) 中满 FIFO 在第 10 拍取出 7，同时收下 42。交换注册顺序后结果相同。
3. [系统装配](examples/assembly.rs) 用同一种 Rust 模型搭建 48 片环网、64 片网格，自动对照单域与并行轨迹。

## 写一个模块

下面的计数器启动时预约两次事件。一个本地周期等于 2 个时间单位，3 周期后的事件和绝对时间 6 的事件在同一拍处理。把两个事件一起计数，拍末更新寄存器。

```rust
use gemn::{Context, Error, Event, Model, Options, Placement, Reg, Setup, Simulation, registers};

struct Counter { count: Reg<u64> }

impl Model<u8> for Counter {
    registers!(count);

    fn setup(&self, s: &mut Setup) {
        s.clock(2);
        s.start();
    }

    fn tick(&mut self, ctx: &mut Context<u8>, inputs: &[Event<u8>]) -> Result<(), Error> {
        if ctx.now() == 0 {
            ctx.after_cycles(3, 1)?;
            ctx.at(6, 2)?;
        }
        self.count.write(self.count.read() + inputs.len() as u64);
        Ok(())
    }

    fn finish(&self) -> Result<(), Error> {
        assert_eq!(self.count.read(), 2);
        Ok(())
    }
}

fn main() -> Result<(), Error> {
    let mut sim = Simulation::new();
    sim.add("chip0.core0.counter", Placement::new(0, 0), Counter { count: Reg::new(0) });
    let r = sim.run(Options::default())?;
    assert_eq!((r.stats[0].ticks, r.events, r.last_tick), (2, 2, 6));
    Ok(())
}
```

- **从哪里开始**　有外部输入时可以用 `sim.inject`。没有输入也要执行第一拍时，用 `s.start()`。`active()` 在寄存器提交后才检查，返回真表示还需执行下一拍。也可以在当前回调里用 `ctx.keep_active()?`。
- **怎样读写状态**　把每个 `Reg` 字段列入 `registers!(...)`。漏掉的字段不会自动提交。读操作始终看到旧值，对同一字段多次写入以最后一次为准。普通 Rust 字段立即更新。
- **怎样连接模块**　同一时钟下立即可见的信号用 `sim.wire`，在 `setup` 里声明输出依赖和需要唤醒的输入。跨拍消息用 `sim.connect(a, 0, b, 1, Link::new(7))?`，发送端调用 `ctx.send(0, msg)?`。反馈方向另接一条 Link。
- **怎样处理反压**　`Link::limited(7, 4)` 发送 8 字节占 2 个时间单位，再传播 7 个时间单位。**忙时请求会被拒绝。** 用 `ctx.try_send_bytes(0, 8, msg)?` 取回未发送的包，成功后才出队、扣额度。`s.watch_link(0)` 让框架在链路恢复时唤醒发送端。迁移旧模型时请检查每个限带宽出口。
- **兼容事件模型**　未声明时钟时用 `on_event`，同时间的零延迟消息进入下一轮。声明时钟后用 `tick`，同一采样沿只调用一次。`finish` 在所有工作结束后检查未完成的请求、队列和额度。

## 换成并行运行

```rust
use gemn::{Options, Partition};
let opts = Options { partition: Partition::Core, workers: 8, ..Default::default() };
```

将 `opts` 传给 `sim.plan(&opts)?` 查看合域、线程归属和安全窗口，再用 `sim.run(opts)?` 运行。每次运行会消耗模拟器，比较多种配置时应使用相同输入重新建模。

| 运行方式 | 配置 | 适用场合 |
|---|---|---|
| 单域单线程 | `Single`，1 个线程 | 先用手算时序检查模型 |
| 多域单线程 | `Chip`，1 个线程，默认 | 单独检查跨域交换 |
| 按片并行 | `Chip`，多个线程 | 同片通信密集，片间延迟较大 |
| 按核并行 | `Core`，多个线程 | 同一片内也有足够独立工作。核与本地 Router 可用相同位置 |
| 按路径分域 | `Depth(2)` 加可选 `groups` | 子树整体划域或按具体归属覆盖 |

同拍 Wire 和零延迟消息连接会强制合域。域数可以多于工作线程数。工作线程数最多为非空域数，多线程时调用线程负责协调。当前支持单机、静态拓扑和启动时映射。

## 深入阅读

- [架构设计和十二项决策](docs/架构设计.md) · [标准组件](docs/标准组件.md) · [系统装配](docs/系统装配.md) · [并行运行](docs/并行运行.md)
- [单槽额度](examples/credit.rs) · [双出口仲裁](examples/router.rs) · [显式接线](examples/topology.toml) · [480 个核和 480 个 Router](examples/scale.rs)
- [验收方案](docs/验收方案.md) · [本轮回归](docs/扩展验收.md) · [TLA+ 实验](formal/README.md) · [原型记录](docs/回归记录.md)

## 调试与回归

需要复现时设 `trace: true`，比较完整事件和 `finish` 中的状态断言。空载时钟沿不在消息轨迹中，可查 `stats[].ticks`。`max_rounds` 默认 1024，可发现零延迟循环。`max_events` 是全局预算，空输入的时钟回调也消耗 1。模型回调本身必须能返回，业务行为不得依赖宿主机时钟或线程先后。

```sh
cargo test --locked --all-features --all-targets
cargo test --locked --all-features --doc
cargo run --locked --release --example scale
RUST_BACKTRACE=1 cargo test --test regression p06 -- --nocapture
cargo build --example clocked
rust-lldb target/debug/examples/clocked
```

在 LLDB 中用 `breakpoint set -r 'clocked::Pipe.*tick'`、`run`、`frame variable self` 和 `continue` 查看每次唤醒。macOS 动态调试可能需要本机开发者工具授权。
