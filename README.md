# GemN

用 Rust 编写按拍工作的硬件模拟器。模型负责寄存器、握手、队列和仲裁，内核按事件唤醒模块，支持同一套代码切换单线程、按 Chip 并行和按 Core 并行。

[框架介绍](doc/INTRO.md) · [AI 建模指南](doc/MODELING.md) · [API 速查](doc/API.md) · [内核设计](doc/INTERNALS.md) · [验收与回归](doc/VALIDATION.md) · [架构演进](doc/ROADMAP.md)

## 1　运行第一个例子

准备 Rust stable 和 Cargo，使用 edition 2024。克隆私有仓库需要相应 GitHub 访问权限。已在仓库根目录时直接执行最后一行。

```sh
git clone https://github.com/YouTheFreedom1999/GemN.git
cd GemN
cargo run --locked --example forwarder
```

[forwarder.rs](examples/forwarder.rs) 模拟限速出口。第二个包在第 1 拍遇忙，第 2 拍被自动唤醒并重试。单域、多域单线程和双线程都会得到相同结果。

```text
Packet 10 at 9, packet 20 at 11. All three traces match.
```

## 2　接入自己的 Rust 工程

在 GemN 同级目录创建应用，例如运行 `cargo new --edition 2024 my-sim`。在 `my-sim/Cargo.toml` 的已有依赖区加入下面一行。

```toml
gemn = { path = "../GemN" }
```

默认只依赖 Rust 标准库。按需在这行加入 `features = ["config"]` 读取 TOML，或选用 `trace`、`rpc`、`fork`。把下节程序放入应用的 `src/main.rs`，在应用目录执行 `cargo run`。

## 3　实现第一个按拍模块

两个时间单位为一个本地周期。计数器在启动时预约两次事件，分别用相对周期和绝对时间指定。两条消息在时刻 6 一起采样，合并成一次 `tick`，计数器加 2。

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

`Tick` 是全局时间单位。`Event.at` 保留消息到达时间，`ctx.now()` 是实际执行时间。`tick` 读旧寄存器，`registers!` 在拍末提交新值。待办为空时模型休眠。更多唤醒条件和同拍信号见 [Model 接口](doc/API.md)。

## 4　连接模块，切换并行

下面是另一个完整程序。两个模块使用不同的芯片编号。节点 0 经延迟为 7 的 Link 发送给节点 1。切换分域和线程数时，只改 `Options`。

```rust
use gemn::{Context, Error, Event, Link, Model, Options, Partition, Placement, Simulation};

struct Endpoint;
impl Model<u32> for Endpoint {
    fn on_event(&mut self, ctx: &mut Context<u32>, batch: &[Event<u32>]) -> Result<(), Error> {
        for e in batch {
            if e.src.is_none() {
                ctx.send(0, e.payload)?;
            } else {
                assert_eq!((ctx.now(), e.input, e.payload), (7, 1, 42));
            }
        }
        Ok(())
    }
}

fn run(partition: Partition, workers: usize) -> Result<Vec<Event<u32>>, Error> {
    let mut sim = Simulation::new();
    let tx = sim.add("chip0.tx", Placement::new(0, 0), Endpoint);
    let rx = sim.add("chip1.rx", Placement::new(1, 0), Endpoint);
    sim.connect(tx, 0, rx, 1, Link::new(7))?;
    sim.inject(tx, 0, 0, 42)?;
    let opts = Options { partition, workers, trace: true, ..Default::default() };
    let r = sim.run(opts)?;
    assert_eq!((r.events, r.last_tick), (2, 7));
    Ok(r.trace)
}

fn main() -> Result<(), Error> {
    let base = run(Partition::Single, 1)?;
    assert_eq!(run(Partition::Chip, 1)?, base);
    assert_eq!(run(Partition::Chip, 2)?, base);
    assert_eq!(run(Partition::Core, 2)?, base);
    Ok(())
}
```

域可以多于线程。启动前可用 `sim.plan(&opts)?` 查看分域、线程归属和强制合域的原因。`sim.run(opts)?` 一次跑完，`sim.start(opts)?` 返回可暂停和调整线程数的 [Session](doc/session.md)。

![同一组模块按单域、芯片、核三种方式分配到工作线程](doc/gemn-overview.svg)

## 5　用 TOML 装配系统

```sh
cargo run --locked --features config --example assembly
```

这个示例按同一套规则组装 48 片环网和 64 片网格，分别核对 1,440 与 3,520 条事件。要分开指定硬件、分域和线程参数，见 [可直接运行的两份 TOML](doc/ASSEMBLY.md)。

## 6　按任务查找示例

| 需要实现的行为 | 直接阅读 |
|---|---|
| 寄存器、定时器和同拍握手 | [clocked.rs](examples/clocked.rs) · [handshake.rs](examples/handshake.rs) |
| 单槽额度、反压和重试 | [credit.rs](examples/credit.rs) · [标准组件](doc/API.md) |
| 轮询、多播原子授权、丢失反馈定位 | [双出口 Router](tests/router_flow.rs) |
| 分层窗口、跨组交付、不同线程分配 | [内核设计](doc/INTERNALS.md) · [压力测试](tests/parallel_stress.rs) |
| 用独立逐拍模型核对事件驱动结果 | [参考模型](tests/model_oracle.rs) · [TLA+ 建模规范](doc/TLA.md) |
| 调整线程数、暂停时查状态或增补输入 | [Session](doc/session.md) · [外部输入](doc/external.md) |
| 长时间运行中捕获短暂异常 | [Trace 导出](doc/trace.md) · [触发器](doc/DEBUG.md) · [Linux 检查点](doc/checkpoint.md) |
| 让 AI 控制模拟器 | [控制示例](examples/control.rs) · [CLI 与 MCP](doc/adapter.md) |

## 7　调试与回归

小用例用 `Options.trace = true` 留下完整载荷。长跑可[按节点导出](doc/trace.md)，或按[断点示例](doc/adapter.md)单步、调整线程并查看触发拍。测试范围、预期结果和故障复现见 [验收与回归](doc/VALIDATION.md)。

在仓库根目录运行全量回归。

```sh
cargo test --locked --all-targets
cargo test --locked --all-features --all-targets
cargo test --locked --all-features --doc
cargo test --locked --release --all-features --all-targets
GEMN_STRESS_SEEDS=256 cargo test --locked --release --all-features --test parallel_stress
cargo run --locked --release --example scale
cargo build --locked --features trace,rpc --example control
python3 scripts/test_control.py -v
```

用 `RUST_BACKTRACE=1 cargo test --test regression p06 -- --nocapture` 可查看故障注入的调用栈。要逐拍调试，运行 `cargo build --example clocked` 和 `rust-lldb target/debug/examples/clocked`，对 `clocked::Pipe.*tick` 下正则断点。

## 8 后续 Feature

[架构演进方向](doc/ROADMAP.md) 用一次 Router 故障说明 Coordinator、Trace、检查点、外部输入和 AI 如何配合，以及何时引入自动调度和跨机仿真。

**独立的远程计算任务管理工具（已规划）** 供开发者和 AI 在笔记本上提交 GemN、RTL 和形式化任务。

- 用 SSH 和 rsync 同步源码、配置与输入，支持未提交的改动。每个任务在独立目录构建并后台运行。
- 返回任务 ID，提供状态、日志、取消和结果下载。状态、退出码和产物路径可由程序读取。
- 首版验收时提交两个不同版本的任务，断开 SSH 后都能继续。重连后取消一个，另一个正常完成，结果互不覆盖。
- 后续按需加入多机选址、资源申请、队列和 Slurm。这里调度的是独立任务。
