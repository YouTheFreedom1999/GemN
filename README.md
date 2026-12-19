# GemN

用 Rust 编写按拍工作的硬件模拟器。模型负责寄存器、握手、队列和仲裁，内核按事件唤醒模块，支持同一套代码切换单线程、按 Chip 并行和按 Core 并行。

[框架介绍](doc/INTRO.md) · [内核设计与取舍](doc/INTERNALS.md) · [API 速查](doc/API.md) · [仿真调试与验收](doc/DEBUG.md) · [AI 建模指南](docs/AI建模指南.md) · [TLA+ 建模规范](doc/TLA.md) · [架构设计](docs/架构设计.md) · [验证结果](docs/扩展验收.md)

## 1　运行第一个例子

准备 Rust stable 和 Cargo，使用 edition 2024。克隆私有仓库需要相应 GitHub 访问权限。已在仓库根目录时直接执行最后一行。

```sh
git clone https://github.com/YouTheFreedom1999/GemN.git
cd GemN
cargo run --locked --example forwarder
```

[forwarder.rs](examples/forwarder.rs) 包含一个发送 FIFO、一个限速出口和一个接收模块。包 10 在时刻 0 发出，包 20 在时刻 1 遇到反压。模型在时刻 2 被自动唤醒并重试。两包分别在 9、11 到达。程序用同一份输入检查单域、多域单线程和双线程，成功时打印以下内容。

```text
Packet 10 at 9, packet 20 at 11. All three traces match.
```

## 2　接入自己的 Rust 工程

在 GemN 同级目录创建应用，例如运行 `cargo new --edition 2024 my-sim`。在 `my-sim/Cargo.toml` 的已有依赖区加入下面一行。

```toml
gemn = { path = "../GemN" }
```

核心库只依赖 Rust 标准库。若要从 TOML 读入硬件和运行选项，将上面一行改为 `gemn = { path = "../GemN", features = ["config"] }`。可以把下节代码或 [完整双模块示例](examples/forwarder.rs) 放入应用的 `src/main.rs`，在应用目录执行 `cargo run`。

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

| 建模动作 | 对应接口与约定 |
|---|---|
| 启动 | `setup` 里声明 `clock(P)`。首次从外部输入启动可省略 `start()`，初始已有内部任务时显式启动 |
| 计算同拍信号 | `s.output(out, &[input])` 声明每个输出的依赖，`comb` 纯计算。`s.sensitive(input)` 在初值和变化时唤醒时序逻辑 |
| 更新状态 | `tick` 读取稳定的 `ctx.pin` 和旧寄存器。每个 `Reg` 要列入 `registers!`，拍末统一提交。普通字段和组件操作立即生效 |
| 等待或续跑 | 输入自动唤醒。内部流水线还可推进时用 `ctx.keep_active()?` 或 `active()`。等外部资源时订阅恢复条件 |
| 处理纯事件 | 不声明时钟，使用 `on_event`。零延迟消息进入同一时间的下一轮 |
| 确认完成 | `finish` 检查待发 FIFO、未完成事务和额度。返回 `Error::Model` 时写明实例、包号、端口和相关时间 |

`Tick` 是全局时间单位。`Event.at` 保留到达时间，`ctx.now()` 是回调时间。周期为 4 的模块在时刻 4 一次处理时刻 1、3、4 到达的消息。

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

- **同拍信号** 用 `sim.wire(src, out, dst, input)?`。两端必须同时钟，依赖图必须无环。Wire 和最小延迟为零的消息边会强制合域。`strict: true` 遇到这种跨域边时直接报错。
- **限速消息** 用 `Link::limited(7, 4)`。发送 8 字节占用 2 个时间单位，再传播 7。`ctx.try_send_bytes(0, 8, msg)?` 成功才出队、扣额度，忙时返回原包。`s.watch_link(0)` 让发送端在恢复时自动唤醒。远端额度由独立反馈 Link 和用户协议维护。
- **线程分配** 默认按 Chip 划域、1 个工作线程。`Core` 按芯片号和核号组合划分，`Depth(n)` 按路径前 n 段划分。域可多于线程。运行前用 `sim.plan(&opts)?` 查看 `domains`、`assignment` 和 `merges`。一次 `run` 消耗一个模拟器实例，每种配置都重新建模。

![同一组模块按单域、芯片、核三种方式分配到工作线程](doc/gemn-overview.svg)

## 5　用 TOML 装配系统

硬件描述交给 `gemn::assembly::System::parse`，用 `system.build` 按 `kind` 实例化 Rust 模型。运行选项由 `Options::from_toml` 单独读取。把下面的内容存成仓库根目录的 `run.toml`。

```toml
partition = "core"
workers = 4
mapper = "balanced"
transport = "direct"
synchronizer = "hierarchical"
trace = true
```

```sh
cargo run --locked --features config --example assembly -- run.toml
```

此命令使用示例自带的 48 片环网和 64 片网格，分别核对 1,440 与 3,520 条事件。要传入自定义硬件文件，在命令末尾追加 `hardware.toml`。文件示例、模板展开和特殊接线见 [系统装配](docs/系统装配.md)。

## 6　按任务查找示例

| 需要实现的行为 | 直接阅读 |
|---|---|
| 寄存器、定时器和同拍握手 | [clocked.rs](examples/clocked.rs) · [handshake.rs](examples/handshake.rs) |
| 单槽额度、反压和重试 | [credit.rs](examples/credit.rs) · [标准组件](docs/标准组件.md) |
| 轮询、多播原子授权、丢失反馈定位 | [双出口 Router](tests/router_flow.rs) |
| 分层窗口、跨组交付、不同线程分配 | [并行运行](docs/并行运行.md) · [压力测试](tests/parallel_stress.rs) |
| 用独立逐拍模型核对事件驱动结果 | [参考模型](tests/model_oracle.rs) · [TLA+ 实验](formal/README.md) |
| 调整线程数、暂停时查状态或增补输入 | [Session](doc/session.md) · [外部输入](doc/external.md) |
| 长时间运行中捕获短暂异常 | [Trace 导出](doc/trace.md) · [触发器](doc/DEBUG.md) · [Linux 检查点](doc/checkpoint.md) |
| 让 AI 控制模拟器 | [控制示例](examples/control.rs) · [CLI 与 MCP](doc/adapter.md) |

## 7　调试与回归

先核对单域手算时序，再比较多域单线程和并行模式的回调批次、轨迹、结束时间和最终状态。`Options.trace = true` 留下完整载荷，用于逐条对照。长跑可启用可选功能 `trace`，用 `TraceConfig::ring` 保留近期记录，或只把目标节点的交付分块写入文件。空输入时钟沿另查 `stats[].ticks`。用 `max_events` 限制全局预算，`max_rounds` 防止同拍零延迟循环。

**试一次断点调试。** 在仓库根目录执行下面的命令。第一个模块在第 0、4 拍各处理一个包。先单步，再把两个域交给一个线程。第二个包触发断点，返回 `tick=4` 和 `now=5`，表示已执行完第 4 拍。最后查这一段历史。

```sh
cargo build --locked --features trace,rpc --example control
python3 scripts/gemn_control.py --cli -- target/debug/examples/control <<'EOF'
trace_ring capacity=64
step
resize workers=1
run_until_hit node=0 field=count value=2 end=8
inspect node=0
trace_query node=0 start=0 end=5
EOF
```

全量回归在仓库根目录执行。Python 适配器测试使用上面构建的可执行文件。

```sh
cargo test --locked --all-targets
cargo test --locked --all-features --all-targets
cargo test --locked --all-features --doc
cargo test --locked --release --all-features --all-targets
GEMN_STRESS_SEEDS=256 cargo test --locked --release --all-features --test parallel_stress
cargo run --locked --release --example scale
python3 scripts/test_control.py -v
```

用 `RUST_BACKTRACE=1 cargo test --test regression p06 -- --nocapture` 可查看故障注入的调用栈。要逐拍调试，运行 `cargo build --example clocked` 和 `rust-lldb target/debug/examples/clocked`，对 `clocked::Pipe.*tick` 下正则断点。

当前支持单机静态拓扑。`sim.run(options)` 一次跑完。`sim.start(options)` 返回可暂停的 `Session`，可以在安全边界用 `resize` 或 `remap` 重新分配完整域。真实跨时钟协议需由模型实现。合成流量的性能不能直接外推到真实芯片负载。

## 8　后续 Feature

### 通用远程计算任务管理工具（已规划，尚未实现）

在笔记本上开发，由开发者或 AI Agent 通过统一的命令行工具把任务提交到计算服务器。工具独立于 GemN 内核，供 GemN 仿真与回归、RTL 仿真、TLA+ 形式化验证等项目共用。

- **首版建议**　通过 SSH 和 rsync 同步指定源码、配置与输入，支持未提交的本地修改。每个任务使用独立目录，在服务器上编译并后台执行。
- **任务管理**　提交后返回任务 ID。支持列出任务、查询状态、查看日志、取消任务、取回结果。提供机器可读的状态、退出码和产物路径，便于 AI 自动跟进。
- **后续扩展**　支持多台服务器、资源申请、任务排队和自动选机，按需接入 Slurm。调度单位是独立任务，单次 GemN 仿真跨机执行另行设计。

**首版验收建议**　从笔记本同时提交两份不同版本的任务，断开 SSH 后任务继续运行。重连后按 ID 取消其中一个，另一个应正常完成，并能取回对应版本的日志、退出码和结果，两个任务互不覆盖。
