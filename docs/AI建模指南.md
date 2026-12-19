# GemN · AI 编写模拟器指南

**交付目标**　给定同一硬件、初态和输入，单域、按 Chip、按 Core 运行的事件、采样时间、授权顺序和最终状态一致。模型只描述硬件行为。线程归属和消息交换由框架处理。

[代码仓库](https://github.com/YouTheFreedom1999/GemN) · [内核架构](架构设计.md) · [测试与验收](验收方案.md) · [API 速查](../doc/API.md) · [接口源码](../src/lib.rs)

## 1　先确定模型合约

动手前给出一张端口表和一条手算时间线。确认以下五项，未确定的值在示例和结果中标为假设。

| 项目 | 最少需要写清楚的内容 |
|---|---|
| 时间 | 每个模块的周期、复位初值、延迟单位、最早能看到结果的边沿 |
| 连接 | 方向、源和目的端口、消息枚举、字节数、传播延迟、带宽、反向反馈 |
| 容量 | FIFO 深度、满时同拍出入、额度初值和归还触发点 |
| 冲突 | 每拍可发几包、候选顺序、拒绝时是否保持、多播能否拆分 |
| 完成 | 每包身份、预计目的地、应回收的额度、最终状态和期限 |

例子中的输出 0 传 8 字节包，每时间单位传 4 字节，传播 7。包 10 在 0 发出，包 20 在 1 来时出口忙。第 2 个时间单位出口恢复并重试，两包应在 9、11 到达。更复杂的协议给每个事务加 ID，不能只核对总计数。

## 2　先跑通最小系统

Rust stable，edition 2024。在仓库内新增模型可放在 `examples/`。独立工程把 `gemn = { path = "../GemN" }` 写入 `[dependencies]`，按实际目录调整相对路径。要读 TOML，给依赖加 `features = ["config"]`。运行仿真不依赖 Python。

```sh
cargo run --locked --example forwarder
cargo run --locked --example clocked
cargo run --locked --example handshake
cargo run --locked --features config --example assembly
```

[完整双模块示例](../examples/forwarder.rs) 直接演示 FIFO、反压、唤醒、事件接收和三种运行配置。这里假设新包可以当拍参与发送，所以先入队再判断队首。如果需要注册一拍，先读旧队首，再用 `Fifo::step` 一次更新。满队列允许同拍换头的场景也应使用 `step`。

## 3　实现一个模块

```text
setup 声明时钟与依赖
  ↓
收齐到期消息和零延迟轮次 → comb 按依赖求值 → tick 每个活跃模块一次
  ↑                                          ↓
跳到下次有工作的时间 ← 检查 active 和唤醒条件 ← 统一提交 Reg
  ↓
所有任务和消息耗尽 → 内核核对事件计数 → finish 检查业务状态
```

| 接口 | 约定 |
|---|---|
| `impl Model<M>` | 一个系统共用载荷类型 M。多类消息可用带字段的 enum。每个实例独占状态，回调不得依赖墙钟、全局可变值或工作线程先后 |
| `setup(&self, s: &mut Setup)` | `s.clock(P)` 设 P 大于 0，边沿为 0、P、2P…。`s.start()` 在 0 启动。无输入的初始任务要显式启动 |
| `comb(&self, out, pins, batch)` | `s.output(out, &[input])` 声明每个输出读取的组合输入。用 `pins.get(input)?`。只做纯计算，读取拍初状态和本拍消息，返回 `Result<u64, Error>` |
| `tick(&mut self, ctx, batch)` | 已声明时钟时使用。一次处理本沿全部消息，批次可空。`ctx.pin(input)?` 读取稳定的 Wire。不同触发理由合并，载荷全部保留 |
| `Reg<T>` | `Reg::new(v)` 初始化。`read()` 复制，`get()` 借用，`write(v)` 暂存。列入 `registers!(a, b);` 的字段才自动提交，同一拍最后一次写有效 |
| `on_event` | 未声明时钟时按时间、轮次和目标批量回调。零延迟消息进入同一时间的下一轮。时钟模型发出的 Link 最小延迟必须为正 |
| `active()`、`finish()` | 提交后仍有可推进的内部工作时返回真。只等外部反馈时暂停。结束时检查未发包、在途事务、重复交付、额度和流水线，异常返回 `Error::Model` |

**到达和执行可能相差一拍。** `e.at` 是消息到达时刻，`ctx.now()` 是回调时刻。周期为 4 时，时刻 1、3、4 到达的消息都在 4 采样，原时间戳保留。相同时间先按轮次处理，同一目标同一轮中初始注入优先，其后依次按来源 ID、输出口、源序号、输入口排序。需要硬件仲裁时显式实现仲裁规则。

| 等什么 | 使用哪个接口 |
|---|---|
| 消息或反馈 | `sim.inject(dst, input, at, payload)?` 提供初始输入，后续 Link 消息自动唤醒 |
| 下个沿继续 | `ctx.keep_active()?` 或 `active()`，两者都能在无消息时推进 |
| n 个本地周期后 | `ctx.after_cycles(n, msg)?`，输入 0 |
| 绝对时间 t 或相对时间 dt | `ctx.at(t, msg)?` 用输入 0，`ctx.after(dt, input, msg)?` 指定输入。时钟模型只允许预约未来 |
| 组合输入初值或变化 | `s.sensitive(input)`。输出的依赖声明用于求值，单独声明敏感输入才会唤醒时序逻辑 |
| 限速出口恢复 | `s.watch_link(out)`。空闲时间对齐到第一个可采样沿。若只缺远端额度，应等 Credit 消息 |

## 4　选择连接和组件

```text
同拍    producer ── valid, data ──→ consumer      Wire，同一时钟、同一域
                ←──── ready ──────
跨拍    Tx FIFO ── 数据 Link ────→ Rx FIFO       可跨域，发送端持有未获准的包
                ←── 额度 Link ────
```

- `sim.wire(src, out, dst, input)?` 是单驱动、可扇出的 64 位信号。框架按输出端口排序，有组合环时报告路径。双向握手成立的条件是输出依赖无环。
- `sim.connect(src, out, dst, input, Link::new(d))?` 只计传播时间。`Link::limited(d, r)` 的占用时间为 `ceil(bytes / r)`，到达时间为发送时刻加占用时间再加 d。输出口只接一条有向 Link。反向反馈另接一条。
- `ctx.send(out, msg)?` 按 1 字节发送。限速链路应写明字节数。`ctx.try_send_bytes(out, bytes, msg)?` 的内层结果为 `Ok(())` 才出队、扣额度，`Err(msg)` 表示忙并退回原包。`send_bytes` 忙时直接返回 `Error::Busy`。
- `ctx.ready(out)?` 仅表示出口空闲，远端容量由模型检查。多播先检查所有目标的 Link 和 Credit，再统一授权。显式记录每个输出的在途 ID，检查返回通知属于该事务。

| 可选组件 | 关键行为 |
|---|---|
| `Fifo<T>`、`Credit` | `step(pop, push)` 满时可换头，空时不穿透。`step(returned, spent)` 先返还再扣减，越界不修改状态 |
| `ReadyValid<T>`、`Pipeline<T>` | 未握手保持数据。流水线末端被阻塞时整体停顿，未接受的新输入退回调用者 |
| `Sram<T>`、`Arbiter` | 同址读旧值。固定优先或轮询，`select` 只读，`step` 授权成功才移动轮询指针 |
| `Timer` | 本地截止时间配合 `ctx.at`。取消或改期后旧通知仍可能到达，用 `fire(ctx.now())` 过滤 |

普通字段及组件方法立即更新。先采集旧值和候选，再做本拍决策，每个需要推进的组件只更新一次。组件没有隐式调度。详见 [标准组件](标准组件.md) 和 [双出口 Router 回归](../tests/router_flow.rs)。

## 5　装配和并行

```text
Rust 或 TOML → System 展开实例与接线 → 工厂创建模型 → Simulation
  → 检查依赖并合域 → Mapper 固定分配线程 → Synchronizer 划定窗口
  → 各域独立执行 → Transport 搬运消息 → 到达后按目标时钟采样
```

Rust 可直接调用 `sim.add`、`connect`、`wire`。TOML 用 `gemn::assembly::System::parse`，再用 `system.build` 按 `kind` 创建模型。配置支持 `{chip}`、`{core}`、ring、mesh。每个输出最多显式覆盖一次，原声明仍须合法。硬件配置和运行选项分开存放，详见 [系统装配](系统装配.md)。

将下列内容保存为 `run.toml`，执行 `cargo run --locked --features config --example assembly -- run.toml`。用 `Options::from_toml` 读取，应用层将它传给 `sim.plan(&opts)?` 和 `sim.run(opts)?`。每次运行重新创建系统。`trace` 用于小规模对照，长跑时可关闭。

```toml
partition = "core"
workers = 4
mapper = "balanced"
transport = "direct"
synchronizer = "hierarchical"
trace = true
```

- **域**　`single` 为单域基准，`chip` 按片，`core` 按片号与核号。用 `depth = 2` 替换 `partition` 可按路径前两段划分。`groups` 可跨子树归组。Wire 和零延迟边强制合域，`strict = true` 遇冲突报错。
- **线程**　一个域由一个工作线程独占，一个线程可负责多个域。用 `plan.domains`、`assignment`、`merges` 核实最终归属。`balanced` 兼顾工作量与通信，也可用 `round_robin` 或 `assignment` 手工指定。
- **同步**　所有方向的最短跨域延迟限制安全窗口，短反馈也要计入。`global` 用全局窗口，`hierarchical` 用组内与组间两层。跨组通知要保留到外窗口结束。`central` 集中转发，`direct` 按方向双缓冲批量交接。切换策略时模型代码保持不变。

## 6　交付前验证

1. **先手算。** 用主动输入、忙时拒绝、反馈到达、同拍冲突和长空窗构造预期。先验证单域的每个重要采样沿和状态变化。
2. **再分域。** 多域 1 线程、2 线程和目标线程数分别跑。对齐完整 `trace`、`last_tick`、累计 `stats[].ticks`、实际回调批次与最终状态。空拍不在消息轨迹里。对涉及同步的模块交叉切换两种传输和两种同步。
3. **注入故障。** 至少覆盖额度丢失或重复、非法端口和队列满。提供全局 `max_events` 防止无限续跑。`max_rounds` 限制同一时刻的零延迟轮次。
4. **交付证据。** 输出模型、装配、可执行命令、确定性输入、预期与实测、失败时的第一处分歧。对比时使用相同初态和实例注册顺序。

```sh
cargo test --locked --all-features --all-targets
cargo test --locked --release --all-features --all-targets
cargo test --locked --all-features --doc
GEMN_STRESS_SEEDS=256 cargo test --locked --release --all-features --test parallel_stress
cargo run --locked --release --example scale
```

**边界**　当前实现是单机、静态拓扑、固定线程映射和最多两级同步。跨时钟的消息按接收沿采样，实际跨时钟协议需要模型自行描述。TLA+ 目前覆盖两个有界规格，反压示例另有 Rust 轨迹校验。生成新规格时参考 [TLA+ 建模规范](../doc/TLA.md) 的映射表与任务模板。

## 7　可直接给 AI 的任务模板

```text
用 GemN 实现 <模块>。先列出端口表、时钟和延迟单位、初态、容量、
仲裁和额度归还规则。列出未确认的假设，给出一条可以手算的时间线。
复用 Model、Reg、Wire、Link 和标准组件。把模型和系统装配分开。
模型只通过 Context 收发，显式定义等待条件和 finish 不变量。
先写手算断言，再用同一输入跑单域、多域单线程和多线程。
提交实现、可运行例子、故障用例、复跑命令、第一处差异和验证边界。
```
