# GemN Rust API 速查

[运行第一个模型](../README.md) · [AI 建模指南](../docs/AI建模指南.md) · [架构设计](../docs/架构设计.md) · [扩展验收](../docs/扩展验收.md)

默认从 `gemn` 根导入类型和 `registers!` 宏。标准组件在 `gemn::components`，系统描述在 `gemn::assembly`。仅解析或导出 TOML 时需要 Cargo 的 `config` 功能。完整类型签名可用 `cargo doc --locked --all-features --no-deps --open` 查看。

## 1　先选接口

| 需要表达的行为 | 入口 | 何时可见 |
|---|---|---|
| 同拍组合依赖 | `sim.wire`、`Setup::output`、`Model::comb` | 同时钟、同域的当前沿，组合值稳定后进入 `tick` |
| 时序状态 | `Reg<T>`、`registers!`、`Model::tick` | 本沿读旧值，拍末提交 |
| 消息或反向反馈 | `sim.connect`、`Link`、`ctx.send_bytes` | 到达时间由传输决定，时钟接收端再对齐到采样沿 |
| 按事件处理 | `Model::on_event` | 同一时间、轮次、目标的消息一次交付 |
| 内部推进或超时 | `active`、`keep_active`、`after_cycles`、`at` | 续跑只请求下一沿，定时器追加带载荷的事件 |

**分段控制**　`sim.start(options)?` 返回 `Session<M>`，`run_until(t)?` 执行到 t 之前，`step()?` 走一拍，`resize(n)?` 调整工作线程，`resume()?` 跑至结束并返回 `Report<M>`。见 [完整控制 API](session.md)。

**时间单位**　`Tick = u64` 是全局整数时间。周期为 P 的模块在 0、P、2P… 采样。到达时刻 t 对应的采样沿为 `ceil(t / P) × P`。例如 P 为 4，到达时刻 9、11 的两包同在 12 采样。各包的 `Event.at` 保留 9、11，回调中的 `ctx.now()` 是 12。

**编号与载荷**　`NodeId = usize` 按实例注册顺序分配，`Port = u16`。同一 `Simulation<M>` 的消息共用载荷类型 M，多种消息可用枚举区分。运行需要 `M: Send`，不要求 `Clone`。回调拿到借用的事件切片，若要保留收到的数据，需自行复制、克隆或保存可复用的句柄。

## 2　实现 Model

[Model 定义](../src/lib.rs) · [时钟和组合图](../src/clock.rs) · [同拍握手](../examples/handshake.rs)

`Model<M>: Send`。以下表格省略生命周期。本文用单参数 `Result<T>` 表示 `Result<T, gemn::Error>`，代码里应写完整类型。回调中的 `ctx` 为 `&mut Context<'_, M>`，`batch` 为 `&[Event<M>]`。

| 方法 | 调用时机及返回 |
|---|---|
| `setup(&self, s: &mut Setup)` | 注册实例时调用一次。配置时钟、组合输出和唤醒条件 |
| `comb(&self, out: Port, pins: &Pins, batch) -> Result<u64>` | 纯计算一个输出。读拍初状态、当沿消息和已声明的组合输入。无变化时可能跳过求值 |
| `tick(&mut self, ctx, batch) -> Result<()>` | 有时钟时，每个活跃沿至多一次。所有同沿消息都保留，批次可以为空。默认转调 `on_event` |
| `on_event(&mut self, ctx, batch) -> Result<()>` | 未声明时钟时调用。零延迟消息在同一时刻的下一轮交付。默认实现被调用时报告缺少回调 |
| `commit(&mut self)` | 所在域本沿的全部时序回调完成后，为执行了 `tick` 的模型提交寄存器。通常由宏生成 |
| `active(&self) -> bool` | 每次时序提交后检查。返回真请求下一沿，默认假。初始已有任务时另用 `start()` |
| `finish(&self) -> Result<()>` | 内核检查任务排空和事件计数后调用。检查未发包、丢失的额度、重复事务等，发现异常返回 `Error::Model` |

### Setup、Pins 和 Reg

| 调用 | 行为及约束 |
|---|---|
| `s.clock(period)`、`s.start()` | 正周期只能声明一次。可选的 `start` 请求时刻 0 的回调。其余 Setup 声明均要求时钟 |
| `s.output(out, &[i, j])` | 每个组合输出声明一次。只依赖自身状态或消息时传 `&[]`。依赖按输出端口做拓扑排序，环路会阻止启动 |
| `pins.get(i)?`、`ctx.pin(i)?` | 均返回 `u64`。前者在 `comb` 中仅能读取当前输出声明的依赖，后者在 `tick` 中读取已稳定的输入 |
| `s.sensitive(i)` | 输入 i 的初值或变化唤醒 `tick`。单独使用 `output` 只声明求值依赖 |
| `s.watch_link(out)` | 订阅已连接的出口。限速链路从忙恢复时，在第一个可采样沿唤醒。远端额度需单独接收 |
| `Reg::new(v)`、`reg.read()`、`reg.get()` | 初值为 v。`read` 需要 `T: Copy`，`get` 返回 `&T` |
| `reg.write(v)`、`registers!(a, b);` | 写暂存值，同一字段最后一次写生效。在 `impl Model` 中列出所有待提交字段。漏列的字段不会自动提交。普通字段立即修改 |

### 一个可执行的时序检查

周期为 4，初始预约的两条通知在同一沿采样。这里同时核对到达时刻、实际回调次数和提交后的状态。

```rust
use gemn::{Context, Error, Event, Model, Options, Placement, Reg, Setup, Simulation, registers};

struct Counter(Reg<usize>);
impl Model<()> for Counter {
    registers!(0);
    fn setup(&self, s: &mut Setup) {
        s.clock(4);
        s.start();
    }
    fn tick(&mut self, ctx: &mut Context<()>, batch: &[Event<()>]) -> Result<(), Error> {
        if ctx.now() == 0 {
            ctx.at(9, ())?;
            ctx.at(11, ())?;
        } else {
            assert_eq!(ctx.now(), 12);
            assert_eq!(batch.iter().map(|e| e.at).collect::<Vec<_>>(), [9, 11]);
            self.0.write(self.0.read() + batch.len());
            assert_eq!(self.0.read(), 0);
        }
        Ok(())
    }
    fn finish(&self) -> Result<(), Error> {
        assert_eq!(self.0.read(), 2);
        Ok(())
    }
}

fn main() -> Result<(), Error> {
    let mut sim = Simulation::new();
    sim.add("chip0.counter", Placement::new(0, 0), Counter(Reg::new(0)));
    let report = sim.run(Options::default())?;
    assert_eq!((report.events, report.stats[0].ticks, report.last_tick), (2, 2, 12));
    Ok(())
}
```

## 3　收发消息和预约时间

[Context 与 Link](../src/link.rs) · [反压示例](../examples/forwarder.rs) · [双出口授权](../tests/router_flow.rs)

`Event<M>` 的字段按 `(at, round, dst, src, out, seq, input)` 构成稳定排序键，`payload: M` 为载荷。初始注入的 `src` 为 `None`，同一时间、轮次、目标下优先于模型发送的消息。模型发送的 `src` 为 `Some(NodeId)`，`seq` 是源实例内的序号。本地定时器的来源是自己，若同时存在自环 Link，请用消息类型或输入口区分。

| Context 调用 | 返回及时间语义 |
|---|---|
| `id()`、`now()`、`round()`、`period()` | 依次为实例 ID、当前 Tick、当前轮次 `u32`、本地周期。按拍回调轮次为 0，事件模式周期按 1 计算 |
| `keep_active()?` | 仅时钟模型可用。请求下一沿，无消息、无载荷。同沿多个唤醒请求合并 |
| `after_cycles(n, msg)?` | 给自己输入 0 发送事件，时间为 `now + n × period` |
| `at(t, msg)?`、`after(dt, input, msg)?` | 前者用绝对时间和输入 0，后者用相对 Tick 和指定输入。时钟模型只接受未来时间，事件模型可预约当前时间的下一轮 |
| `ready(out)?`、`ready_at(out)?` | 分别返回是否可发送、最早可用的绝对 Tick。已空闲时返回当前时间 |
| `send(out, msg)?`、`send_bytes(out, bytes, msg)?` | 前者按 1 字节计。后者要求正的 `u64` 字节数。成功返回 `()`，忙时返回 `Error::Busy` 且不退回载荷 |
| `try_send_bytes(out, bytes, msg)` | 完整类型为 `Result<Result<(), M>, Error>`。`Ok(Ok(()))` 表示接受，`Ok(Err(msg))` 表示忙并退回原包，`Err(e)` 表示调用错误 |

**发送原则**　出口接受后才出队、扣额度或移动仲裁指针。忙时不会预约未来发送，也不消费序号。使用 `ctx.try_send_bytes(...)?.is_ok()` 适合队首仍保留原值的场景。若载荷已移出队列，必须接住内层 `Err(msg)` 并保存原包。

| Link 构造 | 出口占用与到达 |
|---|---|
| `Link::new(d)` | 只计传播延迟 d，没有序列化占用。事件模型可用 d 为 0 的 Link，时钟模型对外消息必须有正的最小延迟 |
| `Link::limited(d, r)` | r 为每 Tick 字节数，必须大于 0。占用 `ceil(bytes / r)` 个 Tick，发送后经过占用时间再加 d 到达。最短延迟为 `1 + d` |

## 4　组装 Simulation

[直接组网](../src/lib.rs) · [系统描述](../src/assembly.rs) · [TOML 前端](../src/config.rs)

| 调用 | 返回及约束 |
|---|---|
| `Simulation::<M>::new()` | 构造空系统。可先注册模型，再接线、注入和预检 |
| `sim.add(name, Placement::new(chip, core), model)` | 返回 `NodeId`。位置字段均为 `u32`。名称用点分层，路径唯一且各段非空。模型满足 `Model<M> + 'static` |
| `sim.connect(src, out, dst, input, link)?` | 一个消息出口只接一条有向 Link，多个发送方可共用目标输入。反馈另接反向 Link |
| `sim.wire(src, out, dst, input)?` | 组合信号可扇出，每个输入仅一个驱动。消息和 Wire 的端口编号独立。`WireEdge` 用上述四个编号表示一条边 |
| `sim.inject(dst, input, at, payload)?` | 在运行前按绝对 Tick 注入消息，轮次 0，同目标同时间按注入次序排序 |
| `sim.plan(&opts)?` | 返回 `Plan`，预检组合图、归属和映射，保留模拟器实例 |
| `sim.run(opts)?` | 消耗模拟器和选项，返回 `Report<M>`。切换配置时按相同顺序重新建模和注入 |

### System 和 TOML

`assembly::System` 是可重用的展开清单。用 `System::default()` 后填充 `nodes`、`links`、`wires` 三个向量。

- `NodeSpec::new(name, kind, placement)` 定义路径、类型和位置。`params` 是 `BTreeMap<String, u64>`，由工厂解释。
- `LinkSpec` 含 `from, out, to, input, latency, bytes_per_tick`，其中端点为名称，最后一项是 `Option<u64>`。`WireSpec` 只需要前四项。
- `system.validate()?` 校验清单，`system.id(name)?` 查询 ID。`system.build(factory)?` 返回全新 `Simulation<M>`。工厂依次接收 `&NodeSpec`，返回 `Result<Box<dyn Model<M>>, Error>`。时钟和组合依赖由后续 `plan` 或 `run` 校验。

开启 `config` 后可用 `System::parse(text)?`，也可用别名 `gemn::config::Topology`。`parse_with_limit(text, n)?` 指定展开预算，默认 1,000,000 项，节点、连线、覆盖和 Wire 均计入。硬件用 `[[nodes]]`、`[[links]]`、`[[wires]]` 声明，`[grid]` 配合 `{chip}` 和 `{core}` 展开。消息连接支持 `pair`、`ring`、`mesh`，网格的 `columns` 必须整除芯片数。显式 `replace = true` 只接受具体端点，每个出口最多覆盖一次。参见 [配置样例](../docs/系统装配.md)。

## 5　运行选项与结果

[分域和映射](../src/plan.rs) · [运行与统计](../src/runtime.rs) · [并行策略](../docs/并行运行.md)

`Options::default()` 按 Chip 分域，用一个工作线程。要建立单域基准，显式选择 `Partition::Single`。开启 `config` 后，运行选项用独立的 `Options::from_toml(text)?` 读取。

| 字段 | Rust 默认值 | 用法与 TOML 取值 |
|---|---|---|
| `partition` | `Partition::Chip` | `Single`、`Chip`、`Core` 对应 `"single"`、`"chip"`、`"core"`。按核使用片号和核号。按前 n 段路径用 `Depth(n)`，TOML 可只写 `depth = 2` |
| `groups` | 空 | `Vec<Vec<String>>`，每组可含多个路径或子树，匹配整段。不能重复选中实例。单域基准仍保持一个域 |
| `strict` | `false` | 跨域 Wire、最小延迟为零的 Link 默认强制合域。设为真则拒绝这种划分 |
| `workers` | `1` | 正整数。非空系统最多分配到最终域数。每个域只归一个工作线程 |
| `mapper` | `Mapper::Balanced` | `"balanced"` 综合负载和通信，`"round_robin"` 轮转。`Mapper::Manual(ids)` 对应 `assignment = [0, 1, 0]` 等，按合域后的域号逐个指定从 0 开始的线程号 |
| `profile` | `Profile::default()` | 从上轮完整轨迹或手工权重构造，单独赋给 `opts.profile` |
| `transport` | `Transport::Direct` | `"direct"` 按方向双缓冲传输，`"central"` 集中转发 |
| `synchronizer` | `Synchronizer::Hierarchical` | `"hierarchical"` 两级同步，`"global"` 全局窗口 |
| `trace` | `false` | 保存全部已交付事件，长跑注意内存 |
| `max_rounds` | `1024` | 正的 `u32`，每个时刻允许的轮次从 0 到上限减 1 |
| `max_events` | `u64::MAX` | 全局执行预算。每次时序或事件回调消耗 `max(1, batch.len())`，可用于限制空输入自唤醒 |

**复用负载统计**　`Profile::from_trace(&report)?` 要求完整轨迹。`work` 按实例名累计收到的事件，含定时器。`traffic` 按 `(源实例名, 输出口)` 统计发往其他实例的消息。未提供的权重按 1 计算。空拍和复杂回调的成本需自行估计。开启 `config` 后用 `profile.to_toml()?` 和 `Profile::from_toml(text)?` 单独存取。

| 读取项 | 含义 |
|---|---|
| `report.plan` | `Plan` 的 `names[id]` 和 `domains[id]` 分别为路径和域号。`assignment[域号]` 是线程号，`groups[域号]` 是同步组号，`workers` 为实际工作线程数 |
| `plan.merges`、`edges`、`window` | 导致合域的端口四元组、跨域边的源域与目标域及最小延迟、全局最小跨域延迟。无跨域边时 `window` 为 `None` |
| `report.events`、`trace`、`last_tick` | 交付事件数、按稳定键排序的 `Vec<Event<M>>`、最后一次时序或事件回调时刻。关闭轨迹时向量为空。无回调时末时刻为 0 |
| `report.windows`、`outer_windows`、`cross_events` | 各组内窗口总数、全局外窗口数、所有跨域消息数。跨域包含同一线程负责的不同域 |
| `report.stats[线程号]` | `WorkerStats` 的 `events` 计事件，`batches` 计两种回调总次数，`ticks` 仅计时钟回调，`last_tick` 计最后回调时刻。`active` 和 `waiting` 是主机执行与等待耗时，类型为 `Duration` |

### 调试与外部输入

| 功能 | API | 约束 |
|---|---|---|
| 字段检查 | `s.inspect(id)?`、`s.modify(id, name, value)?`、`s.edits()` | 默认只读。手写 `Model::inspect/debug_write` 或在 `trace` 下用 `GemModel` 和 `schema!` |
| 采集与查询 | `s.set_trace(cfg)?`、`set_traces`、`trace_snapshot`、`close_trace`、`report.recording.query(&filter)?` | [trace](trace.md) 功能。与 `Options.trace` 独立。启用时 `Event` 多一个诊断字段 `transaction`，手工构造事件时要补上 |
| 状态或事件断点 | `Trigger::when`、`Trigger::on`、`s.run_until_hit(end, &rule)?`、`run_triggered` | [示例](DEBUG.md)。`Hit.tick` 表示条件成立的拍，`Hit.paused_at` 是恢复起点 |
| 控制接口 | `rpc::request`、`rpc::serve` | [rpc](adapter.md) 功能，权限由宿主指定。`ReadOnly` 仅查询，`Control` 可运行和调整记录，`Editable` 额外允许已授权的字段写入 |
| 快照 | `checkpoint::Catalog`、`Checkpoints::save`、`replay` | [保留策略](checkpoint.md) 默认可用，进程快照需 Linux 独立程序和 `fork` 功能 |
| 外部输入 | `External::register`、`advance`、`records` | [时间契约](external.md) 只对通过该适配器的推进生效 |

## 6　可选标准组件

[组件源码](../src/components.rs) · [时序和示例](../docs/标准组件.md)

通过 `gemn::components` 导入。组件方法立即更新本地状态，不会安排回调。先读旧状态，完成决策后每沿推进一次。需要继续工作时显式安排唤醒。

| 组件与主要方法 | 返回与边界 |
|---|---|
| `Fifo::new(depth)?` | `len()`、`is_empty()`、`is_full()` 查看占用。`front()` 借用队首，`push(v)?` 入队，`pop()` 返回 `Option<T>`。`step(pop, push)?` 原子执行出入并返回原队首或 `None`，满可换头，空时不能直接取走新写值 |
| `Credit::new(capacity)?`、`with_balance(capacity, balance)?` | 前者初始满额。`available()`、`balance()` 查询可用性和余量。`step(returned, spent)?` 先返还再扣减，越界保持原值。单项可用 `restore(n)?` 或 `consume(n)?` |
| `ReadyValid::<T>::default()` | `offer(v)` 已占用时返回 `Err(v)`。`valid()`、`payload()` 只读。`transfer(ready)` 在握手成功时返回 `Some(v)` 并清空 |
| `Pipeline::new(depth)?` | `is_empty()` 查询是否空闲，`output()` 看末级，`input_ready(ready)` 查能否推进。`step(input, ready) -> Result<Option<T>, T>`，输出阻塞时整线停顿，新输入通过 `Err(v)` 退回 |
| `Sram::new(words, initial)?` | `T: Clone`。`step(read, write)?` 接收 `Option<usize>` 和 `Option<(usize, T)>`，同址读旧值。先读 `output()` 再推进，推进后得到下一拍输出。地址越界会取消本次操作 |
| `Arbiter::new(n, policy)?` | `Policy::Fixed` 或 `Policy::RoundRobin`。`select(&requests)?` 只查询。`step(&requests, ready)?` 返回授权输入号 `Option<usize>`，仅成功才轮转 |
| `Timer::default()` | `at(t)`、`after(now, dt)?` 写本地截止时间，后者返回绝对 Tick。另调用 `ctx.at` 预约通知。`deadline()` 查询，`cancel()` 取消本地截止时间，`fire(now)` 到期返回真并清除。旧通知可能仍会到达 |

## 7　错误处理

| `gemn::Error` 变体 | 调用方处理 |
|---|---|
| `Invalid(String)` | 检查时钟与依赖、端口、配置、时间参数或缺失的回调 |
| `Busy { node, out, until }` | `send` 或 `send_bytes` 未获准。需要保留原包时在发送前改用 `try_send_bytes` |
| `Model(String)` | 报告协议或业务不变量被破坏。建议带事务 ID、端口和期望状态 |
| `Overflow` | 检查 Tick 加法、周期换算、采样对齐、端口偏移或序号溢出 |
| `Limit(String)` | 检查零延迟循环、无限续跑和事件预算 |
| `Worker(String)` | 检查回调 panic、工作线程或停机计数异常，回到单域重放相同输入 |

调试时用 `trace: true` 比较事件和真实回调批次，在 `finish` 检查最终状态。轨迹不包含空输入沿，建议同时核对各线程 `ticks` 之和及 `last_tick`。参见 [接口误用测试](../tests/model_contract.rs) 和 [并行压力测试](../tests/parallel_stress.rs)。
