# GemN 分段运行和动态调整线程

如果只想一次跑完，沿用 `sim.run(options)?`。需要在两拍之间观察、注入输入或改变工作线程数时，调用 `sim.start(options)?` 拿到一个暂停的 `Session`。模型仍然用原来的 `Model` 接口。

## 从一条在途消息开始

下面的例子在 0 发出消息，链路延迟 7。在消息交付前将双域双线程改成双域单线程。消息仍在 7 到达，接收模块按周期 8 采样。

```rust
use gemn::{Context, Error, Event, Link, Model, Options, Placement, Setup, Simulation};

struct Source;
impl Model<u8> for Source {
    fn on_event(&mut self, ctx: &mut Context<u8>, batch: &[Event<u8>]) -> Result<(), Error> {
        ctx.send(0, batch[0].payload)
    }
}

struct Sink;
impl Model<u8> for Sink {
    fn setup(&self, s: &mut Setup) { s.clock(8); }

    fn tick(&mut self, ctx: &mut Context<u8>, batch: &[Event<u8>]) -> Result<(), Error> {
        assert_eq!((batch[0].at, ctx.now(), batch[0].payload), (7, 8, 42));
        Ok(())
    }
}

fn main() -> Result<(), Error> {
    let mut sim = Simulation::new();
    let src = sim.add("chip0.src", Placement::new(0, 0), Source);
    let dst = sim.add("chip1.dst", Placement::new(1, 0), Sink);
    sim.connect(src, 0, dst, 0, Link::new(7))?;
    sim.inject(src, 0, 0, 42)?;

    let mut session = sim.start(Options { workers: 2, ..Default::default() })?;
    session.pause_at(3)?;
    assert_eq!(session.next_due(), Some(8));
    session.resize(1)?;
    assert_eq!(session.plan().assignment, [0, 0]);
    session.run_until(8)?;
    assert!(!session.is_idle());
    session.step()?;
    assert_eq!(session.now(), 9);
    let report = session.resume()?;
    assert_eq!((report.events, report.cross_events, report.last_tick), (2, 1, 8));
    Ok(())
}
```

```text
全局 Tick     0        3             7         8             9
             发出 ──── 暂停并缩容 ──── 到达 ──── 暂停 ──采样── 暂停
             两个线程  │←──────── 一个线程负责两个域 ────────→│
                                               │←─ step() ─→│
```

## 暂停边界与调用约定

| 操作 | 语义 |
|---|---|
| `session.now()` | 首个尚未执行的全局 Tick，初值 0。`report.last_tick` 则是最后一次模型时序或事件回调的时刻 |
| `run_until(t)?`、`pause_at(t)?` | 执行到 `[now, t)` 完成后返回，绝不执行 t。第二个方法是前者的别名。时间相同不推进，早于 `now` 报错 |
| `step()?`、`run_for(n)?` | 前进一个或 n 个全局 Tick，包含空拍。执行某拍时会完成该拍所有事件轮次、采样和寄存器提交 |
| `run_interruptible(end, quantum, &handle)?` | 用 `PauseHandle::default()` 建立句柄，把克隆交给另一线程调用 `pause()`。每段结束后检查，返回真表示提前停下。空闲段可跳过，重复请求合并，尚未消费的请求保留到下次检查。其他推进方法不检查句柄 |
| `next_due()`、`is_idle()` | 下一次实际到期工作包含组合刷新和空输入唤醒。没有待办时仍可注入新消息 |
| `inject(dst, input, at, payload)?` | 仅接受 `at >= now`。追加注入沿用原有初始输入序号，按目标时钟沿采样 |
| `resize(n)?` | 按原映射策略和权重重新分配完整域。n 必须为正，实际线程数上限为域数，空系统保留一个逻辑槽位 |
| `remap(n, mapper)?` | 同时更新线程数和映射。原 `Mapper::Manual` 中若有线程号超出新范围，`resize` 会拒绝，可用 `remap(1, Mapper::Balanced)` 主动替换 |
| `resume()?` | 消耗 Session，执行至排空，核对事件总数，调用 `finish` 并返回 `Report`。仍有任务时不会提前结束 |

**时间边界看执行时刻。** `Event.at` 早于暂停点的消息仍可能在等待采样。需要执行最后一个可表示的 `Tick::MAX` 时，调用 `resume`。此时再调用 `step` 需要表示下一个全局 Tick，会报告溢出。

## 为什么能安全调整线程数

[调度器](../src/runtime/exchange.rs) 把外层窗口截到请求的暂停点，内层窗口随之截短。即使没有任何跨域链路，也会在指定位置停下。收齐所有回复并等待工作线程退出后，框架把集中转发和直连双缓冲中尚未交付的消息移入目标域队列。此时相关释放边界均已满足，事件原始到达时间保持不变。

[Session](../src/runtime.rs) 持有模型、事件堆、活跃沿、引脚、链路占用和序号。修改线程数只迁移完整域，下一次推进时重建工作线程和通信通道。实例注册顺序、仿真域和同步组保持不变，载荷无需实现 `Clone`。短距离反复单步会反复创建工作线程，吞吐测试建议一次跑完。

- **手动调整。** `resize` 和 `remap` 在暂停点显式调用。CPU 亲和性由操作系统管理。`Partition::Single` 始终只有一个域，计划中需要更多工作线程时请在启动前按 Chip 或 Core 分域。
- **统计范围。** `Report.plan` 反映最后一次映射。每次缩容时，旧线程 i 的历史统计累加到 `i % 新线程数`。跨段统计总量和完整事件轨迹保留，窗口数可因切段增加。比较不同线程布局时按事件、实际回调和最终状态验收。
- **错误处理。** 输入时间不合法、无效映射或步长溢出会拒绝该请求，原暂停状态可继续使用。执行失败时部分模型可能已经改变，不能从失败的 Session 继续跑。`max_events` 是整个 Session 的预算，暂停和调整线程不会重置它。

验收用例见 [tests/session.rs](../tests/session.rs)。在仓库根目录运行 `cargo test --locked --release --test session`，可核对四种传输与同步组合中的跨域在途消息、限速出口唤醒、组合刷新、空闲注入、预算与极限时间。

[跨时钟压力测试](../tests/parallel_stress.rs) 让四条 Credit 环路在传输中和长时间空闲后切换 3 → 1 → 4 → 1 → 2 个线程。固定两个种子，覆盖四种传输与同步组合，逐拍核对独立计算的输入批次并与单域轨迹对照。单独执行 `cargo test --locked --release --test parallel_stress migrating_credit_loops`。
