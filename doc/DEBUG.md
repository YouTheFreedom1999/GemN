# GemN 字段观察与条件断点

假设一个 Router 偶发卡死。我们想知道它在哪一拍停止发包、当时还有多少额度、最后一次发送被谁挡住。长仿真先留每个线程最近的一小段历史。条件命中后停在安全边界，看字段、查历史。要还原更早的过程，重跑同一组输入，或从之前保存的 Linux 检查点回放。

想先试操作，直接跑 [命令行示例](adapter.md)。只需调整工作线程时，看 [分段运行](session.md)，模型无需增加调试代码。

## 1　控制和记录各做什么

```mermaid
flowchart TB
    H["Rust 主程序 / CLI / MCP"] --> S["Session · 决定下一段跑到哪里"]
    S --> W["Worker · 执行所属域的模型与消息"]
    W --> E["发送、交付、忙、定时器、自定义事件"]
    W --> F["同拍轮次结束或寄存器提交后读取字段"]
    E --> T["按通道过滤 · 本线程缓存或写盘"]
    F --> T
    E --> C["断点单独收集订阅项"]
    F --> C
    C --> B["所有 Worker 停稳 · 按 Tick 合并判断"]
    B -->|"未命中"| S
    B -->|"命中"| A["返回命中拍与暂停边界"]
    T --> Q["查询时归并各分片"]
    A --> H
    Q --> H
```

`Session::now()` 是尚未执行的第一拍。`run_until(10)` 会留下第 10 拍。停稳后可以读字段、查[已保留的 Trace](trace.md) 或从[检查点](checkpoint.md)重放。

## 2　让一个模型可观察

下面用 `trace` 功能跑一个最小模型。计数器在第 0、4 拍各收一次消息。我们只保留最近 16 条记录，等计数变为 2 时停下。可用 `cargo test --locked --features trace --doc` 运行这个例子。

```rust
use gemn::{Context, Error, Event, GemModel, Model, Options, Placement, Simulation};
use gemn::trace::{Filter, TraceConfig};
use gemn::trigger::{Precision, Trigger};

gemn::trace_define! { Accepted { packet: u8, count: u64 } }

#[derive(GemModel)]
struct Counter {
    count: u64,
    #[writable]
    enabled: bool,
}

impl Model<u8> for Counter {
    gemn::schema!();
    fn on_event(&mut self, ctx: &mut Context<u8>, batch: &[Event<u8>]) -> Result<(), Error> {
        if self.enabled {
            for e in batch {
                self.count += 1;
                gemn::trace!(ctx, 1, Accepted { packet: e.payload, count: self.count })?;
            }
        }
        Ok(())
    }
}

fn main() -> Result<(), Error> {
    let mut sim = Simulation::new();
    let id = sim.add("chip0.router", Placement::new(0, 0), Counter { count: 0, enabled: true });
    sim.inject(id, 0, 0, 7)?;
    sim.inject(id, 0, 4, 8)?;
    let mut s = sim.start(Options::default())?;
    let mut cfg = TraceConfig::ring(16);
    cfg.max_level = 1;
    s.set_trace(cfg)?;

    let mut rule = Trigger::when(id, "count", 2);
    rule.precision = Precision::Exact;
    let hit = s.run_until_hit(20, &rule)?.unwrap();
    assert_eq!((hit.tick, hit.paused_at), (4, 5));
    assert_eq!(s.inspect(id)?["count"].value, 2);
    let rows = s.trace_snapshot()?.query(&Filter {
        kinds: vec!["Accepted".into()], fields: vec![("packet".into(), 8)],
        ..Filter::default()
    })?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].now, 4);
    assert_eq!(s.resume()?.events, 2);
    Ok(())
}
```

**字段。** `#[derive(GemModel)]` 生成访问器，`gemn::schema!()` 把它们接到 `Model`。时钟模型仍需 `registers!` 提交寄存器。无符号整数、布尔、寄存器、数组和常用组件可直接观察。复杂对象用 `#[inspect(skip)]` 跳过，或手写 `Model::inspect`。保持名字唯一、字段集合稳定，读取不应改变状态。`state` 在本通道首次采到模块时给出基线，之后只记变化，空闲模块不会逐拍输出。

**修改。** 派生字段默认只读。给标量加上 `#[writable]` 后，可在暂停点调用 `s.modify(id, "enabled", 0)?`。该标记不带参数，下面的误写会在编译时被拒绝。

```compile_fail
#[derive(gemn::GemModel)]
struct Pin {
    #[writable(false)]
    high: bool,
}
```

成功后 `s.edits()` 记录写入前和写完回读的值，时钟模型会在下一个合法沿唤醒。手写 `debug_write` 要先校验再修改，返回错误时必须保留原值。写入时发生 panic 或写完无法回读，框架会阻止会话继续推进。直接写会改变当前会话，试验性修改请在重建的副本或独立回放分支做。

**自定义事件。** 也可对具名结构体使用 `#[derive(gemn::Trace)]`，用 `ctx.trace(event)?` 立即记录。构造开销高时用 `trace!`，过滤命中后再计算字段，表达式要避免副作用。默认构建会移除 `trace_define!` 和 `trace!` 埋点。等级过滤和事务因果关系见 [Trace](trace.md)。

## 3　命中和暂停为什么可能相差几拍

```text
全局 Tick      100 101 102 103 104 105 106 107 108 109 │110
A.high          1   1   1   1   0   0   0   0   0   0  │
B.high          0   0   1   1   1   1   0   0   0   0  │
A 与 B 同时成立          ↑   ↑                          │
                     首次命中                         窗口结束
```

`Trigger::when(a, "high", 1).and(b, "high", 1)` 要求同一拍结束时两个条件同时成立。不同域同拍的字段变化全部合并后才判定。若 `duration = 2`，连续两拍成立，首次满足在 103。空闲拍也算持续时间。一次调用只返回首个命中，再次调用重新计时。

| 模式 | 窗口在 110 结束时会怎样 | 适用场景 |
|---|---|---|
| `Sampled` | 只看 109 拍末，漏掉脉冲 | 只关心停下时的字段值。仅支持状态条件，持续时间为 1 |
| `Accurate` 默认 | `tick=102`，`paused_at=110`，读到的是 109 拍末状态 | 确认是否发生、何时发生。专用观察记录独立于普通 Trace 的覆盖和丢弃策略 |
| `Exact` | `tick=102`，`paused_at=103`，两字段仍为 1 | 必须现场读状态或操作分支。逐个有工作发生的时间点推进，性能代价最大 |

`quantum` 默认 1024，限制一次观察段的工作跨度，空闲区间可以跳过。若条件在空闲期内满足，`Accurate` 仍在命中所在的观察段末暂停，保证 `1 ≤ paused_at - tick ≤ quantum`。准确模式的临时内存随段内订阅事件数、状态变化数增长。高频事件建议缩短观察段。普通环形缓冲可能已覆盖触发前记录，断点命中无法补回这段历史。

- 要捕捉某类动作，使用 `Trigger::on(id, "busy")` 或自定义事件，`rule.fields.push(("packet".into(), 8))` 可限定该事件的具名字段。动作可以和状态相与，不支持对瞬时事件设置持续拍数。
- 要在断点执行动作，使用 `run_triggered(end, &rule, |s, hit| { ... })`。回调在所有 Worker 返回后执行一次，可读状态、导出历史、切换通道或保存检查点。需要更早的现场时，先选 `before_or_at` 找到旧快照，再用精确模式重放。

复测短脉冲和采样边界见 [逐拍对照](../tests/trigger_oracle.rs)，其他调试用例和验证范围见 [验收与回归](VALIDATION.md)。
