# GemN 低开销 Trace 导出与查询

排查丢包时，先看某个 Router 在哪一拍收到包、何时获得授权、出口忙到何时。通常只需记录这些动作和少量字段。全量保留每个包的大载荷会同时增加内存、排序和写盘成本。

- 需要完整载荷、原有 `Profile::from_trace` 或逐包比对时，开启 `Options.trace`，结果在 `Report.trace`。
- 需要统计、最近一段历史或长时间导出时，启用 Cargo feature `trace`，在 [Session](session.md) 上设置采集通道。结果在 `Report.recording`，无需为载荷实现 `Clone` 或序列化。两条路径独立，默认都关闭。

## 只查一段交付记录

设建模时已用 `sim.add("chip0.router", …)` 注册节点。每次运行传入新目录，避免已有同名分片被覆盖。

```rust
use gemn::{Error, Options, Simulation, trace::{Filter, Record, TraceConfig}};
use std::path::Path;

fn deliveries<M: Send>(sim: Simulation<M>, dir: &Path) -> Result<Vec<Record>, Error> {
    let mut s = sim.start(Options { workers: 4, ..Options::default() })?;
    let mut cfg = TraceConfig::async_file(dir, 1024, 2);
    cfg.filter = Filter::subtree(s.plan(), "chip0.router")?;
    cfg.filter.kinds = vec!["delivery".into()];
    cfg.verify = true;
    s.set_trace(cfg)?;

    let out = s.resume()?.recording;
    assert_eq!((out.stats.dropped, out.stats.overwritten), (0, 0));
    out.query(&Filter { start: 100, end: Some(120), ..Filter::default() })
}
```

- **范围**　这里先采集再查询 `[100,120)`。将时间范围放进 `cfg.filter` 可直接省去其余记录。`subtree` 匹配整段路径，`chip0` 不会选中 `chip01`，未命中会报错。
- **筛选**　`nodes` 和 `kinds` 可多选，留空不限。各条件取交集。节点、时间、种类和 `cfg.max_level` 可提前筛选，事务和 `fields` 在构造记录后逐项核对。
- **等级**　`gemn::trace!(ctx, 2, Grant { packet, dest })?` 只发给允许等级 2 的通道。内置事件和未标注的事件等级为 0。等级只用于采集，不写入文件。见 [自定义埋点和触发器](DEBUG.md)。

## 一条记录说明什么

```text
t=4  发出 send          t=7  到达              t=8  接收方采样 delivery
     now=4, at=7  ──────────► 等待时钟沿 ──────────► now=8, at=7
     node=发送方         两行共用同一 event            node=接收方
```

- `event = (src, seq)` 在一次运行内标识一条消息。外部注入用 `src=None`。`round` 是事件所在的同拍轮次，`dst/out/input` 表示目标节点、源出口和目标入口。`delivery` 也包含注入和定时器到期。
- `transaction` 用于串起业务事务，`parents` 可以表示多个直接原因。单输入回调默认继承来源。批量接收、延迟转发或合并时，模型应随队列项保存来源，并在发送前用 `ctx.trace_cause(root, &parents)` 指定。该设置持续到本次回调结束或再次覆盖，见 [合并与定时转发用例](../tests/observe.rs)。缺少上下文时不能靠时间相近推断因果。
- `kind` 还包括 `timer`、`busy`、`tick`、`state` 和自定义事件。`fields` 保存具名 `u64` 字段，如 `busy.until`、`tick.batch`。`state` 记录可观察字段的值变化。包号、虚通道、仲裁结果等可以通过自定义事件显式写出。记录字段只用于诊断，模型行为不要依赖采集是否启用。

## 选择通道和溢出策略

下表的容量按每个工作线程、每个通道计算。`set_traces(vec![...])` 可以组合通道。多个通道命中同一记录会分别计入，`TraceOutput` 汇总所有通道，查询不会自动去重。

| `TraceConfig` | 适用场景 | 满载时 |
|---|---|---|
| `stats()` | 统计每个节点、种类的次数 | 仅更新 `counts`，不保留明细 |
| `ring(n)` | 排查触发前发生了什么 | 默认 `Overwrite` 淘汰最早写入的行，也可丢弃或聚合新行 |
| `memory()` | 小规模回归 | 保留全部命中行，内存随记录数增长 |
| `file(dir, n)` | CPU 紧张，允许同步写盘 | 每 n 行一块，写完继续 |
| `async_file(dir, n, q)` | 有空余 CPU，希望计算与写盘重叠 | 每分片一个后台线程，最多排队 q 块，默认 `Block` 等待。q 为 0 时同步写 |

`Drop` 丢弃新行，`Aggregate` 把丢弃行按节点、种类计数，异步文件以整块为单位处理。`accepted` 包含所有命中，`dropped` 和 `overwritten` 分别记录丢弃与覆盖数量，`loss_range` 为损失记录执行时间的最小值和最大值。环形缓冲保留各分片最近写入的 n 行，无法保证覆盖全局最近 n 个 Tick。调整线程数会复用分片，容量取决于历史峰值。

做验收时设置 `verify=true`，框架会拒绝允许丢失明细的配置。仍需核对过滤范围、记录总数和业务不变量。过滤掉的事件、未写出的载荷和中间状态无法从文件恢复。

## 数据如何落盘和读回

1. 热路径只写本线程的记录块。文件分片命名为 `trace-{shard}.gnt`，仅新建。切换通道或扩容时若遇到同名文件，保留原采集，关闭并尝试删除本批新建的分片。块内按 `(now, node, order)` 排序，`order` 是随节点迁移的局部顺序。只有断点订阅的事件不占用导出序号。整数变长编码，执行时间存块内偏移，字段名和事件名在块内复用。每块上限 64 MiB，单个名称最多 4096 字节。
2. `query` 逐块看时间范围和节点、种类位图，跳过确定无关的数据，解码后再精确筛选。各块和内存记录按相同键归并。该顺序便于跨线程比对，因果关系仍要看 `event` 和 `parents`。返回值会一次性保留全部命中行，大文件宜分时间段查询。
3. 暂停时 `s.trace_snapshot()?` 刷新写入，文件路径仍指向运行中的分片。要冻结一小段历史，可在暂停点调用 `s.trace_snapshot()?.dump(path)?`，它会读出所有保留行再写新文件。`close_trace()?` 或 `resume()?` 才会关闭分片并等待后台线程退出。应检查返回错误。
4. 离线用 `TraceOutput { files, ..Default::default() }.query(&filter)?` 读取，其中 `files` 为本次的 `Vec<PathBuf>`。另存 `plan.names`、采集配置和统计，文件只含行及块索引。`GEMNTR01` 检查格式和已提交长度，无法识别所有内容损坏。`flush` 没有执行 `fsync`，无法保证断电持久性。

## 开销参考

运行 [可选基准](../examples/scale/trace_cost.rs) 时，先测默认构建，再测启用 `trace` 的构建。样例会在临时目录创建分片并在读取后清理，默认 `scale` 用法不变。

```sh
cargo run --locked --release --example scale -- --trace-cost
cargo run --locked --release --features trace --example scale -- --trace-cost
```

在 Apple Silicon、Rust 1.100.1、release 构建上，将 [scale](../examples/scale.rs) 的 48 Chip、480 Core 和 480 Router 工作负载重复注入 32 波，每波间隔 128 Tick，共交付 537,600 条消息。每组预热一次，轮换顺序跑 9 次，表中为中位耗时。单线程用 `Single`，4 线程按 `Chip` 分域。

| 模式 | 1 个工作线程 | 4 个工作线程 |
|---|---:|---:|
| 默认构建，关闭采集 | 200.82 ms | 42.16 ms |
| 编译 `trace`，未设置通道 | 207.61 ms | 43.54 ms |
| 默认构建，`Options.trace=true` 保留完整载荷 | 236.91 ms | 81.00 ms |
| 只导出 `delivery`，同步写盘 | 253.87 ms | 60.52 ms |
| 只导出 `delivery`，异步写盘 | 233.73 ms | 58.20 ms |

只编译 `trace`、不开通道时，两种配置的中位耗时分别增加约 3.4% 和 3.3%。对比默认关闭采集，异步写出的耗时增加约 16% 和 38%。4 线程异步的 9 次实测在 56.69–62.80 ms 之间，受系统调度影响明显。文件每块 1024 行，异步队列深度 2，合计约 12.3 MB，平均每条约 23 字节。计时含启动、仿真、文件关闭和等待后台线程，不含构建网络、离线查询和强制持久化。预热时将 1 和 4 个工作线程写出的同步、异步文件逐条与串行基准核对，事件标识、事务、端口、轮次和时间均一致。样例中交付即执行，跨时钟差异另有回归测试。异步导出会额外消耗 CPU，实际收益取决于可用核心、事件密度和磁盘。

回归命令为 `cargo test --locked --features trace --test trace_store --test observe`。用例覆盖跨时钟采样、调整线程、乱序分片归并、过滤、溢出、截断和写入错误。
