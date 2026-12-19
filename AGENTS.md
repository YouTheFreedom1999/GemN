# 在 GemN 上写模拟器

- [README](README.md) 提供完整上手例子。[框架介绍](doc/INTRO.md) 解释设计哲学，[API 速查](doc/API.md) 提供接口约定。
- [AI 建模指南](docs/AI建模指南.md) 列出模型接口、时序和交付检查项。[架构设计](docs/架构设计.md) 解释内核和跨域机制。
- 分段调试先读 [调试与验收](doc/DEBUG.md)。`now()` 是下一拍。先用小输入和完整消息核对，再按需开 Trace。埋点不得改变模型行为。写入实验和外部副作用请隔离到私有分支。
- 需要形式化验证时，先读 [TLA+ 建模规范](doc/TLA.md)。从协议独立写规格和手算样例，记录真实动作和交付，核对正常输入和故障反例。参考 [反压轨迹检查](formal/replay.py)。
- [最小例子](examples/forwarder.rs) 演示反压和单域、多域对照。[双出口 Router](tests/router_flow.rs) 演示仲裁、多播、额度跟踪和错误定位。
- 先写出端口、时钟、容量、同拍读写和反馈规则，列出手算时间线。硬件模型通过 `Context` 收发，线程与分域放在运行选项中。
- 每个 `Reg` 字段列入 `registers!`。限速出口接受后才出队和扣额度。空闲推进依靠定时器、订阅或 `active()`。在 `finish` 检查剩余事务。
- 从 `cargo run --locked --example forwarder` 开始。全功能回归用 `cargo test --locked --all-features --all-targets`，文档样例另跑 `cargo test --locked --all-features --doc`。复现并行问题见 [扩展验收](docs/扩展验收.md)。
