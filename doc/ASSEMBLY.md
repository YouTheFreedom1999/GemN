# 组装 48 片环网并切换线程

硬件文件决定实例与连接，运行文件决定划域和线程分配。以下两个文件可直接交给 [assembly 示例](../examples/assembly.rs)。它会用同一份硬件清单分别构建单域基准与指定配置，逐包比较轨迹和结束时间。

## 1　硬件文件 `hardware.toml`

每片 10 个核，每核一个 Router。相同核号的 Router 跨片连成单向环，共 10 个环。

```toml
[grid]
chips = 48
cores = 10

[[nodes]]
name = "chip{chip}.tile{core}.cpu"
kind = "Core"

[[nodes]]
name = "chip{chip}.tile{core}.router"
kind = "Router"

[[links]]
from = "chip{chip}.tile{core}.cpu"
out = 0
to = "chip{chip}.tile{core}.router"
input = 0
latency = 1

[[links]]
from = "chip{chip}.tile{core}.router"
out = 1
to = "chip{chip}.tile{core}.router"
input = 1
latency = 7
topology = "ring"
```

- **编号**　按声明顺序展开，每个模板按片号、核号从 0 递增。不含占位符的实例只建一个，可显式填 `chip`、`core`，缺省为 0。
- **普通连接**　默认 `pair` 按相同下标配对。`ring` 从第 i 片指向下一片，末片回到第 0 片。`[[wires]]` 只填 `from/out/to/input`，与消息端口独立编号。
- **网格**　将 `chips` 改为 64，最后一条连接改成 `topology = "mesh"`，加 `columns = 8`。列数必须整除片数。按行编号，边缘不回绕。东、西、南、北相对 `out` 的偏移依次为 0、1、2、3，对端相对 `input` 的偏移为 1、0、3、2。环和网格的两端都需含 `{chip}`。
- **局部改线**　在模板后写明两个完整实例名和 `replace = true`。按源实例与出口替换已有连接，每个出口最多替换一次。覆盖前的端点和带宽也要合法，1×1 网格即使无边也会校验。

## 2　运行文件 `run.toml`

```toml
workers = 4
depth = 2
groups = [["chip0.tile0", "chip1.tile0"]]
mapper = "balanced"
```

`depth = 2` 按路径前两段把每个核和本地 Router 放在同一个域。`groups` 把两片上的 `tile0` 合在一起，480 个 tile 最终得到 **479 个域**。选择器按整段路径及其子树匹配，未命中或重复选择同一实例都会报错。

在仓库根目录运行以下命令。

```sh
cargo run --locked --features config --example assembly -- run.toml hardware.toml
```

每个核收到一次启动消息，发一包给本地 Router，再由 Router 向各邻居发送。环网共有 `480 × 3 = 1,440` 条事件。改用 64 片网格时，每层 224 条有向邻接边，共 `(64 × 2 + 224) × 10 = 3,520` 条事件。两种拓扑最后一次交付都在全局 Tick 8。

## 3　接入自己的模型

1. 用 `System::parse` 展开硬件文件，再用 `system.build` 按 `node.kind` 和 `node.params` 选择 Rust 模型。示例中 `Core` 用来识别启动节点，每个节点各有一个 `Probe` 实例。
2. 用 `Options::from_toml` 读取运行文件。检查 `sim.plan(&opts)?` 中的 `domains`、`merges` 和 `assignment`。跨域的同拍依赖会触发合域，`strict = true` 可让这类配置直接报错。运行中要改变线程数，见 [分段运行](session.md)。
3. 示例用单域完整轨迹估算下一轮的 `Profile`。若空拍或复杂回调占主导，按实测修正权重。参数与存取见 [API](API.md)。运行 `cargo test --locked --release --test assembly mapper_metrics -- --nocapture` 可比较三种映射。跨线程消息数的参考值见 [M03](VALIDATION.md)，该计数不能直接换算为加速比。
