# 从命令行和 MCP 控制 GemN

[Python 适配器](../scripts/gemn_control.py) 只用标准库。每次启动创建一个本地模拟器子进程，所有命令依次控制同一个 [Session](session.md)。Rust 端通过 [rpc::serve](../src/rpc.rs) 接入。示例使用 `Access::Control`，适配器不提供字段写入。

## 先从命令行跑一遍

在仓库根目录执行以下命令。交互使用时去掉第一行 Python 命令末尾的 `<<'EOF'`，逐行输入，用 Ctrl+D 结束会话。

```sh
cargo build --locked --features trace,rpc --example control
python3 scripts/gemn_control.py --cli -- target/debug/examples/control <<'EOF'
status
models
trace_ring capacity=64
step
inspect node=0
resize workers=1
run_until_hit node=0 field=count value=2 end=8
trace_query node=0 start=0 end=5
trace_off
EOF
```

[示例](../examples/control.rs) 的节点 0 在 Tick 0、4 各计数一次。单步后 `now=1`、`count=1`。改成一个线程后继续运行，命中 `tick=4`，停在 `now=5`。每条命令返回一行 JSON-RPC 响应。出错后仍可继续提交命令，CLI 最终退出码非零。

| 命令 | 含义 |
|---|---|
| `status`、`models`、`inspect node=0` | 查看时间、模型名字列表和暴露的字段。节点编号是列表下标 |
| `step`、`run_for delta=3`、`run_until end=4` | 前进一拍、前进三拍、停在第 4 拍执行前 |
| `resize workers=1` | 在暂停点重新分配完整域 |
| `run_until_hit node=0 field=count value=2 end=8` | 精确检查字段，未命中时 `tick=null`。end 为排他上界 |
| `trace_ring capacity=64`、`trace_off` | 开启内存环形记录或停止。容量允许 1 到 65536 |
| `trace_query node=0 start=0 end=5` | 查询节点在 `[start,end)` 的轨迹。最多 256 条，注意 `truncated`、`dropped` 和 `overwritten` |

## 直接调用 Rust 服务

嵌入应用时用 `gemn::rpc::serve(&mut session, access, reader, writer)?`。每行一个 JSON 对象，单行最多 64 KiB。仅支持具名参数。顶层只接受 `jsonrpc`、`id`、`method` 和 `params`。服务拒绝重复键，参数请放在 `params` 内。无 `id` 的通知不执行操作。EOF 将会话交还宿主，由宿主决定是否跑完和关闭记录。单次请求可直接交给 `rpc::request`。

```json
{"jsonrpc":"2.0","id":1,"method":"inspect","params":{"node":0}}
```

`Access::ReadOnly` 只允许状态、模型列表、检查字段和查询记录。`Access::Control` 允许上表全部操作。需要写字段时，由宿主在独立副本中显式授予 `Access::Editable`，使用 `modify` 和参数 `node, field, value`。服务不会自动创建副本，客户端不能自行提权。实际查询在截到 256 条之前会读出全部命中记录，大文件请限制时间范围。

## 接入 MCP 客户端

配置本地 stdio 服务，程序填 `python3`，参数填 `["/绝对路径/GemN/scripts/gemn_control.py", "--", "/绝对路径/GemN/target/debug/examples/control"]`。替换为本机的真实路径。去掉 `--cli` 就进入 MCP 模式。

按 [MCP 2025-06-18 初始化流程](https://modelcontextprotocol.io/specification/2025-06-18/basic/lifecycle) 发送 `initialize` 和 `notifications/initialized`，再用 [tools/list 和 tools/call](https://modelcontextprotocol.io/specification/2025-06-18/server/tools) 发现和调用上表命令。支持 `ping`。例如查询字段时，`params` 填 `{"name":"inspect","arguments":{"node":0}}`。工具参数统一放在 `params.arguments` 里。所有列出的参数均必填，field 是字符串，其余为非负 64 位整数。工具结果在 `content[0].text`，对象另有 `structuredContent`。协议错误返回 JSON-RPC error，模拟器拒绝执行时工具结果含 `isError=true`。

**使用边界**　只启动可信的本地程序。程序及参数由启动者固定，直接传给子进程，不经过 shell。按 [stdio 规范](https://modelcontextprotocol.io/specification/2025-06-18/basic/transports) 和 [JSON-RPC 2.0](https://www.jsonrpc.org/specification) 每行一个 UTF-8 消息，日志只写 stderr。同步串行处理，不监听网络，不提供运行中取消。长任务建议分段推进。关闭输入结束会话，重启会创建新模型。

构建示例后运行 `python3 scripts/test_control.py -v`，可复跑 [CLI 与 MCP 端到端测试](../scripts/test_control.py)。
