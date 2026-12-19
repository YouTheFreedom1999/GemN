# 检查点与分支回放

仿真在第 10 万拍出错，想多看出错前 500 拍，或比较两种输入。可以在主线运行时定期留检查点，出错后从最近的检查点反复跑，只给这段打开详细 Trace。首次启用建议先跑 [独立测试程序](../gemn-fork/tests_runner.rs)。

```sh
cargo test --locked --test checkpoint
cargo test --locked --features fork,trace --test checkpoint_runner
```

第一条验证保留策略。第二条在 Linux 独立进程中跑真实的 `fork`，在 macOS 等系统只验证拒绝路径。默认构建没有进程快照能力。**这是实验性的同机内存快照，只适合能完全控制线程与外部资源的独立 Linux 程序。** 进程结束后无法重新读档。

## 一条在途消息能回放几次

测试中，源在第 0 拍发出 11，链路延迟 5。这里的边界 T 表示已经完成所有小于 T 的拍，下一拍从 T 开始，详见 [分段运行](session.md)。

```text
主线     0 发出 11 ── 3 保存 A ── 5 收到 11 ── 6 保存 B ── 最终值 11
                       │                       │
等待进程 A  保留在途消息，值 0                   B  值 11
           ├─ 回放 1  在 6 注入 1 → 7 时值 12   └─ 回放 3  在 6 注入 3 → 7 时值 14
           └─ 回放 2  在 6 注入 2 → 7 时值 13
```

保存时主线 `fork` 出一个等待进程，保留模型、队列、序号和在途消息。每次回放由它再 `fork` 一个临时进程。私有内存按写时复制共享，模型无需序列化或实现 `Clone`。同一个检查点可反复用。分支可以 `resize`，换输入，开详细 Trace，不改变主线和其他回放的私有状态。磁盘、共享内存和外部设备的写入没有这种隔离。

## 怎么接入

下面是独立程序中已经拿到 `session` 后的调用片段。`request` 是应用定义的 `u64`，这里用来传回放终点。完整的安全前提见下一节。

```rust
use gemn::checkpoint::{Checkpoints, Reservation, fork};

let mut images = Checkpoints::new(4, None)?;
session.run_until(3)?;
let id = images.save(
    &mut session,
    Reservation::default(),
    // SAFETY: 本独立程序拥有所有线程和子进程，资源已按下文约定处理。
    || unsafe { fork() },
    |branch, request| {
        branch.resize(1)?;
        branch.run_until(request)?;
        // 在本分支检查状态，或将结果写入独立文件。
        Ok(())
    },
)?;
session.run_until(10)?;
images.replay(id, 7)?;
images.replay(id, 9)?;
images.remove(id)?;
```

- **何时保存** 由主线决定。定期执行 `run_until(t)` 后调用 `save`。启用 `trace` 时也可在 `run_triggered` 的动作中保存。记录的是实际暂停点 `paused_at`，它可能晚于命中拍。想检查出错前的过程，先用 `images.before_or_at(start)` 选出不晚于目标起点的 `Info.id`。
- **如何取结果** `replay(id, request)` 同步等待分支结束，只返回成功或失败。回放逻辑在保存时确定。分支只借用 `&mut Session`，应在返回前自行检查状态、写完独立输出。不会自动调用 `resume` 或模型的 `finish`。一次失败不消耗检查点。当前没有分支超时和并发回放调度。
- **谁来收尾** 等待进程用本地套接字收命令、回传退出状态并回收分支。显式 `remove`、自动淘汰或正常释放目录时，主线关闭控制通道并等待对应子进程退出。避免用 `process::exit` 跳过主线清理。分支使用 `_exit` 隔离继承的退出处理器，不能依赖继承对象的析构回写结果。

## 安全边界与模型钩子

`Session` 在暂停前等本轮 GemN 工作线程退出。`save` 先检查名额，再关闭 Trace 并等待异步写线程退出。之后按照节点编号逐一执行准备钩子。纯内存模型用默认空实现即可。

| `Model` 钩子 | 运行位置 | 应做的事 |
|---|---|---|
| `prepare_checkpoint` | 主线，保存前 | 停后台任务，刷新并释放外部资源。无法释放则返回错误 |
| `after_checkpoint` | 主线，尝试结束后 | 逆序重新连接原有资源。准备失败时也会处理已尝试的节点，包括失败的节点 |
| `after_restore` | 每个回放分支的开头 | 逆序建立分支私有资源。禁止复用主线的写入目标 |

恢复主线资源失败后，该 Session 不能继续运行。准备或创建失败且主线资源已恢复时，旧检查点保留。只要已执行关闭 Trace 的步骤，无论后续保存成功与否，继续记录都要显式 `set_trace`。主线和每个分支请使用各自的输出目录。

**调用 `unsafe { fork() }` 的程序需要保证以下条件。**

1. 创建快照期间整个进程只有一个线程，没有 RPC 服务、后台线程池、外部库或信号处理器会启动线程。服务可放在独立进程里。框架会检查 [`/proc/self/task`](https://man7.org/linux/man-pages/man5/proc_pid_task.5.html)，不可读或线程数不为 1 就拒绝。检查只能观察当时的线程数，无法消除竞态。不要在普通多线程测试框架内调用。
2. 自己管理全部子进程，保持 `SIGCHLD` 的默认处理方式，不让其他代码抢先 [回收子进程](https://man7.org/linux/man-pages/man2/waitpid.2.html)。传给 `save` 的创建闭包只调用 `fork()` 并立即返回。
3. 审核宿主进程中的分配器、锁、外部库、文件描述符和共享映射。[Linux fork](https://man7.org/linux/man-pages/man2/fork.2.html) 会继承打开文件的状态，可能共享文件位置。检查点无法自动隔离数据库连接、设备、共享可写映射或真实时间输入。做确定性回放时，外部输入也需按仿真时间记录与重放。

## 限制保留量

`Catalog<T>` 的策略可单独使用。`Checkpoints` 是 `Catalog<Snapshot>`。`new(4, Some(budget))` 限制最多保留 4 份，且要求每次通过 `Reservation.bytes` 提供非零估算。这个预算只控制准入。真实内存随写入和写时复制变化，创建新快照时会短暂同时持有旧快照。

`list()` 返回编号、暂停拍和预留量。`pin(id, true)` 防止自动淘汰，手动 `remove` 仍然有效。空间不足时按快照年龄分组，组距为 0、1、2–3、4–7 拍等。新快照也计入年龄为 0 的组。优先移除同组有其他样本、未固定且创建最早的一份，再考虑其他未固定样本。若固定快照占满名额或预算不足，直接拒绝新请求。新快照创建成功才会释放旧快照。测试见 [保留策略与平台检查](../tests/checkpoint.rs)。
