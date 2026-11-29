# Folly KeepAlive 复用与适配记录

来源为本机 `/Users/agiuser/code/study/folly-light-new`，Git 提交：
`c643b2f9d90ce0768bbb1277c068fcca4ba48b4f`。
逐文件 SHA-256 见 [folly-keepalive-sources.json](folly-keepalive-sources.json)。
保留来源的 Meta/Apache-2.0 版权与声明。

## 直接复用的部分

| 本目录 | 原文件/片段 |
|---|---|
| `async_simple/Executor.h` | `folly/Executor.h` 的 `ExecutorKeepAliveBase`、`ExecutorKeepAlive` 类体及构造/复制/移动/reset/copy、`getKeepAliveToken`、acquire/release 协议 |
| `async_simple/DefaultKeepAliveExecutor.h` | 同名 Folly 头的主体：ControlBlock、self token、join/reset、WeakRef 代理、非零 CAS 升级、代理最后引用删除 |
| `async_simple/Future.h` | `folly/futures/Future-inl.h` 中 `CoreCallbackState` 的 functor 销毁屏障与 `stealPromise` 顺序 |

保留 Folly 的指针低位标志布局、原字段名及核心函数结构；强引用/代理引用的
`fetch_add(relaxed)`、`fetch_sub(acq_rel)`、弱引用 CAS 的 release/relaxed
内存序沿用原代码。最后引用归还会 post Baton，等待方等待实际 posted 事件。

按项目代码风格，复用片段的控制语句统一补齐花括号并调整换行；这些格式调整不改变算法。

## 必需的依赖和接口适配

1. 命名空间与类型改为 async_simple；DCHECK 等调试断言改为 assert。
2. `add()` 改成返回 bool 的 `schedule_move_only()`。token 仍按原 lambda 捕获并移交；
   复用 async_simple 既有 MoveWrapper 适配 std::function，不再另外实现 shared invocation。
3. 小型 `detail/KeepAliveBaton.h` 只适配 post/wait/reset，使用标准库 mutex/CV。
   post/wait 先取得独立共享 State，wait 返回后立即析构 Baton 也不会让 poster 访问已释放对象。
   没有用引用计数为零代替 posted 事件，也没有在每次引用释放时增加等待锁。
4. 非阻塞 libuv stop 需要将原来的 self-token reset 与 wait 拆开，故增加
   protected `releaseKeepAlive()` 和 `keepAliveCount()`；owner release 保持幂等。
5. async_simple 没有 SequencedExecutor 标记，弱代理保留通用 Executor 类型；增加其必需的
   currentThread/context/checkin 转发。过期代理丢弃任务并返回 false。
6. 保留空 token、跨类型空移动、自移动及构造失败的必要保护。
7. 未移植可选的 KeepAlive 对象 trace hooks、glog、Futex/Baton 性能实现及无关 Executor API。
   这些工具不参与 acquire/release 和弱引用锁定逻辑。

## Future/协程适配边界

async_simple 的 Future Core 状态机、Promise/Try 类型与 Folly 不同，继续使用它自己的状态机。
在这些位置保存和移交原版 token，并通过测试检查其寿命：

- FutureState/LocalState 持有绑定；callback 执行时移出绑定，并单独保护执行期。
- 按 Folly CoreCallbackState，在满足下游 Promise 前销毁上游 functor 及其捕获引用。
  本地以 optional 存储 functor/Promise，替代 Folly 的 union 与 stolen Core 指针。
- 已绑定另一个执行器的 inner Future 不再被无用的 prior-executor 捕获拖住。
- Lazy 帧、恢复任务与完成回调覆盖所需生命周期；根任务迁移后不长期保留最初执行器。
- 取消与完成由一个共享状态仲裁，只有获胜方移出恢复 token，迟到输家不再保活或访问旧帧。
- 丢弃调度销毁 callback，让下游得到 broken-promise；调度抛异常走错误结果。
- 同步 wait/get 按 Folly 解除原 continuation 执行器绑定，避免消费后仍意外卡住关闭。
- async_simple Promise 可复制，Core 引用计数使用 size_t，适应其与 Folly 不同的引用上界。

以下保持 async_simple 的框架语义，不声称与 Folly 整套 Future/Task API 相同：

- 没有 SemiFuture/DeferredExecutor/Proxy Core 状态；展平使用 relay Promise，可能多一次调度。
  未绑定的返回 Future 沿用 async_simple 的执行器继承适配。
- 同执行器内的直接执行依据 currentThreadInExecutor，保留 checkout/checkin、prompt、YIELD 接口。
- 内部独立生命周期边界优先持强 token；没有照搬 Folly 所有结构化 alias 优化。
- Dispatch 会迁移整条 Lazy 祖先链；这与 Folly 的绑定模型不同。
- 显式跨执行器 sleep、等待已绑定其他执行器的 RescheduleLazy/Collect，仍遵循原 async_simple
  的恢复行为；使用原生 uv handle 时应保持所属 executor 一致。
- 弱代理用于可丢弃通知，不能代替暂停协程恢复所需的强引用；Folly Task 同样限制该用法。

## UvExecutor 简化

删除统计快照、计数器、逐任务时间戳与最大耗时记录，队列只存可移动 Task。std::function 的小对象移动可能保留源捕获，故在加锁前通过既有 move_only_function 包装；取出时保证源为空，不在队列锁内析构用户状态。
timer 的存活由自身 token 和原生 handle 管理，关闭只依赖队列、强引用、uv_walk 和
uv_loop_alive。每批任务数量/时间预算是调度公平性控制，继续保留。

## 验证

自动测试覆盖 strong/dummy/alias/weak、token/Baton 最后释放与析构竞争、Future 链与展平、
回调捕获的释放顺序、同步消费、协程取消/迁移/晚到回调、原生 handle 关闭及真实 TCP/UDP。
构建命令和 sanitizer 选项见 [UvExecutor.md](UvExecutor.md)。
