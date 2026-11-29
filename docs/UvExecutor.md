# 单线程 UvExecutor 与 async_simple KeepAlive

一个 Executor 独占一个线程和一个 uv_loop_t。本仓库中的 async_simple 已加入直接复用本地 Folly 核心代码、经最小接口适配的 KeepAlive 协议和自动传播；libuv 源码不变。

## 构建与运行

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Debug \
  -DASYNC_SIMPLE_ENABLE_LIBUV=ON \
  -DASYNC_SIMPLE_LIBUV_SOURCE_DIR=/opt/libuv \
  -DASYNC_SIMPLE_BUILD_UV_DEMO=ON \
  -DASYNC_SIMPLE_BUILD_DEMO_EXAMPLE=OFF \
  -DASYNC_SIMPLE_ENABLE_ASAN=OFF
  
cmake --build build --parallel 2
./build/UvExecutorDemo
ctest --test-dir build --output-on-failure
```

需要 CMake、C/C++ 编译器、C++20 协程支持和 libuv。`ASYNC_SIMPLE_ENABLE_LIBUV` 默认关闭；开启后依次查找 `-DASYNC_SIMPLE_LIBUV_SOURCE_DIR=/path/to/libuv` 指定的本地源码和系统安装的 libuv；两者都没有时，默认用 CMake `FetchContent` 从 `https://github.com/libuv/libuv.git` 下载 `v1.53.0` 并静态编译。可用 `-DASYNC_SIMPLE_LIBUV_GIT_TAG=<tag>`、`-DASYNC_SIMPLE_LIBUV_GIT_REPOSITORY=<url>` 覆盖下载版本或来源；`-DASYNC_SIMPLE_FETCH_LIBUV=OFF` 则保持“找不到即配置失败”。依赖查找遵循原项目约定；测试需要 GoogleTest/GoogleMock，未指定本地依赖时原有构建脚本会下载 GoogleTest。

`ASYNC_SIMPLE_BUILD_UV_DEMO` 控制示例，独立于原有依赖 Asio 的 demo 开关。Debug 构建沿用原项目的 `ASYNC_SIMPLE_ENABLE_ASAN`，默认开启 AddressSanitizer。示例在 127.0.0.1 随机端口进行真实 TCP/UDP 回环收发。

执行器位于 `async_simple/executors/UvExecutor.{h,cpp}`，使用 `async_simple::executors::UvExecutor`。CMake 构建链接 `async_simple::uv_executor`（同目录下也可用 `async_simple_uv_executor`）； 安装后 `find_package(async_simple CONFIG REQUIRED)`，链接同一个导入目标。现有 header-only 和其他执行器不强制依赖 libuv。

`UvExecutor` 通过头文件和编译后的 CMake target 使用，目前未加入 `import async_simple` 的模块导出；KeepAlive 的核心接口继续保留原有模块集成。

新增测试沿用 `TEST`、`EXPECT_*`、`ASSERT_*` 与 `async_simple/test/dotest.cpp`：核心 token 测试在 `async_simple/test/ExecutorKeepAliveTest.cpp`；libuv 的调度、Future、协程和 uthread 测试在 `async_simple/executors/test/UvExecutor*Test.cpp`，后者仅在启用 libuv 时编译，uthread 用例还受平台支持控制。

新增代码的 if / else if / else / for / while / do 语句体均使用花括号；左花括号紧随控制语句，右花括号独占一行，else 与 do-while 的 while 另起一行。目录内 `.clang-format` 已配置相应规则，自动补括号需要 clang-format 15 或更新版本。

## 创建与共享所有权

命名约定：私有函数使用大驼峰，例如 `StartAndWait`、`AcquireKeepAlive`；成员使用 `snake_case_`，例如 `loop_`、`ready_promise_`；参数和局部变量使用 `snake_case`，例如 `schedule_info`、`ready_future`。Options 中的公开配置字段也采用成员规则。公开接口和继承的 override 函数继续使用原有名称。

构造函数为私有，使用 `create()` 或 `create(options)` 创建。返回类型是 `std::shared_ptr<UvExecutor>`；非空指针表示工作线程与内部 libuv handle 已完成初始化，可以立即提交任务。对象分配、共享控制块分配、配置复制或校验、线程启动、libuv 初始化失败时返回 `nullptr`，工厂不向调用方传播异常。

```cpp
int example() {
  async_simple::executors::UvExecutor::Options options;
  options.max_tasks_per_tick = 128;
  auto executor = async_simple::executors::UvExecutor::create(options);
  if (!executor) {
    return 1;  // 创建和初始化使用同一种失败返回约定。
  }
  executor->post([] { /* 在唯一的 loop 线程运行。 */ });
  executor->stop();
  executor->join();
  return 0;  // 最后一个 shared_ptr 在管理线程释放。
}
```

工厂先建立共享所有权，再启动线程并等待就绪；因此启动失败时，已经完整构造的对象会通过同一析构路径回收线程与自持 KeepAlive。`shared_ptr` 管理对象存储，KeepAlive 保证已绑定的异步逻辑仍有执行器使用权；KeepAlive 不增加 `shared_ptr` 引用计数。管理线程应保留一个 owner，直到生产端、异步操作和原生 handle 关闭完成，并在 loop 外释放最后一个 owner。若最后一个 owner 在 loop 回调中释放，析构无法同步等待自己的线程，程序会终止。

## KeepAlive 与 Folly 对照

KeepAlive 表示“这条异步逻辑以后还可能使用执行器”。队列为空不能作为退出依据。计数反映安全引用数量，已完成但未消费/解绑/销毁的 Future 也可能持有引用。

| Folly 机制 | 本实现 |
|---|---|
| ExecutorKeepAlive | async_simple/Executor.h：指针大小的执行器指针与标志 |
| strong token | 获取/复制 acquire，移动转交，reset/析构 release |
| dummy token | 未实现协议的 Executor 保留旧行为，不提供保活保证 |
| alias token | 借用外层强 token；本身不增减计数，复制晋升强引用 |
| DefaultKeepAliveExecutor | 原子计数、自持基准 token、关闭等待和重置 |
| weak executor | 独立控制块、仅在计数非零时 CAS 升级，失效后丢弃任务 |
| Future Core token | FutureState/LocalState 自动保存，沿 continuation/flatten 转交 |
| Task promise token | Lazy promise、完成回调及跨挂起/跨线程状态自动保活 |
| EventBase loop 保活 | UvExecutor 保持 async 可唤醒，引用/资源归零后关闭 |

原文复用范围、源代码版本及必要差异见 [FollyKeepAlive.md](FollyKeepAlive.md)。没有链接 Folly；计数、token 和弱引用算法直接保留原代码，只有调度接口及依赖适配。

## 自动绑定与传播

以下代码中的 `executor` 是 `create()` 成功返回的 `std::shared_ptr<UvExecutor>`，由管理线程保持到工作和关闭完成。

```cpp
async_simple::Promise<int> producer;
auto future = producer.getFuture().via(executor.get()).thenValue([](int value) {
    return value + 1;
});
// 等待 producer 时，即使队列为空，Core 也持有 executor token。

task().via(executor.get()).start([](async_simple::Try<void> result) {
    // 协程帧和完成回调自动保活。
});
```

绑定接口接受 Executor::KeepAlive<>，也兼容原始指针的隐式转换。嵌套 Future 展平会保留所需引用直到第二次等待结束；源 Core 在开始 callback 时转交 token，长期持有已消费 Promise 的 producer 不会无谓保活。绑定后的 ready Future 也遵守执行器调度，在所属线程可直接执行。

FutureState、LocalState、Lazy、ViaCoroutine、FutureAwaiter、Dispatch、ResumeBySchedule、Collect、timer 和 Uthread 启动/等待均接入保活。第三方 coAwait(Executor*) 定制入口保持兼容，外层帧持有引用；第三方自己分离出的资源仍应管理其生命周期。

## 显式强引用、alias 和弱引用

```cpp
auto strong = async_simple::getKeepAliveToken(executor.get());
auto second = strong;              // 独立 acquire
auto alias = strong.get_alias();    // 必须短于 strong 的生命周期
auto promoted = alias.copy();       // 晋升为独立强引用
std::move(second).add([](auto&& runningToken) {
      // token 随任务交到执行现场。
});
auto weak = executor->weakRef();
weak->schedule([] { /* 可丢弃通知 */ });
```

Weak 保活代理和控制块，不延长真实执行器运行期。真实计数非零时才可临时升级；失效后 schedule 返回 false，不执行回调，即使真实对象已析构也不访问悬空指针。Weak 用于允许丢弃的通知，不保证任务完成，也不能替代 Lazy 暂停与恢复所需的强引用。Future 遇到调度丢弃会销毁 callback 捕获，下游 Promise 按 broken-promise 完成；不会在调用线程执行原成功业务。调度抛异常才传播错误结果。

从裸指针获取 token 要求对象当前仍有效，不能修复悬空指针，也不能从零复活。alias 是受外层保护的借用，不能当作弱引用。

## 退出与接口

```cpp
// 释放调用方持有的绑定 Future、未启动 Lazy、强 token，结束 producer，关闭用户 handle。
executor->stop();
executor->join();
```

stop() 非阻塞地发起排空，关闭 post/spawn 新业务入口并归还执行器自持 token；join() 等待退出。getLoop() 仍只允许在所属 loop 线程调用。已有 token 在 Draining 期间仍可复制、转交和恢复任务；低层 schedule/checkin 继续接收这些进度，调用方应停止从裸指针启动新业务。

关闭等待：强引用、队列、timer、所有原生 handle（包括 inactive/unref）和 request 收敛。随后关闭内部 async/prepare，uv_run 自然返回，再 uv_loop_close。最后引用释放、唤醒与 Closing 转换经过同步，避免 send/close 竞态。

join 只等待，不自动 stop；只能在 loop 外调用。最后一个 `shared_ptr` 释放时，析构自动 stop+join，最后释放也必须在 loop 外。握着自己的 token 或尚未消费的绑定 Future 同步 join 会一直等待。同步 wait/get 会解除旧执行器绑定，之后的 then 按 inline 方式执行。KeepAlive 不会强行完成外部 Promise、关闭用户连接或抢占任务。

显式保活统一使用原名 `async_simple::Executor::KeepAlive<>` 与 `async_simple::getKeepAliveToken(executor.get())`。取得 token 表示持有执行器使用权，不负责新业务准入；必须从仍然有效的对象或现有强引用取得，不能从零计数或悬空裸指针复活执行器。

| 接口 | 语义 |
|---|---|
| create() / create(options) | 返回已启动的 shared_ptr；创建、校验或初始化失败返回 nullptr |
| post(fn) | 新业务始终排队；在回调内用 getLoop() 取得 uv_loop_t*；Draining 返回 false |
| schedule(fn[, info]) | 底层恢复入口，Draining 继续接收；FIFO |
| checkout/checkin | 校验稳定 context，始终排回本 loop，prompt=true 也不内联 |
| currentThreadInExecutor/currentContextId | 唯一 loop 线程及其标识 |
| getLoop | 所属线程借用 loop，外线程调用抛 logic_error |
| spawn(Lazy<T>) | 跟踪根任务，返回已绑定本执行器的 Future<T> |
| getIOExecutor | nullptr，基类该接口是文件 AIO 协议 |

每批默认最多128项或1ms（Options可配置），然后交还 libuv；预算不抢占单个长任务。异常交给 on_unhandled_exception，默认输出 stderr。getLoop 不能用于调用 uv_run/uv_stop/uv_loop_close 或改动内部 handle。用户 handle 初始化后必须 uv_close，内存等 close_cb 才释放，request/buffer 活到完成回调。

## 定时与取消

after/sleep 使用 uv_timer_t；以提交时 steady-clock deadline 计算剩余时间，微秒转毫秒向上取整。Signal 回调只投递取消，Slot 注册/解除和 timer 操作均在 loop 上。取消仍恢复一次，timer 内存等 close_cb 才释放。

正常 Future 完成也会解除取消 handler。取消与完成共享一个恢复状态，由获胜方移动出执行器 token；未绑定执行器的 source Future 被取消后，迟到回调只检查仲裁结果，不再无谓保活或访问旧帧。source Future 自己显式绑定的执行器引用仍按其正常生命周期持有。

## 验证与扩展

集成测试沿用项目现有 CMake/GoogleTest 目标：`async_simple_test` 包含 KeepAlive 核心测试，`async_simple_uv_executor_test` 包含 libuv 调度、Future、协程和 uthread 用例；`async_simple_uv_executor_factory_test` 独立运行创建路径的分配故障注入；`async_simple_uv_executor_noexcept_test` 独立运行提交、spawn 与恢复路径的分配失败注入及异常语义测试（它替换全局 operator new，必须单独成目标）；示例 `UvExecutorDemo` 验证真实 TCP/UDP。`UvExecutorRejectionTest.cpp` 期望的调度拒绝语义当前核心未实现，暂不接入。覆盖空引用/strong/dummy/alias、join/reset、弱代理、最后引用与析构竞争、Future 展平/ready/重绑/丢弃、有栈与无栈协程、Signal 正常和取消路径、Dispatch 失败/晚到回调、公平性及资源关闭。工厂测试另外验证共享所有权、配置校验/复制失败，以及 libuv 初始化失败的完整回滚和后续重建。

新增 DefaultKeepAliveExecutor 子类应在自身成员开始析构前调用 joinKeepAlive，并在此后回收线程和运行时。基类无法保护已被子类拆除的成员。未实现协议的旧 Executor（如原 SimpleExecutor）保持 dummy 语义；只有实现 acquire/release 的执行器才提供保证。

## UvExecutor 的简化

已删除 Snapshot/snapshot、stat 重载、执行/异常/timer计数、逐任务入队时间及耗时最大值。队列只保存可移动 Task，不再包装 WorkItem 或记录时间戳；使用本库 move_only_function 保证移动清空源捕获，避免在队列锁内析构用户状态。关闭由强引用、队列、uv_walk 和 uv_loop_alive 判断，无需统计计数。基类可选 stat 接口保持原有未实现行为。Options 中的每批数量/时间限制属于调度公平性，继续保留。

## 新业务入口与调度预算

post 表示提交新业务，Draining 后拒绝；schedule/checkin 表示已有任务继续推进，Draining 期间继续接收。原生 TCP/UDP/timer 的初始化放进 post 回调，再用 getLoop() 借用所属线程的 loop。post 保留新业务准入判断，schedule/checkin 保留已有任务的恢复通道。

Options.max_tasks_per_tick 默认128，限制每批任务数量；max_task_time_per_tick 默认1000微秒，限制每批累计运行时间。先达到任一上限就交还 libuv，避免任务洪峰饿住 TCP/UDP/timer。时间预算仅在任务结束后检查，无法抢占一个运行很久的函数。这些是调度公平性控制；不必都开放为配置，精简版本可使用固定批量上限。
