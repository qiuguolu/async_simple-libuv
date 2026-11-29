/*
 * Copyright (c) 2022, Alibaba Group Holding Limited;
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
#ifndef ASYNC_SIMPLE_EXECUTOR_H
#define ASYNC_SIMPLE_EXECUTOR_H

#ifndef ASYNC_SIMPLE_USE_MODULES
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <future>
#include <memory>
#include <ratio>
#include <stdexcept>
#include <string>
#include <thread>
#include <type_traits>
#include <utility>

#include "async_simple/MoveWrapper.h"
#include "async_simple/Signal.h"
#include "async_simple/experimental/coroutine.h"
#include "async_simple/util/move_only_function.h"

#endif  // ASYNC_SIMPLE_USE_MODULES

namespace async_simple {

// KeepAlive code below is copied from folly/Executor.h, with only namespace,
// scheduler/type dependencies and nullable-token safety adaptations. Folly's
// optional object tracing hooks and unrelated Executor facilities are omitted.
class Executor;

namespace detail {
class ExecutorKeepAliveBase {
 public:
  //  A dummy keep-alive is a keep-alive to an executor which does not support
  //  the keep-alive mechanism.
  static constexpr uintptr_t kDummyFlag = uintptr_t(1) << 0;

  //  An alias keep-alive is a keep-alive to an executor to which there is
  //  known to be another keep-alive whose lifetime surrounds the lifetime of
  //  the alias.
  static constexpr uintptr_t kAliasFlag = uintptr_t(1) << 1;

  static constexpr uintptr_t kFlagMask = kDummyFlag | kAliasFlag;
  static constexpr uintptr_t kExecutorMask = ~kFlagMask;
};

}  // namespace detail

/**
 * `ExecutorKeepAlive` is a safe pointer to an `Executor`.
 *
 * For any `Executor` that supports keep-alive functionality, its destructor
 * will block until all the `ExecutorKeepAlive` objects associated with that
 * executor are destroyed.  For executors that don't support the keep-alive
 * functionality, `ExecutorKeepAlive` doesn't provide such protection.
 *
 * `ExecutorKeepAlive` should *always* be used instead of `Executor*`.
 * `ExecutorKeepAlive` can be implicitly constructed from `Executor*`.
 *
 * The `getKeepAliveToken()` helper can be used to construct a keep-alive in
 * templated code if you need to preserve the original executor type.
 */
template <typename ExecutorT = Executor>
class ExecutorKeepAlive : private detail::ExecutorKeepAliveBase {
 public:
  using KeepAliveFunc = util::move_only_function<void(ExecutorKeepAlive&&)>;

  ExecutorKeepAlive() = default;
  ExecutorKeepAlive(std::nullptr_t) noexcept {}  // async_simple nullable API

  ~ExecutorKeepAlive() {
    static_assert(std::is_standard_layout<ExecutorKeepAlive>::value, "standard-layout");
    static_assert(sizeof(ExecutorKeepAlive) == sizeof(void*), "pointer size");
    static_assert(alignof(ExecutorKeepAlive) == alignof(void*), "pointer align");

    reset();
  }

  ExecutorKeepAlive(ExecutorKeepAlive&& other) noexcept : storage_(std::exchange(other.storage_, 0)) {}

  ExecutorKeepAlive(const ExecutorKeepAlive& other) noexcept;

  template <typename OtherExecutor, typename = typename std::enable_if<std::is_convertible<OtherExecutor*, ExecutorT*>::value>::type>
  /* implicit */ ExecutorKeepAlive(ExecutorKeepAlive<OtherExecutor>&& other) noexcept
      : ExecutorKeepAlive(other.get(), other.storage_ & kFlagMask) {
    other.storage_ = 0;
  }

  template <typename OtherExecutor, typename = typename std::enable_if<std::is_convertible<OtherExecutor*, ExecutorT*>::value>::type>
  /* implicit */ ExecutorKeepAlive(const ExecutorKeepAlive<OtherExecutor>& other) noexcept;

  /* implicit */ ExecutorKeepAlive(ExecutorT* executor);

  ExecutorKeepAlive& operator=(ExecutorKeepAlive&& other) noexcept {
    if (this == &other) {  // retain self-move safety
      return *this;
    }
    reset();
    storage_ = std::exchange(other.storage_, 0);
    return *this;
  }

  ExecutorKeepAlive& operator=(ExecutorKeepAlive const& other) { return operator=(ExecutorKeepAlive(other)); }

  template <typename OtherExecutor, typename = typename std::enable_if<std::is_convertible<OtherExecutor*, ExecutorT*>::value>::type>
  ExecutorKeepAlive& operator=(ExecutorKeepAlive<OtherExecutor>&& other) noexcept {
    return *this = ExecutorKeepAlive(std::move(other));
  }

  template <typename OtherExecutor, typename = typename std::enable_if<std::is_convertible<OtherExecutor*, ExecutorT*>::value>::type>
  ExecutorKeepAlive& operator=(const ExecutorKeepAlive<OtherExecutor>& other) {
    return *this = ExecutorKeepAlive(other);
  }

  void reset() noexcept;

  explicit operator bool() const { return storage_; }

  ExecutorT* get() const { return reinterpret_cast<ExecutorT*>(storage_ & kExecutorMask); }

  ExecutorT& operator*() const { return *get(); }

  ExecutorT* operator->() const { return get(); }

  ExecutorKeepAlive copy() const;

  ExecutorKeepAlive get_alias() const { return get() ? ExecutorKeepAlive(storage_ | kAliasFlag) : ExecutorKeepAlive{}; }

  template <class KAF>
  bool add(KAF&& f) && {
    static_assert(std::is_invocable<KAF, ExecutorKeepAlive&&>::value, "Parameter to add must be void(ExecutorKeepAlive&&)>");
    auto ex = get();
    // async_simple's existing MoveWrapper bridge adapts the move-only
    // callable to its std::function scheduler; the token/callback handoff
    // is unchanged.
    return ex->schedule_move_only([ka = std::move(*this), f_2 = std::forward<KAF>(f)]() mutable { f_2(std::move(ka)); });
  }

 private:
  friend class Executor;
  template <typename OtherExecutor>
  friend class ExecutorKeepAlive;

  ExecutorKeepAlive(ExecutorT* executor, uintptr_t flags) noexcept : storage_(reinterpret_cast<uintptr_t>(executor) | flags) {
    assert(executor || flags == 0);  // allow cross-type moves of empty tokens
    assert(!(reinterpret_cast<uintptr_t>(executor) & ~kExecutorMask));
    assert(!(flags & kExecutorMask));
  }

  explicit ExecutorKeepAlive(uintptr_t storage) noexcept : storage_(storage) {}

  //  Combined storage for the executor pointer and for all flags.
  uintptr_t storage_{reinterpret_cast<uintptr_t>(nullptr)};
};

// Stat information for an executor.
// It contains the number of pending task
// for the executor now.
struct ExecutorStat {
  size_t pendingTaskCount = 0;
  ExecutorStat() = default;
};
// Options for a schedule.
// The option contains:
// - bool prompt. Whether or not this schedule
//   should be prompted.
struct ScheduleOptions {
  bool prompt = true;
  ScheduleOptions() = default;
};

// Awaitable to get the current executor.
// For example:
// ```
//  auto current_executor =
//      co_await CurrentExecutor{};
// ```
struct CurrentExecutor {};

// Executor is a scheduler for functions.
//
// Executor is a key component for scheduling coroutines.
// Considering that there should be already an executor
// in most production-level programs, Executor is designed
// to be able to fit the scheduling strategy in existing programs.
//
// User should derive from Executor and implement their scheduling
// strategy.

class IOExecutor;

class Executor {
 public:
  // Compatibility shim.  Cannot be forward-declared, unlike
  // `ExecutorKeepAlive`.
  template <typename ExecutorT = Executor>
  using KeepAlive = ExecutorKeepAlive<ExecutorT>;

  template <typename ExecutorT>
  static KeepAlive<ExecutorT> getKeepAliveToken(ExecutorT* executor) {
    static_assert(std::is_base_of<Executor, ExecutorT>::value,
                  "getKeepAliveToken only works for async_simple::Executor "
                  "implementations.");
    if (!executor) {
      return {};
    }
    Executor* executorPtr = executor;
    if (executorPtr->keepAliveAcquire()) {
      return makeKeepAlive<ExecutorT>(executor);
    }
    return makeKeepAliveDummy<ExecutorT>(executor);
  }

  template <typename ExecutorT>
  static KeepAlive<ExecutorT> getKeepAliveToken(ExecutorT& executor) {
    static_assert(std::is_base_of<Executor, ExecutorT>::value,
                  "getKeepAliveToken only works for async_simple::Executor "
                  "implementations.");
    return getKeepAliveToken(&executor);
  }

  // Additional const/token overloads preserve existing async_simple call
  // sites.
  template <typename ExecutorT>
  static KeepAlive<ExecutorT> getKeepAliveToken(KeepAlive<ExecutorT>& ka) {
    return ka.copy();
  }
  template <typename ExecutorT>
  static KeepAlive<ExecutorT> getKeepAliveToken(const KeepAlive<ExecutorT>& ka) {
    return ka.copy();
  }

  // Context is an identification for the context where an executor
  // should run. See checkin/checkout for details.
  using Context = void*;
  static constexpr Context NULLCTX = nullptr;

  // A time duration in microseconds.
  using Duration = std::chrono::duration<int64_t, std::micro>;

  // The schedulable function. Func should accept no argument and
  // return void.
  using Func = std::function<void()>;
  class TimeAwaitable;
  class TimeAwaiter;

  Executor(std::string name = "default") : _name(std::move(name)) {}
  virtual ~Executor() {}

  Executor(const Executor&) = delete;
  Executor& operator=(const Executor&) = delete;

  // Schedule a function.
  // `schedule` would return false if schedule failed, which means function
  // func will not be executed. In case schedule return true, the executor
  // should guarantee that the func would be executed.
  virtual bool schedule(Func func) = 0;

  // 4-bits priority, less level is more important. Default
  // value of async-simple schedule is DEFAULT. For scheduling level >=
  // YIELD, if executor always execute the work immediately if other
  // works, it may cause dead lock. are waiting.
  enum class Priority { HIGHEST = 0x0, DEFAULT = 0x7, YIELD = 0x8, LOWEST = 0xF };

  // Low 16-bit of schedule_info is reserved for async-simple, and the lowest
  // 4-bit is stand for priority level. The implementation of scheduling logic
  // isn't necessary, which is determined by implementation. However, to avoid
  // spinlock/yield deadlock, when priority level >= YIELD, scheduler
  // can't always execute the work immediately when other works are
  // waiting.
  virtual bool schedule(Func func, uint64_t schedule_info) { return schedule(std::move(func)); }

  // Schedule a move only functor
  bool schedule_move_only(util::move_only_function<void()> func) {
    MoveWrapper<decltype(func)> tmp(std::move(func));
    return schedule([func = tmp]() { func.get()(); });
  }

  bool schedule_move_only(util::move_only_function<void()> func, uint64_t schedule_info) {
    MoveWrapper<decltype(func)> tmp(std::move(func));
    return schedule([func = tmp]() { func.get()(); }, schedule_info);
  }

  // Return true if caller runs in the executor.
  virtual bool currentThreadInExecutor() const { throw std::logic_error("Not implemented"); }
  virtual ExecutorStat stat() const { throw std::logic_error("Not implemented"); }

  // checkout() return current "Context", which defined by executor
  // implementation, then checkin(func, "Context") should schedule func to the
  // same "Context" as before.
  virtual size_t currentContextId() const { return 0; };
  virtual Context checkout() { return NULLCTX; }
  virtual bool checkin(Func func, [[maybe_unused]] Context ctx, [[maybe_unused]] ScheduleOptions opts) {
    return schedule(std::move(func));
  }
  virtual bool checkin(Func func, Context ctx) {
    static ScheduleOptions opts;
    return checkin(std::move(func), ctx, opts);
  }

  const std::string& name() const { return _name; }

  // Use co_await executor.after(sometime)
  // to schedule current execution after some time.
  TimeAwaitable after(Duration dur);

  // Use co_await executor.after(sometime)
  // to schedule current execution after some time.
  TimeAwaitable after(Duration dur, uint64_t schedule_info, Slot* slot = nullptr);

  // IOExecutor accepts IO read/write requests.
  // Return nullptr if the executor doesn't offer an IOExecutor.
  virtual IOExecutor* getIOExecutor() { throw std::logic_error("Not implemented"); }

 protected:
  template <typename>
  friend class ExecutorKeepAlive;

  /**
   * Returns true if the KeepAlive is constructed from an executor that does
   * not support the keep alive ref-counting functionality
   */
  template <typename ExecutorT>
  static bool isKeepAliveDummy(const KeepAlive<ExecutorT>& keepAlive) {
    return keepAlive.storage_ & KeepAlive<ExecutorT>::kDummyFlag;
  }

  static bool keepAliveAcquire(Executor* executor) { return executor->keepAliveAcquire(); }
  static void keepAliveRelease(Executor* executor) { return executor->keepAliveRelease(); }

  // Acquire a keep alive token. Should return false if keep-alive mechanism
  // is not supported.
  virtual bool keepAliveAcquire() noexcept { return false; }
  // Release a keep alive token previously acquired by keepAliveAcquire().
  // Will never be called if keepAliveAcquire() returns false.
  virtual void keepAliveRelease() noexcept { std::terminate(); }

  //  This is the sole origin of a reference-counting (non-dummy, non-alias)
  //  keep-alive: every such keep-alive is either made here or moved from one
  //  that was. Optional Folly tracing hooks are not part of this port.
  template <typename ExecutorT>
  static KeepAlive<ExecutorT> makeKeepAlive(ExecutorT* executor) {
    static_assert(std::is_base_of<Executor, ExecutorT>::value,
                  "makeKeepAlive only works for async_simple::Executor "
                  "implementations.");
    KeepAlive<ExecutorT> keepAlive{executor, uintptr_t(0)};
    return keepAlive;
  }

  virtual void schedule(Func func, Duration dur) {
    return schedule(func, dur, static_cast<uint64_t>(Executor::Priority::DEFAULT), nullptr);
  }
  virtual void schedule(Func func, Duration dur, uint64_t schedule_info, Slot* slot = nullptr) {
    // The timer thread and its eventual queued callback each carry the
    // executor reference, including the interval when no task is queued.
    auto executor = getKeepAliveToken(this);
    std::thread([executor = std::move(executor), func = std::move(func), dur, slot]() mutable {
      auto promise = std::make_unique<std::promise<void>>();
      auto future = promise->get_future();
      bool hasnt_canceled =
          signalHelper{Terminate}.tryEmplace(slot, [p = std::move(promise)](SignalType, Signal*) { p->set_value(); });
      if (hasnt_canceled) {
        future.wait_for(dur);
      }
      std::move(executor).add([func = std::move(func)](KeepAlive<>&&) mutable { func(); });
    }).detach();
  }

 private:
  template <typename ExecutorT>
  static KeepAlive<ExecutorT> makeKeepAliveDummy(ExecutorT* executor) {
    static_assert(std::is_base_of<Executor, ExecutorT>::value,
                  "makeKeepAliveDummy only works for "
                  "async_simple::Executor implementations.");
    return KeepAlive<ExecutorT>{executor, KeepAlive<ExecutorT>::kDummyFlag};
  }
  std::string _name;
};

template <typename ExecutorT>
ExecutorKeepAlive<ExecutorT>::ExecutorKeepAlive(const ExecutorKeepAlive<ExecutorT>& other) noexcept
    : ExecutorKeepAlive(Executor::getKeepAliveToken(other.get())) {}

template <typename ExecutorT>
template <typename OtherExecutor, typename>
ExecutorKeepAlive<ExecutorT>::ExecutorKeepAlive(const ExecutorKeepAlive<OtherExecutor>& other) noexcept
    : ExecutorKeepAlive(Executor::getKeepAliveToken(other.get())) {}

template <typename ExecutorT>
ExecutorKeepAlive<ExecutorT>::ExecutorKeepAlive(ExecutorT* executor) {
  *this = Executor::getKeepAliveToken(executor);
}

template <typename ExecutorT>
void ExecutorKeepAlive<ExecutorT>::reset() noexcept {
  if (Executor* executor = get()) {
    auto const flags = std::exchange(storage_, 0) & kFlagMask;
    if (!(flags & (kDummyFlag | kAliasFlag))) {
      executor->keepAliveRelease();
    }
  }
}

template <typename ExecutorT>
ExecutorKeepAlive<ExecutorT> ExecutorKeepAlive<ExecutorT>::copy() const {
  return Executor::isKeepAliveDummy(*this)  //
             ? Executor::makeKeepAliveDummy(get())
             : Executor::getKeepAliveToken(get());
}

/// Returns a keep-alive token which guarantees that Executor will keep
/// processing tasks until the token is released (if supported by Executor).
/// A nullptr input produces an empty token. Dummy tokens do not own lifetime.
template <typename ExecutorT>
Executor::KeepAlive<ExecutorT> getKeepAliveToken(ExecutorT* executor) {
  static_assert(std::is_base_of<Executor, ExecutorT>::value,
                "getKeepAliveToken only works for async_simple::Executor "
                "implementations.");
  return Executor::getKeepAliveToken(executor);
}

template <typename ExecutorT>
Executor::KeepAlive<ExecutorT> getKeepAliveToken(ExecutorT& executor) {
  static_assert(std::is_base_of<Executor, ExecutorT>::value,
                "getKeepAliveToken only works for async_simple::Executor "
                "implementations.");
  return getKeepAliveToken(&executor);
}

template <typename ExecutorT>
Executor::KeepAlive<ExecutorT> getKeepAliveToken(Executor::KeepAlive<ExecutorT>& ka) {
  return ka.copy();
}

template <typename ExecutorT>
Executor::KeepAlive<ExecutorT> getKeepAliveToken(const Executor::KeepAlive<ExecutorT>& ka) {
  return ka.copy();
}

// Awaiter to implement Executor::after.
class Executor::TimeAwaiter {
 public:
  TimeAwaiter(KeepAlive<> ex, Executor::Duration dur, uint64_t schedule_info, Slot* slot)
      : _ex(std::move(ex)), _dur(dur), _schedule_info(schedule_info), _slot(slot) {}

 public:
  bool await_ready() const noexcept { return signalHelper{Terminate}.hasCanceled(_slot); }

  template <typename PromiseType>
  void await_suspend(coro::CoroHandle<PromiseType> continuation) {
    auto executor = _ex;
    _ex->schedule([executor = std::move(executor), continuation]() mutable { continuation.resume(); }, _dur, _schedule_info, _slot);
  }
  void await_resume() { signalHelper{Terminate}.checkHasCanceled(_slot, "async_simple's timer is canceled!"); }

 private:
  KeepAlive<> _ex;
  Executor::Duration _dur;
  uint64_t _schedule_info;
  Slot* _slot;
};

// Awaitable to implement Executor::after.
class Executor::TimeAwaitable {
 public:
  TimeAwaitable(KeepAlive<> ex, Executor::Duration dur, uint64_t schedule_info, Slot* slot)
      : _ex(std::move(ex)), _dur(dur), _schedule_info(schedule_info), _slot(slot) {}

  auto coAwait(Executor*) { return Executor::TimeAwaiter(_ex, _dur, _schedule_info, _slot); }

 private:
  KeepAlive<> _ex;
  Executor::Duration _dur;
  uint64_t _schedule_info;
  Slot* _slot;
};

Executor::TimeAwaitable inline Executor::after(Executor::Duration dur) {
  return Executor::TimeAwaitable(this, dur, static_cast<uint64_t>(Executor::Priority::DEFAULT), nullptr);
}

Executor::TimeAwaitable inline Executor::after(Executor::Duration dur, uint64_t schedule_info, Slot* slot) {
  return Executor::TimeAwaitable(this, dur, schedule_info, slot);
}

}  // namespace async_simple

#endif
