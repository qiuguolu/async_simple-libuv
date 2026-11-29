/*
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

#include <chrono>
#include <future>
#include <memory>
#include <optional>
#include <stdexcept>
#include <thread>

#include "async_simple/Signal.h"
#include "async_simple/coro/Collect.h"
#include "async_simple/coro/Dispatch.h"
#include "async_simple/coro/FutureAwaiter.h"
#include "async_simple/coro/ResumeBySchedule.h"
#include "async_simple/coro/Sleep.h"
#include "async_simple/executors/UvExecutor.h"
#include "async_simple/test/unittest.h"

using namespace std::chrono_literals;
using async_simple::Executor;
using async_simple::Future;
using async_simple::Promise;
using async_simple::Signal;
using async_simple::SignalType;
using async_simple::Try;
using async_simple::coro::Lazy;
using async_simple::executors::UvExecutor;

namespace {

template <typename T>
T wait(std::future<T>& value) {
  if (value.wait_for(3s) != std::future_status::ready) {
    throw std::runtime_error("future timed out");
  }
  return value.get();
}

template <typename T>
std::future<T> launch(Lazy<T> task, UvExecutor& executor) {
  auto result = std::make_shared<std::promise<T>>();
  auto future = result->get_future();
  std::move(task).via(&executor).start([result](Try<T> outcome) {
    if (outcome.hasError()) {
      result->set_exception(outcome.getException());
    } else if constexpr (std::is_void_v<T>) {
      result->set_value();
    } else {
      result->set_value(std::move(outcome).value());
    }
  });
  return future;
}

void barrier(UvExecutor& executor) {
  auto passed = std::make_shared<std::promise<void>>();
  auto ready = passed->get_future();
  EXPECT_TRUE(executor.schedule([passed] { passed->set_value(); })) << "barrier rejected";
  wait(ready);
}

std::future<void> stopAndJoin(UvExecutor& executor) {
  executor.stop();
  return std::async(std::launch::async, [&executor] { executor.join(); });
}

void expectBlocked(std::future<void>& joined) {
  EXPECT_EQ(joined.wait_for(40ms), std::future_status::timeout) << "join returned while an asynchronous owner still existed";
}

Lazy<int> readFuture(Future<int> future) { co_return co_await std::move(future); }

Lazy<int> constant(int value) { co_return value; }

Lazy<int> nestedTask(UvExecutor& executor, Future<int> input) {
  auto values = co_await async_simple::coro::collectAll(readFuture(std::move(input)), constant(2));
  EXPECT_TRUE(executor.currentThreadInExecutor()) << "nested Future resumed off-loop";
  co_await async_simple::coro::Yield{};
  co_await async_simple::coro::sleep(5ms);
  EXPECT_TRUE(executor.currentThreadInExecutor()) << "Yield/sleep resumed off-loop";
  co_return std::get<0>(values).value() * std::get<1>(values).value();
}

TEST(UvExecutorCoroTest, testDirectLazy) {
  auto executorOwner = UvExecutor::create();
  ASSERT_NE(executorOwner, nullptr);
  auto& executor = *executorOwner;
  Promise<int> producer;
  auto result = launch(nestedTask(executor, producer.getFuture()), executor);
  barrier(executor);
  auto joined = stopAndJoin(executor);
  expectBlocked(joined);  // Queue is empty; the Future has not completed.
  producer.setValue(21);
  EXPECT_EQ(wait(result), 42) << "nested Lazy result mismatch";
  wait(joined);
}

TEST(UvExecutorCoroTest, testUnstartedBoundLazy) {
  auto executorOwner = UvExecutor::create();
  ASSERT_NE(executorOwner, nullptr);
  auto& executor = *executorOwner;
  std::optional<async_simple::coro::RescheduleLazy<int>> bound;
  bound.emplace(constant(7).via(async_simple::getKeepAliveToken(&executor)));
  auto joined = stopAndJoin(executor);
  expectBlocked(joined);
  bound.reset();
  wait(joined);
}

Lazy<int> directStartTask(UvExecutor& executor, Future<int> future) {
  co_await async_simple::coro::Yield{};
  EXPECT_TRUE(executor.currentThreadInExecutor()) << "directlyStart Yield resumed off-loop";
  co_return co_await async_simple::coro::ResumeBySchedule(std::move(future));
}

TEST(UvExecutorCoroTest, testDirectStartAndResumeBySchedule) {
  auto executorOwner = UvExecutor::create();
  ASSERT_NE(executorOwner, nullptr);
  auto& executor = *executorOwner;
  Promise<int> producer;
  auto result = std::make_shared<std::promise<int>>();
  auto ready = result->get_future();
  directStartTask(executor, producer.getFuture())
      .directlyStart(
          [result](Try<int> value) {
            if (value.hasError()) {
              result->set_exception(value.getException());
            } else {
              result->set_value(std::move(value).value());
            }
          },
          async_simple::getKeepAliveToken(&executor));
  barrier(executor);
  auto joined = stopAndJoin(executor);
  expectBlocked(joined);
  producer.setValue(9);
  EXPECT_EQ(wait(ready), 9) << "ResumeBySchedule result mismatch";
  wait(joined);
}

Lazy<void> cancelledFuture(Future<int> input) { (void)co_await std::move(input); }

void expectCancelled(std::future<void>& result) { EXPECT_THROW(wait(result), async_simple::SignalException); }

TEST(UvExecutorCoroTest, testCancelledFutureLateCompletion) {
  Promise<int> producer;
  auto signal = Signal::create();
  {
    auto executorOwner = UvExecutor::create();
    ASSERT_NE(executorOwner, nullptr);
    auto& executor = *executorOwner;
    auto result = launch(cancelledFuture(producer.getFuture()).setLazyLocal(signal.get()), executor);
    barrier(executor);
    signal->emits(SignalType::Terminate);
    expectCancelled(result);
    auto joined = stopAndJoin(executor);
    // An unbound source Future's losing callback is inert. An indefinitely
    // pending producer must not retain the cancelled waiter's executor.
    wait(joined);
  }
  producer.setValue(17);  // Both the awaiting frame and executor are now gone.
}

TEST(UvExecutorCoroTest, testCompletedFutureReleasesCancellationHandler) {
  auto signal = Signal::create();
  {
    auto executorOwner = UvExecutor::create();
    ASSERT_NE(executorOwner, nullptr);
    auto& executor = *executorOwner;
    Promise<int> producer;
    auto result = launch(readFuture(producer.getFuture()).setLazyLocal(signal.get()), executor);
    barrier(executor);
    producer.setValue(11);
    EXPECT_EQ(wait(result), 11) << "cancellable Future result mismatch";
    auto joined = stopAndJoin(executor);
    wait(joined);  // Signal deliberately remains alive and has never fired.
  }
  // A late signal after destruction must find no handler touching the old
  // frame or its executor. The producer won the atomic arbitration above.
  signal->emits(SignalType::Terminate);
}

TEST(UvExecutorCoroTest, testCancellationPreservesExplicitFutureBinding) {
  auto executorOwner = UvExecutor::create();
  ASSERT_NE(executorOwner, nullptr);
  auto& executor = *executorOwner;
  Promise<int> producer;
  auto signal = Signal::create();
  auto source = producer.getFuture().via(&executor);
  auto result = launch(cancelledFuture(std::move(source)).setLazyLocal(signal.get()), executor);
  barrier(executor);
  signal->emits(SignalType::Terminate);
  expectCancelled(result);
  auto joined = stopAndJoin(executor);
  // Unlike the inert resume callback, this source was explicitly bound by
  // its caller. The awaiter must not silently erase that independent owner.
  expectBlocked(joined);
  producer.setValue(19);
  wait(joined);
}

Lazy<void> cancelledTimer() { co_await async_simple::coro::sleep(24h); }

TEST(UvExecutorCoroTest, testCancelledSleep) {
  auto executorOwner = UvExecutor::create();
  ASSERT_NE(executorOwner, nullptr);
  auto& executor = *executorOwner;
  auto signal = Signal::create();
  auto result = launch(cancelledTimer().setLazyLocal(signal.get()), executor);
  barrier(executor);
  auto joined = stopAndJoin(executor);
  expectBlocked(joined);
  signal->emits(SignalType::Terminate);
  expectCancelled(result);
  wait(joined);
}

Lazy<void> dispatchChild(UvExecutor& target, Future<int> input) {
  co_await async_simple::coro::dispatch(async_simple::getKeepAliveToken(&target));
  EXPECT_TRUE(target.currentThreadInExecutor()) << "dispatch reached wrong thread";
  EXPECT_EQ(co_await async_simple::CurrentExecutor{}, &target) << "dispatch did not replace current executor";
  EXPECT_EQ((co_await std::move(input)), 23) << "dispatch Future value mismatch";
  co_await async_simple::coro::sleep(5ms);
}

Lazy<void> dispatchParent(UvExecutor& target, Future<int> input) {
  co_await dispatchChild(target, std::move(input));
  EXPECT_TRUE(target.currentThreadInExecutor()) << "parent lost dispatched thread";
  EXPECT_EQ(co_await async_simple::CurrentExecutor{}, &target) << "parent did not inherit dispatched executor";
}

TEST(UvExecutorCoroTest, testCrossExecutorDispatch) {
  auto sourceOwner = UvExecutor::create();
  ASSERT_NE(sourceOwner, nullptr);
  auto& source = *sourceOwner;
  auto targetOwner = UvExecutor::create();
  ASSERT_NE(targetOwner, nullptr);
  auto& target = *targetOwner;
  Promise<int> producer;
  auto completion = std::make_shared<std::promise<void>>();
  auto result = completion->get_future();
  dispatchParent(target, producer.getFuture()).via(&source).start([completion, &target](Try<void> value) {
    try {
      value.value();
      EXPECT_TRUE(target.currentThreadInExecutor()) << "dispatched root callback left target";
      completion->set_value();
    } catch (...) {
      completion->set_exception(std::current_exception());
    }
  });
  barrier(source);
  barrier(target);
  auto sourceJoined = stopAndJoin(source);
  auto targetJoined = stopAndJoin(target);
  wait(sourceJoined);  // Entire Lazy chain migrated; source is no longer
                       // needed.
  expectBlocked(targetJoined);
  EXPECT_EQ(result.wait_for(0ms), std::future_status::timeout) << "dispatched root completed before its pending Future";
  producer.setValue(23);
  wait(result);
  wait(targetJoined);
}

class DispatchFailureExecutor final : public Executor {
 public:
  enum class Mode { Reject, ThrowBefore, ThrowAfter, EnqueueThenReject, EnqueueThenThrow };
  explicit DispatchFailureExecutor(Mode mode) : mode_(mode) {}
  bool schedule(Func function) override {
    if (mode_ == Mode::Reject) {
      return false;
    }
    if (mode_ == Mode::ThrowBefore) {
      throw std::runtime_error("before dispatch");
    }
    if (mode_ == Mode::EnqueueThenReject || mode_ == Mode::EnqueueThenThrow) {
      queued_ = std::move(function);
      if (mode_ == Mode::EnqueueThenReject) {
        return false;
      }
      throw std::runtime_error("after enqueueing dispatch");
    }
    function();
    throw std::runtime_error("after inline dispatch");
  }
  void runQueued() {
    auto function = std::move(queued_);
    if (function) {
      function();
    }
  }

 private:
  Mode mode_;
  Func queued_;
};

Lazy<void> recoverFailedDispatch(UvExecutor& source, Executor& target, bool expectFailure) {
  bool failed = false;
  try {
    co_await async_simple::coro::dispatch(&target);
  } catch (const std::runtime_error&) {
    failed = true;
  }
  EXPECT_EQ(failed, expectFailure) << "dispatch failure reported incorrectly";
  auto* current = co_await async_simple::CurrentExecutor{};
  EXPECT_EQ(current, (expectFailure ? static_cast<Executor*>(&source) : &target))
      << "failed dispatch did not restore the source executor";
}

TEST(UvExecutorCoroTest, testDispatchFailureSafety) {
  using Mode = DispatchFailureExecutor::Mode;
  for (auto mode : {Mode::Reject, Mode::ThrowBefore, Mode::ThrowAfter, Mode::EnqueueThenReject, Mode::EnqueueThenThrow}) {
    DispatchFailureExecutor target(mode);
    auto sourceOwner = UvExecutor::create();
    ASSERT_NE(sourceOwner, nullptr);
    auto& source = *sourceOwner;
    auto result = launch(recoverFailedDispatch(source, target, mode != Mode::ThrowAfter), source);
    wait(result);
    auto joined = stopAndJoin(source);
    wait(joined);
    target.runQueued();  // A rejected late callback must not touch the dead
                         // frame.
  }
}

TEST(UvExecutorCoroTest, testLazyStartSchedulingFailureSafety) {
  using Mode = DispatchFailureExecutor::Mode;
  for (auto mode : {Mode::Reject, Mode::ThrowBefore, Mode::ThrowAfter, Mode::EnqueueThenReject, Mode::EnqueueThenThrow}) {
    DispatchFailureExecutor target(mode);
    unsigned completions = 0;
    bool threw = false;
    try {
      constant(7).via(&target).start([&](Try<int> result) {
        ++completions;
        EXPECT_EQ(result.value(), 7);
      });
    } catch (const std::runtime_error&) {
      threw = true;
    }
    const bool completedInline = mode == Mode::ThrowAfter;
    EXPECT_EQ(threw, !completedInline);
    EXPECT_EQ(completions, completedInline ? 1u : 0u);
    target.runQueued();
    EXPECT_EQ(completions, completedInline ? 1u : 0u);
  }
}

Lazy<void> yieldOnce() { co_await async_simple::coro::Yield{}; }

TEST(UvExecutorCoroTest, testYieldSchedulingFailureSafety) {
  using Mode = DispatchFailureExecutor::Mode;
  for (auto mode : {Mode::Reject, Mode::ThrowBefore, Mode::ThrowAfter, Mode::EnqueueThenReject, Mode::EnqueueThenThrow}) {
    DispatchFailureExecutor target(mode);
    unsigned completions = 0;
    bool failed = false;
    yieldOnce().directlyStart(
        [&](Try<void> result) {
          ++completions;
          failed = result.hasError();
        },
        &target);
    EXPECT_EQ(completions, 1u);
    EXPECT_EQ(failed, mode != Mode::ThrowAfter);
    target.runQueued();
    EXPECT_EQ(completions, 1u);
  }
}

struct ForeignGate {
  std::promise<std::coroutine_handle<>> suspended;
};

struct ForeignAwaiter {
  std::shared_ptr<ForeignGate> gate;
  bool await_ready() const { return false; }
  void await_suspend(std::coroutine_handle<> continuation) { gate->suspended.set_value(continuation); }
  void await_resume() const {}
};

Lazy<void> awaitForeign(UvExecutor& executor, std::shared_ptr<ForeignGate> gate) {
  co_await ForeignAwaiter{std::move(gate)};
  EXPECT_TRUE(executor.currentThreadInExecutor()) << "ViaCoroutine resumed off-loop";
}

TEST(UvExecutorCoroTest, testForeignAwaiterBridge) {
  auto executorOwner = UvExecutor::create();
  ASSERT_NE(executorOwner, nullptr);
  auto& executor = *executorOwner;
  auto gate = std::make_shared<ForeignGate>();
  auto registered = gate->suspended.get_future();
  auto result = launch(awaitForeign(executor, gate), executor);
  auto continuation = wait(registered);
  auto joined = stopAndJoin(executor);
  expectBlocked(joined);
  continuation.resume();  // Deliberately on this external thread.
  wait(result);
  wait(joined);
}

template <SignalType Cancel = SignalType::None>
Lazy<void> race(Future<int> first, Future<int> late) {
  auto result = co_await async_simple::coro::collectAny<Cancel>(readFuture(std::move(first)), readFuture(std::move(late)));
  EXPECT_EQ(result.index(), 0) << "collectAny winner mismatch";
  if (result.index() == 0) {
    EXPECT_EQ(std::get<0>(result).value(), 3) << "collectAny winner value mismatch";
  }
}

TEST(UvExecutorCoroTest, testCollectAnyLateChild) {
  auto executorOwner = UvExecutor::create();
  ASSERT_NE(executorOwner, nullptr);
  auto& executor = *executorOwner;
  Promise<int> first, late;
  auto result = launch(race(first.getFuture(), late.getFuture()), executor);
  barrier(executor);
  first.setValue(3);
  wait(result);
  barrier(executor);
  auto joined = stopAndJoin(executor);
  expectBlocked(joined);
  late.setValue(4);
  wait(joined);
}

TEST(UvExecutorCoroTest, testCollectAnyCancelledLateChild) {
  Promise<int> first, late;
  {
    auto executorOwner = UvExecutor::create();
    ASSERT_NE(executorOwner, nullptr);
    auto& executor = *executorOwner;
    auto result = launch(race<SignalType::Terminate>(first.getFuture(), late.getFuture()), executor);
    barrier(executor);
    first.setValue(3);
    wait(result);
    auto joined = stopAndJoin(executor);
    wait(joined);  // The losing child has cancelled its unbound Future wait.
  }
  late.setValue(4);  // Inert loser callback after executor destruction.
}

}  // namespace
