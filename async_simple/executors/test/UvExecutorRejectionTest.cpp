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

#include <atomic>
#include <chrono>
#include <future>
#include <initializer_list>
#include <memory>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

#include "async_simple/Executor.h"
#include "async_simple/Promise.h"
#include "async_simple/Signal.h"
#include "async_simple/coro/FutureAwaiter.h"
#include "async_simple/coro/ResumeBySchedule.h"
#include "async_simple/test/unittest.h"

using namespace std::chrono_literals;
using async_simple::Executor;
using async_simple::Future;
using async_simple::Promise;
using async_simple::Try;
using async_simple::coro::Lazy;

namespace {

enum class Submission { Reject, Throw, DeferredReject, DeferredThrow, InlineReject, InlineThrow, InlineAccept };

class RejectionExecutor final : public Executor {
 public:
  explicit RejectionExecutor(Submission submission) : submission_(submission) {}

  bool schedule(Func func) override {
    switch (submission_) {
      case Submission::Reject:
        return false;
      case Submission::Throw:
        throw std::runtime_error("submission failed");
      case Submission::DeferredReject:
        deferred_.push_back(std::move(func));
        return false;
      case Submission::DeferredThrow:
        deferred_.push_back(std::move(func));
        throw std::runtime_error("submission failed after queueing");
      case Submission::InlineReject:
        func();
        return false;
      case Submission::InlineThrow:
        func();
        throw std::runtime_error("submission failed after execution");
      case Submission::InlineAccept:
        func();
        return true;
    }
    std::terminate();
  }

  bool currentThreadInExecutor() const override { return false; }
  Context checkout() override {
    if (beforeCheckout_) {
      auto callback = std::move(beforeCheckout_);
      callback();
    }
    return this;
  }
  bool checkin(Func func, Context, async_simple::ScheduleOptions) override { return schedule(std::move(func)); }

  void runDeferred() {
    auto work = std::move(deferred_);
    for (auto& func : work) {
      func();
    }
  }

  void discardDeferred() { deferred_.clear(); }
  void beforeCheckout(Func func) { beforeCheckout_ = std::move(func); }

 private:
  Submission submission_;
  std::vector<Func> deferred_;
  Func beforeCheckout_;
};

Lazy<int> awaitInput(Future<int> input, std::atomic<bool>& succeeded, bool useSchedule, std::thread::id* errorThread = nullptr) {
  try {
    int value;
    if (useSchedule) {
      value = co_await async_simple::coro::ResumeBySchedule(std::move(input));
    } else {
      value = co_await std::move(input);
    }
    succeeded.store(true);
    co_return value;
  } catch (...) {
    if (errorThread) {
      *errorThread = std::this_thread::get_id();
    }
    throw;
  }
}

std::future<Try<int>> launch(Lazy<int> task, Executor& executor, const std::shared_ptr<std::atomic<unsigned>>& completions) {
  auto result = std::make_shared<std::promise<Try<int>>>();
  auto future = result->get_future();
  std::move(task).directlyStart(
      [result, completions](Try<int> value) {
        completions->fetch_add(1);
        result->set_value(std::move(value));
      },
      async_simple::getKeepAliveToken(&executor));
  return future;
}

void expectRejected(std::future<Try<int>>& result) {
  ASSERT_EQ(result.wait_for(3s), std::future_status::ready);
  auto outcome = result.get();
  ASSERT_TRUE(outcome.hasError());
  EXPECT_THROW(outcome.value(), std::runtime_error);
}

TEST(UvExecutorRejectionTest, testFutureResumptionRejectionCompletesWithError) {
  for (auto submission : {Submission::Reject, Submission::Throw, Submission::DeferredReject, Submission::DeferredThrow}) {
    RejectionExecutor executor(submission);
    Promise<int> producer;
    std::atomic<bool> succeeded{false};
    auto completions = std::make_shared<std::atomic<unsigned>>(0);
    auto result = launch(awaitInput(producer.getFuture(), succeeded, false), executor, completions);
    producer.setValue(42);
    expectRejected(result);
    EXPECT_FALSE(succeeded.load());
    executor.runDeferred();
    EXPECT_EQ(completions->load(), 1u);
  }
}

TEST(UvExecutorRejectionTest, testResumeByScheduleRejectionCompletesWithError) {
  for (auto submission : {Submission::Reject, Submission::Throw, Submission::DeferredReject, Submission::DeferredThrow}) {
    RejectionExecutor executor(submission);
    Promise<int> producer;
    std::atomic<bool> succeeded{false};
    auto completions = std::make_shared<std::atomic<unsigned>>(0);
    auto result = launch(awaitInput(producer.getFuture(), succeeded, true), executor, completions);
    producer.setValue(42);
    expectRejected(result);
    EXPECT_FALSE(succeeded.load());
    executor.runDeferred();
    EXPECT_EQ(completions->load(), 1u);
  }
}

TEST(UvExecutorRejectionTest, testInlineResumptionThenFailureDoesNotResumeTwice) {
  for (auto submission : {Submission::InlineReject, Submission::InlineThrow}) {
    for (bool useSchedule : {false, true}) {
      RejectionExecutor executor(submission);
      Promise<int> producer;
      std::atomic<bool> succeeded{false};
      auto completions = std::make_shared<std::atomic<unsigned>>(0);
      auto result = launch(awaitInput(producer.getFuture(), succeeded, useSchedule), executor, completions);
      producer.setValue(42);
      ASSERT_EQ(result.wait_for(3s), std::future_status::ready);
      EXPECT_EQ(result.get().value(), 42);
      EXPECT_TRUE(succeeded.load());
      EXPECT_EQ(completions->load(), 1u);
    }
  }
}

TEST(UvExecutorRejectionTest, testErrorCleanupRunsOnTheNotifyingThread) {
  for (bool useSchedule : {false, true}) {
    RejectionExecutor executor(Submission::Reject);
    Promise<int> producer;
    std::atomic<bool> succeeded{false};
    std::thread::id errorThread;
    auto completions = std::make_shared<std::atomic<unsigned>>(0);
    auto result = launch(awaitInput(producer.getFuture(), succeeded, useSchedule, &errorThread), executor, completions);
    std::thread notifier([producer = std::move(producer)]() mutable { producer.setValue(42); });
    auto notifierId = notifier.get_id();
    notifier.join();
    expectRejected(result);
    EXPECT_EQ(errorThread, notifierId);
    EXPECT_FALSE(succeeded.load());
    EXPECT_EQ(completions->load(), 1u);
  }
}

TEST(UvExecutorRejectionTest, testCancellableFutureRejectionDisarmsLateSignal) {
  for (auto submission : {Submission::Reject, Submission::Throw, Submission::DeferredReject, Submission::DeferredThrow}) {
    RejectionExecutor executor(submission);
    Promise<int> producer;
    auto signal = async_simple::Signal::create();
    std::atomic<bool> succeeded{false};
    auto completions = std::make_shared<std::atomic<unsigned>>(0);
    auto task = awaitInput(producer.getFuture(), succeeded, false).setLazyLocal(signal.get());
    auto result = launch(std::move(task), executor, completions);
    producer.setValue(42);
    expectRejected(result);
    signal->emits(async_simple::SignalType::Terminate);
    executor.runDeferred();
    EXPECT_FALSE(succeeded.load());
    EXPECT_EQ(completions->load(), 1u);
  }
}

TEST(UvExecutorRejectionTest, testRejectedCancellationLeavesLateProducerInert) {
  for (auto submission : {Submission::Reject, Submission::Throw, Submission::DeferredReject, Submission::DeferredThrow}) {
    RejectionExecutor executor(submission);
    Promise<int> producer;
    auto signal = async_simple::Signal::create();
    std::atomic<bool> succeeded{false};
    auto completions = std::make_shared<std::atomic<unsigned>>(0);
    auto task = awaitInput(producer.getFuture(), succeeded, false).setLazyLocal(signal.get());
    auto result = launch(std::move(task), executor, completions);
    signal->emits(async_simple::SignalType::Terminate);
    expectRejected(result);
    producer.setValue(42);
    executor.runDeferred();
    EXPECT_FALSE(succeeded.load());
    EXPECT_EQ(completions->load(), 1u);
  }
}

TEST(UvExecutorRejectionTest, testRejectedFutureContinuationBreaksDownstreamPromise) {
  RejectionExecutor executor(Submission::Reject);
  Promise<int> producer;
  std::atomic<bool> succeeded{false};
  auto result = producer.getFuture().via(&executor).thenValue([&succeeded](int value) {
    succeeded.store(true);
    return value;
  });
  producer.setValue(42);
  ASSERT_TRUE(result.hasResult());
  EXPECT_THROW(std::move(result).get(), std::runtime_error);
  EXPECT_FALSE(succeeded.load());
}

TEST(UvExecutorRejectionTest, testBoundSourceRejectionCompletesWithError) {
  for (bool useSchedule : {false, true}) {
    RejectionExecutor source(Submission::Reject);
    RejectionExecutor target(Submission::InlineAccept);
    Promise<int> producer;
    std::atomic<bool> succeeded{false};
    auto completions = std::make_shared<std::atomic<unsigned>>(0);
    auto input = producer.getFuture().via(&source);
    auto result = launch(awaitInput(std::move(input), succeeded, useSchedule), target, completions);
    producer.setValue(42);
    expectRejected(result);
    EXPECT_FALSE(succeeded.load());
    EXPECT_EQ(completions->load(), 1u);
  }
}

TEST(UvExecutorRejectionTest, testDiscardedSourceCallbacksCompleteWithError) {
  for (auto submission : {Submission::DeferredReject, Submission::DeferredThrow}) {
    for (bool useSchedule : {false, true}) {
      RejectionExecutor source(submission);
      RejectionExecutor target(Submission::InlineAccept);
      Promise<int> producer;
      std::atomic<bool> succeeded{false};
      auto completions = std::make_shared<std::atomic<unsigned>>(0);
      auto input = producer.getFuture().via(&source);
      auto result = launch(awaitInput(std::move(input), succeeded, useSchedule), target, completions);
      producer.setValue(42);
      // This deliberately broken executor retains work after rejecting it.
      // Until it actually discards the callback, no drop can be observed.
      source.discardDeferred();
      expectRejected(result);
      EXPECT_FALSE(succeeded.load());
      EXPECT_EQ(completions->load(), 1u);
    }
  }
}

TEST(UvExecutorRejectionTest, testCancellationThenSourceDiscardDoesNotResumeTwice) {
  for (auto submission : {Submission::Reject, Submission::DeferredReject, Submission::DeferredThrow}) {
    RejectionExecutor source(submission);
    RejectionExecutor target(Submission::InlineAccept);
    Promise<int> producer;
    auto signal = async_simple::Signal::create();
    std::atomic<bool> succeeded{false};
    auto completions = std::make_shared<std::atomic<unsigned>>(0);
    auto input = producer.getFuture().via(&source);
    auto task = awaitInput(std::move(input), succeeded, false).setLazyLocal(signal.get());
    auto result = launch(std::move(task), target, completions);
    signal->emits(async_simple::SignalType::Terminate);
    expectRejected(result);
    producer.setValue(42);
    source.discardDeferred();
    EXPECT_FALSE(succeeded.load());
    EXPECT_EQ(completions->load(), 1u);
  }
}

TEST(UvExecutorRejectionTest, testReadySourceDiscardDuringRegistrationCompletesWithError) {
  RejectionExecutor source(Submission::Reject);
  RejectionExecutor target(Submission::InlineAccept);
  Promise<int> producer;
  std::atomic<bool> succeeded{false};
  auto completions = std::make_shared<std::atomic<unsigned>>(0);
  auto input = producer.getFuture().via(&source);
  // Complete after await_ready reports false, but before registering the
  // continuation. Its source-bound submission now rejects synchronously.
  target.beforeCheckout([&producer] { producer.setValue(42); });
  auto result = launch(awaitInput(std::move(input), succeeded, false), target, completions);
  expectRejected(result);
  EXPECT_FALSE(succeeded.load());
  EXPECT_EQ(completions->load(), 1u);
}

TEST(UvExecutorRejectionTest, testSourceInlineExecutionThenThrowDuringRegistrationDoesNotResumeTwice) {
  for (auto submission : {Submission::InlineReject, Submission::InlineThrow}) {
    RejectionExecutor source(submission);
    RejectionExecutor target(Submission::InlineAccept);
    Promise<int> producer;
    std::atomic<bool> succeeded{false};
    auto completions = std::make_shared<std::atomic<unsigned>>(0);
    auto input = producer.getFuture().via(&source);
    target.beforeCheckout([&producer] { producer.setValue(42); });
    auto result = launch(awaitInput(std::move(input), succeeded, false), target, completions);
    ASSERT_EQ(result.wait_for(3s), std::future_status::ready);
    EXPECT_EQ(result.get().value(), 42);
    EXPECT_TRUE(succeeded.load());
    EXPECT_EQ(completions->load(), 1u);
  }
}

struct ForeignAwaiter {
  std::coroutine_handle<>* continuation;
  bool suspend;

  bool await_ready() const noexcept { return false; }
  bool await_suspend(std::coroutine_handle<> handle) const noexcept {
    if (suspend) {
      *continuation = handle;
    }
    return suspend;
  }
  int await_resume() const noexcept { return 42; }
};

Lazy<int> awaitForeign(std::coroutine_handle<>& continuation, bool suspend = true) {
  co_return co_await ForeignAwaiter{&continuation, suspend};
}

void runRejectedForeign() {
  RejectionExecutor executor(Submission::Reject);
  std::coroutine_handle<> continuation;
  std::move(awaitForeign(continuation)).directlyStart([](Try<int>) {}, async_simple::getKeepAliveToken(&executor));
  continuation.resume();
}

TEST(UvExecutorRejectionTest, testForeignAwaiterRejectionHasExplicitFatalBoundary) {
  EXPECT_DEATH(runRejectedForeign(), "ViaCoroutine cannot restore its executor context");
}

TEST(UvExecutorRejectionTest, testForeignInlineResumptionThenFailureDoesNotTerminate) {
  for (auto submission : {Submission::InlineReject, Submission::InlineThrow}) {
    RejectionExecutor executor(submission);
    std::coroutine_handle<> continuation;
    auto completions = std::make_shared<std::atomic<unsigned>>(0);
    auto result = launch(awaitForeign(continuation), executor, completions);
    continuation.resume();
    ASSERT_EQ(result.wait_for(3s), std::future_status::ready);
    EXPECT_EQ(result.get().value(), 42);
    EXPECT_EQ(completions->load(), 1u);
  }
}

TEST(UvExecutorRejectionTest, testForeignSynchronousCheckinRejectionBecomesError) {
  RejectionExecutor executor(Submission::Reject);
  std::coroutine_handle<> continuation;
  auto completions = std::make_shared<std::atomic<unsigned>>(0);
  auto result = launch(awaitForeign(continuation, false), executor, completions);
  expectRejected(result);
  EXPECT_EQ(completions->load(), 1u);
}

}  // namespace
