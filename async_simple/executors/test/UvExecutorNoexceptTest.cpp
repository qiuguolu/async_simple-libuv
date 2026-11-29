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

#include <array>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <exception>
#include <future>
#include <memory>
#include <new>
#include <optional>
#include <stdexcept>
#include <thread>
#include <utility>

#include "async_simple/Promise.h"
#include "async_simple/coro/FutureAwaiter.h"
#include "async_simple/coro/Lazy.h"
#include "async_simple/coro/ResumeBySchedule.h"
#include "async_simple/executors/UvExecutor.h"
#include "async_simple/test/unittest.h"

using namespace std::chrono_literals;
using async_simple::Executor;
using async_simple::Future;
using async_simple::Promise;
using async_simple::coro::Lazy;
using async_simple::executors::UvExecutor;

namespace {

// Ordinary C++ allocation failures are isolated in this test executable.
// Only allocations on the injecting thread are affected; the loop can run.
thread_local std::size_t allocationsUntilFailure = 0;
thread_local bool allocationFailed = false;

bool shouldFailAllocation() noexcept {
  if (allocationsUntilFailure == 0) {
    return false;
  }
  if (--allocationsUntilFailure == 0) {
    allocationFailed = true;
    return true;
  }
  return false;
}

class AllocationFailure {
 public:
  explicit AllocationFailure(std::size_t index) noexcept {
    allocationFailed = false;
    allocationsUntilFailure = index;
  }
  ~AllocationFailure() { allocationsUntilFailure = 0; }
};

struct ThrowingCallback {
  ThrowingCallback() = default;
  ThrowingCallback(const ThrowingCallback&) { throw std::runtime_error("callback copy failed"); }
  ThrowingCallback(ThrowingCallback&&) noexcept = default;
  void operator()() const {}
};

struct ThrowingMoveCallback {
  ThrowingMoveCallback() = default;
  ThrowingMoveCallback(const ThrowingMoveCallback&) = default;
  ThrowingMoveCallback(ThrowingMoveCallback&&) { throw std::runtime_error("callback move failed"); }
  void operator()() const {}
};

template <typename Function>
void expectRuntimeError(Function&& function, const char* expected) {
  try {
    function();
    ADD_FAILURE() << "expected std::runtime_error(\"" << expected << "\")";
  } catch (const std::runtime_error& error) {
    EXPECT_STREQ(expected, error.what());
  }
}

Lazy<int> countTask(std::atomic<unsigned>& count) {
  count.fetch_add(1);
  co_return 42;
}

Lazy<void> voidTask() { co_return; }

Lazy<int> failingTask() {
  throw std::runtime_error("business failure");
  co_return 0;
}

Lazy<int> awaitTask(Future<int> input, std::atomic<bool>& succeeded, bool useSchedule) {
  int value;
  if (useSchedule) {
    value = co_await async_simple::coro::ResumeBySchedule(std::move(input));
  } else {
    value = co_await std::move(input);
  }
  succeeded.store(true);
  co_return value;
}

TEST(UvExecutorNoexceptTest, testInvalidSubmissionsThrow) {
  auto executor = UvExecutor::create();
  ASSERT_NE(executor, nullptr);
  EXPECT_THROW(executor->schedule(Executor::Func{}), std::invalid_argument);
  EXPECT_THROW(executor->post(Executor::Func{}), std::invalid_argument);
  EXPECT_THROW(executor->checkin(Executor::Func{}, nullptr), std::invalid_argument);
  int foreignContext = 0;
  EXPECT_THROW(executor->checkin([] {}, &foreignContext), std::invalid_argument);
  EXPECT_THROW(executor->getLoop(), std::logic_error);
  EXPECT_EQ(executor->checkout(), nullptr);
  EXPECT_EQ(executor->currentContextId(), 0u);
  EXPECT_EQ(executor->getIOExecutor(), nullptr);
  EXPECT_THROW((void)executor->stat(), std::logic_error);
  executor->stop();
  executor->join();
}

TEST(UvExecutorNoexceptTest, testThrowingCallablesThrow) {
  auto executor = UvExecutor::create();
  ASSERT_NE(executor, nullptr);
  ThrowingCallback callback;
  expectRuntimeError([&] { executor->schedule(callback); }, "callback copy failed");
  expectRuntimeError([&] { executor->schedule(callback, 0); }, "callback copy failed");
  expectRuntimeError([&] { executor->schedule_move_only(callback); }, "callback copy failed");
  expectRuntimeError([&] { executor->schedule_move_only(callback, 0); }, "callback copy failed");
  expectRuntimeError([&] { executor->post(callback); }, "callback copy failed");
  expectRuntimeError([&] { executor->checkin(callback, nullptr); }, "callback copy failed");
  ThrowingMoveCallback moving;
  expectRuntimeError([&] { executor->post(std::move(moving)); }, "callback move failed");
  executor->stop();
  executor->join();
}

TEST(UvExecutorNoexceptTest, testPostAllocationFailureDoesNotPoisonExecutor) {
  auto executor = UvExecutor::create();
  ASSERT_NE(executor, nullptr);
  for (std::size_t index : {1u, 2u}) {
    bool accepted = false;
    bool badAllocation = false;
    {
      AllocationFailure failure(index);
      try {
        accepted = executor->post([storage = std::array<char, 1024>{}] { (void)storage; });
      } catch (const std::bad_alloc&) {
        badAllocation = true;
      }
    }
    EXPECT_TRUE(badAllocation) << "index " << index;
    EXPECT_FALSE(accepted) << "index " << index;
    EXPECT_TRUE(allocationFailed) << "index " << index;
  }

  std::promise<void> entered;
  auto ready = entered.get_future();
  EXPECT_TRUE(executor->post([&entered] { entered.set_value(); }));
  EXPECT_EQ(ready.wait_for(3s), std::future_status::ready);
  executor->stop();
  executor->join();
}

TEST(UvExecutorNoexceptTest, testScheduleAllocationFailureDoesNotPoisonExecutor) {
  auto executor = UvExecutor::create();
  ASSERT_NE(executor, nullptr);
  bool badAllocation = false;
  {
    AllocationFailure failure(1);
    try {
      (void)executor->schedule([] {});
    } catch (const std::bad_alloc&) {
      badAllocation = true;
    }
  }
  EXPECT_TRUE(badAllocation);
  EXPECT_TRUE(allocationFailed);

  std::promise<void> entered;
  auto ready = entered.get_future();
  EXPECT_TRUE(executor->schedule([&entered] { entered.set_value(); }));
  EXPECT_EQ(ready.wait_for(3s), std::future_status::ready);
  executor->stop();
  executor->join();
}

TEST(UvExecutorNoexceptTest, testMoveOnlySubmissionFailureMatrix) {
  auto executor = UvExecutor::create();
  ASSERT_NE(executor, nullptr);
  std::promise<int> completed;
  auto result = completed.get_future();
  unsigned failures = 0;
  bool accepted = false;
  for (std::size_t index = 1; index <= 16; ++index) {
    auto callback = [value = std::make_unique<int>(42), &completed] { completed.set_value(*value); };
    bool badAllocation = false;
    {
      AllocationFailure failure(index);
      try {
        accepted = executor->schedule_move_only(std::move(callback));
      } catch (const std::bad_alloc&) {
        badAllocation = true;
        accepted = false;
      }
    }
    if (allocationFailed) {
      EXPECT_TRUE(badAllocation) << "index " << index;
      EXPECT_FALSE(accepted) << "index " << index;
      ++failures;
    } else {
      EXPECT_FALSE(badAllocation) << "index " << index;
      EXPECT_TRUE(accepted) << "index " << index;
      break;
    }
  }
  // schedule_move_only performs three allocations on this toolchain; the
  // callback (and its unique_ptr) is built outside the injection window.
  EXPECT_GE(failures, 3u);
  ASSERT_TRUE(accepted);
  ASSERT_EQ(result.wait_for(3s), std::future_status::ready);
  EXPECT_EQ(result.get(), 42);
  executor->stop();
  executor->join();
}

TEST(UvExecutorNoexceptTest, testQueueGrowthFailureKeepsQueueConsistent) {
  auto executor = UvExecutor::create();
  ASSERT_NE(executor, nullptr);
  std::promise<void> entered;
  auto started = entered.get_future();
  std::promise<void> release;
  auto gate = release.get_future();
  ASSERT_TRUE(executor->schedule([&] {
    entered.set_value();
    gate.wait();
  }));
  ASSERT_EQ(started.wait_for(3s), std::future_status::ready);

  std::atomic<unsigned> executed{0};
  unsigned acceptedCount = 0;
  bool rejected = false;
  for (unsigned index = 0; index < 1024; ++index) {
    bool badAllocation = false;
    {
      AllocationFailure failure(2);
      try {
        if (executor->post([&executed] { executed.fetch_add(1); })) {
          ++acceptedCount;
        }
      } catch (const std::bad_alloc&) {
        badAllocation = true;
      }
    }
    if (badAllocation) {
      rejected = allocationFailed;
      break;
    }
  }
  release.set_value();
  executor->stop();
  executor->join();
  EXPECT_TRUE(rejected) << "deque allocation failure was not reached";
  EXPECT_EQ(executed.load(), acceptedCount);
}

TEST(UvExecutorNoexceptTest, testWeakRefAllocationFailureThrows) {
  auto executor = UvExecutor::create();
  ASSERT_NE(executor, nullptr);
  bool badAllocation = false;
  {
    AllocationFailure failure(1);
    try {
      (void)executor->weakRef();
    } catch (const std::bad_alloc&) {
      badAllocation = true;
    }
  }
  EXPECT_TRUE(badAllocation);
  EXPECT_TRUE(allocationFailed);
  auto weak = executor->weakRef();
  EXPECT_TRUE(static_cast<bool>(weak));
  executor->stop();
  executor->join();
}

TEST(UvExecutorNoexceptTest, testThreadMisuseThrowsWithoutHanging) {
  auto executor = UvExecutor::create();
  ASSERT_NE(executor, nullptr);
  std::promise<bool> completed;
  auto result = completed.get_future();
  ASSERT_TRUE(executor->post([&] {
    try {
      executor->join();
      completed.set_value(false);
    } catch (const std::logic_error&) {
      completed.set_value(true);
    }
  }));
  ASSERT_EQ(result.wait_for(3s), std::future_status::ready);
  EXPECT_TRUE(result.get());

  executor->stop();
  executor->join();
  EXPECT_FALSE(executor->post([] {}));
  EXPECT_FALSE(executor->schedule([] {}));
  EXPECT_FALSE(executor->checkin([] {}, nullptr));
  EXPECT_NO_THROW(executor->join());
}

TEST(UvExecutorNoexceptTest, testSpawnInvalidEmptyAndStopped) {
  auto executor = UvExecutor::create();
  ASSERT_NE(executor, nullptr);
  auto empty = executor->spawn(Lazy<int>{nullptr});
  ASSERT_TRUE(empty.hasResult());
  EXPECT_THROW(std::move(empty).get(), std::logic_error);

  auto failure = executor->spawn(failingTask());
  EXPECT_THROW(std::move(failure).get(), std::runtime_error);
  auto success = executor->spawn(voidTask());
  EXPECT_NO_THROW(std::move(success).get());

  executor->stop();
  executor->join();
  EXPECT_THROW(executor->spawn(voidTask()), std::runtime_error);
}

TEST(UvExecutorNoexceptTest, testSpawnAllocationFailureMatrix) {
  unsigned failures = 0;
  bool reachedSuccess = false;
  for (std::size_t index = 1; index <= 16; ++index) {
    auto executor = UvExecutor::create();
    ASSERT_NE(executor, nullptr);
    std::atomic<unsigned> executed{0};
    // Creating the user's coroutine frame happens before the executor call.
    auto task = countTask(executed);
    std::optional<Future<int>> spawned;
    bool spawnThrew = false;
    {
      AllocationFailure failure(index);
      try {
        spawned.emplace(executor->spawn(std::move(task)));
      } catch (const std::bad_alloc&) {
        spawnThrew = true;
      }
    }

    if (spawnThrew) {
      ++failures;
      EXPECT_TRUE(allocationFailed) << "index " << index;
      EXPECT_EQ(executed.load(), 0u) << "index " << index;
      executor->stop();
      executor->join();
      continue;
    }

    ASSERT_TRUE(spawned.has_value()) << "index " << index;
    for (int wait = 0; wait < 100 && !spawned->hasResult(); ++wait) {
      std::this_thread::sleep_for(10ms);
    }
    ASSERT_TRUE(spawned->hasResult()) << "index " << index << ": spawn result was stranded";
    if (allocationFailed) {
      ++failures;
      EXPECT_THROW(std::move(*spawned).get(), std::bad_alloc) << "index " << index;
      EXPECT_EQ(executed.load(), 0u) << "index " << index;
    } else {
      EXPECT_EQ(std::move(*spawned).get(), 42) << "index " << index;
      EXPECT_EQ(executed.load(), 1u) << "index " << index;
      reachedSuccess = true;
    }
    executor->stop();
    executor->join();
  }
  EXPECT_GE(failures, 4u);
  EXPECT_TRUE(reachedSuccess);
}

TEST(UvExecutorNoexceptTest, testBoundSourceAllocationFailureCompletesFutureWithError) {
  for (bool useSchedule : {false, true}) {
    auto executor = UvExecutor::create();
    ASSERT_NE(executor, nullptr);
    Promise<int> producer;
    std::atomic<bool> succeeded{false};
    auto source = producer.getFuture().via(executor.get());
    auto spawned = executor->spawn(awaitTask(std::move(source), succeeded, useSchedule));

    std::promise<void> suspended;
    auto barrier = suspended.get_future();
    ASSERT_TRUE(executor->schedule([&suspended] { suspended.set_value(); }));
    ASSERT_EQ(barrier.wait_for(3s), std::future_status::ready);

    bool setValueThrew = false;
    {
      AllocationFailure failure(2);
      try {
        producer.setValue(42);
      } catch (...) {
        setValueThrew = true;
      }
    }
    EXPECT_FALSE(setValueThrew);
    EXPECT_TRUE(allocationFailed);
    for (int wait = 0; wait < 100 && !spawned.hasResult(); ++wait) {
      std::this_thread::sleep_for(10ms);
    }
    ASSERT_TRUE(spawned.hasResult()) << "bound source awaiter was stranded";
    EXPECT_THROW(std::move(spawned).get(), std::bad_alloc);
    EXPECT_FALSE(succeeded.load());
    executor->stop();
    executor->join();
  }
}

TEST(UvExecutorNoexceptTest, testRejectedCaptureCanReenterExecutorDuringDestruction) {
  auto executor = UvExecutor::create();
  ASSERT_NE(executor, nullptr);
  std::atomic<unsigned> destroyed{0};
  auto resource = std::shared_ptr<int>(new int(1), [&](int* value) {
    executor->stop();
    destroyed.fetch_add(1);
    delete value;
  });
  Executor::Func callback = [resource = std::move(resource)] {};
  executor->stop();
  EXPECT_FALSE(executor->post(std::move(callback)));
  callback = {};
  EXPECT_EQ(destroyed.load(), 1u);
  EXPECT_NO_THROW(executor->join());
}

}  // namespace

void* operator new(std::size_t size) {
  if (shouldFailAllocation()) {
    throw std::bad_alloc();
  }
  if (void* allocation = std::malloc(size == 0 ? 1 : size)) {
    return allocation;
  }
  throw std::bad_alloc();
}

void* operator new[](std::size_t size) { return ::operator new(size); }

void* operator new(std::size_t size, const std::nothrow_t&) noexcept {
  if (shouldFailAllocation()) {
    return nullptr;
  }
  return std::malloc(size == 0 ? 1 : size);
}

void* operator new[](std::size_t size, const std::nothrow_t& tag) noexcept { return ::operator new(size, tag); }

void operator delete(void* allocation) noexcept { std::free(allocation); }

void operator delete[](void* allocation) noexcept { std::free(allocation); }

void operator delete(void* allocation, std::size_t) noexcept { std::free(allocation); }

void operator delete[](void* allocation, std::size_t) noexcept { std::free(allocation); }

void operator delete(void* allocation, const std::nothrow_t&) noexcept { std::free(allocation); }

void operator delete[](void* allocation, const std::nothrow_t&) noexcept { std::free(allocation); }
