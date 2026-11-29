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
#include <cstdlib>
#include <future>
#include <initializer_list>
#include <memory>
#include <new>
#include <stdexcept>
#include <type_traits>
#include <utility>

#include "async_simple/executors/UvExecutor.h"
#include "async_simple/test/unittest.h"

using namespace std::chrono_literals;
using async_simple::executors::UvExecutor;

namespace {

static_assert(std::is_same_v<decltype(UvExecutor::create()), std::shared_ptr<UvExecutor>>);
static_assert(noexcept(UvExecutor::create()));
static_assert(noexcept(UvExecutor::create(std::declval<const UvExecutor::Options&>())));
static_assert(!std::is_default_constructible_v<UvExecutor>);
static_assert(!std::is_constructible_v<UvExecutor, const UvExecutor::Options&>);

// These hooks are installed before the first libuv call and remain installed
// throughout this separate test executable. Other libuv tests never see them.
std::atomic<std::size_t> allocationsUntilFailure{0};
std::atomic<std::size_t> liveUvAllocations{0};
std::atomic<bool> allocationFailed{false};

bool shouldFailAllocation() {
  auto remaining = allocationsUntilFailure.load();
  while (remaining != 0) {
    if (allocationsUntilFailure.compare_exchange_weak(remaining, remaining - 1)) {
      if (remaining == 1) {
        allocationFailed.store(true);
        return true;
      }
      return false;
    }
  }
  return false;
}

void* testMalloc(std::size_t size) {
  if (shouldFailAllocation()) {
    return nullptr;
  }
  void* result = std::malloc(size);
  if (result) {
    liveUvAllocations.fetch_add(1);
  }
  return result;
}

void* testRealloc(void* pointer, std::size_t size) {
  if (shouldFailAllocation()) {
    return nullptr;
  }
  void* result = std::realloc(pointer, size);
  if (!pointer && result) {
    liveUvAllocations.fetch_add(1);
  } else if (pointer && size == 0 && !result) {
    liveUvAllocations.fetch_sub(1);
  }
  return result;
}

void* testCalloc(std::size_t count, std::size_t size) {
  if (shouldFailAllocation()) {
    return nullptr;
  }
  void* result = std::calloc(count, size);
  if (result) {
    liveUvAllocations.fetch_add(1);
  }
  return result;
}

void testFree(void* pointer) {
  if (pointer) {
    liveUvAllocations.fetch_sub(1);
  }
  std::free(pointer);
}

class UvAllocatorEnvironment : public testing::Environment {
 public:
  void SetUp() override {
    const int status = uv_replace_allocator(testMalloc, testRealloc, testCalloc, testFree);
    ASSERT_EQ(status, 0);
    // Initialize libuv's process-global state before checking loop leaks.
    auto executor = UvExecutor::create();
    ASSERT_NE(executor, nullptr);
  }
};

[[maybe_unused]] auto* allocatorEnvironment = testing::AddGlobalTestEnvironment(new UvAllocatorEnvironment);

struct ThrowingCallback {
  bool failAllocation;

  explicit ThrowingCallback(bool allocation) : failAllocation(allocation) {}
  ThrowingCallback(ThrowingCallback&&) noexcept = default;
  ThrowingCallback(const ThrowingCallback& other) : failAllocation(other.failAllocation) {
    if (failAllocation) {
      throw std::bad_alloc();
    }
    throw std::runtime_error("callback copy failed");
  }
  void operator()(std::exception_ptr) const {}
};

TEST(UvExecutorFactoryTest, testDefaultFactoryReturnsReadySharedExecutor) {
  auto executor = UvExecutor::create();
  ASSERT_NE(executor, nullptr);
  auto sharedOwner = executor;
  executor.reset();

  auto completion = std::make_shared<std::promise<bool>>();
  auto future = completion->get_future();
  EXPECT_TRUE(sharedOwner->schedule([owner = sharedOwner.get(), completion] {
    completion->set_value(owner->currentThreadInExecutor() && owner->getLoop() != nullptr);
  }));
  ASSERT_EQ(future.wait_for(3s), std::future_status::ready);
  EXPECT_TRUE(future.get());
}

TEST(UvExecutorFactoryTest, testFactoryAcceptsCustomOptions) {
  UvExecutor::Options options;
  options.max_tasks_per_tick = 1;
  options.max_task_time_per_tick = 10us;
  std::promise<void> handled;
  auto future = handled.get_future();
  options.on_unhandled_exception = [&handled](std::exception_ptr error) {
    EXPECT_NE(error, nullptr);
    handled.set_value();
  };
  auto executor = UvExecutor::create(options);
  ASSERT_NE(executor, nullptr);
  EXPECT_TRUE(executor->schedule([] { throw std::runtime_error("task failed"); }));
  ASSERT_EQ(future.wait_for(3s), std::future_status::ready);
  future.get();
}

TEST(UvExecutorFactoryTest, testInvalidOptionsReturnNull) {
  UvExecutor::Options options;
  options.max_tasks_per_tick = 0;
  EXPECT_EQ(UvExecutor::create(options), nullptr);
  options.max_tasks_per_tick = 1;
  options.max_task_time_per_tick = 0us;
  EXPECT_EQ(UvExecutor::create(options), nullptr);
  options.max_task_time_per_tick = -1us;
  EXPECT_EQ(UvExecutor::create(options), nullptr);
}

TEST(UvExecutorFactoryTest, testOptionsCopyFailureReturnsNull) {
  for (bool failAllocation : {false, true}) {
    UvExecutor::Options options;
    options.on_unhandled_exception = ThrowingCallback(failAllocation);
    EXPECT_EQ(UvExecutor::create(options), nullptr);
  }
  EXPECT_NE(UvExecutor::create(), nullptr);
}

TEST(UvExecutorFactoryTest, testUvInitializationFailureReturnsNullAndReleasesAllocations) {
  // First allocation fails before the loop is initialized. The second fails
  // after earlier loop resources were acquired and must be rolled back.
  for (std::size_t failureIndex : {1u, 2u}) {
    const auto baseline = liveUvAllocations.load();
    allocationFailed.store(false);
    allocationsUntilFailure.store(failureIndex);
    auto executor = UvExecutor::create();
    allocationsUntilFailure.store(0);
    EXPECT_TRUE(allocationFailed.load()) << "allocation " << failureIndex << " was not reached";
    EXPECT_EQ(executor, nullptr);
    executor.reset();
    EXPECT_EQ(liveUvAllocations.load(), baseline) << "failed initialization leaked libuv resources";

    // A failed attempt must leave subsequent creation usable as well.
    executor = UvExecutor::create();
    ASSERT_NE(executor, nullptr);
    executor.reset();
    EXPECT_EQ(liveUvAllocations.load(), baseline);
  }
}

}  // namespace
