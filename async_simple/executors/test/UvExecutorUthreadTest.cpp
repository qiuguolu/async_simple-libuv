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
#include <stdexcept>
#include <thread>

#include "async_simple/executors/UvExecutor.h"
#include "async_simple/test/unittest.h"
#include "async_simple/uthread/Async.h"
#include "async_simple/uthread/Await.h"

namespace async_simple::executors {
namespace {

using namespace std::chrono_literals;

template <typename T>
T waitForResult(std::future<T>& future) {
  if (future.wait_for(5s) != std::future_status::ready) {
    throw std::runtime_error("uthread operation timed out");
  }
  return future.get();
}

template <typename T>
std::future<T> observe(Future<T> future) {
  auto done = std::make_shared<std::promise<T>>();
  auto observed = done->get_future();
  [[maybe_unused]] auto tail = std::move(future).thenTry([done](Try<T> result) {
    if (result.hasError()) {
      done->set_exception(result.getException());
    } else if constexpr (std::is_void_v<T>) {
      result.value();
      done->set_value();
    } else {
      done->set_value(std::move(result).value());
    }
  });
  return observed;
}

int incrementUthreadValue(int value) { return value + 1; }
int incrementUthreadValueNoexcept(int value) noexcept { return value + 1; }

}  // namespace

TEST(UvExecutorUthreadTest, testSuspendedUthreadKeepsExecutorAlive) {
  auto executorOwner = UvExecutor::create();
  ASSERT_NE(executorOwner, nullptr);
  auto& executor = *executorOwner;
  Promise<int> producer;
  auto input = std::make_shared<Future<int>>(producer.getFuture());
  auto started = std::make_shared<std::promise<void>>();
  auto running = started->get_future();
  auto result = observe(uthread::async(uthread::Launch::Schedule, uthread::Attribute{&executor}, [&executor, input, started] {
    EXPECT_TRUE(executor.currentThreadInExecutor());
    started->set_value();
    auto value = uthread::await(std::move(*input).via(&executor));
    EXPECT_TRUE(executor.currentThreadInExecutor());
    return value + 1;
  }));
  waitForResult(running);

  std::promise<void> barrier;
  auto barrierDone = barrier.get_future();
  ASSERT_TRUE(executor.schedule([&] { barrier.set_value(); }));
  waitForResult(barrierDone);
  executor.stop();
  std::promise<void> stopped;
  auto joined = stopped.get_future();
  std::jthread joiner([&] {
    executor.join();
    stopped.set_value();
  });
  EXPECT_EQ(joined.wait_for(30ms), std::future_status::timeout);
  std::jthread source([producer = std::move(producer)]() mutable { producer.setValue(41); });
  source.join();
  EXPECT_EQ(waitForResult(result), 42);
  input.reset();
  waitForResult(joined);
}

TEST(UvExecutorUthreadTest, testAwaitMovesReadyAndPendingValues) {
  auto executorOwner = UvExecutor::create();
  ASSERT_NE(executorOwner, nullptr);
  auto& executor = *executorOwner;
  Promise<std::unique_ptr<int>> producer;
  auto input = std::make_shared<Future<std::unique_ptr<int>>>(producer.getFuture());
  auto started = std::make_shared<std::promise<void>>();
  auto running = started->get_future();
  auto result = observe(uthread::async(uthread::Launch::Schedule, uthread::Attribute{&executor}, [input, started, &executor] {
    auto ready = uthread::await(makeReadyFuture(std::make_unique<int>(20)));
    started->set_value();
    auto pending = uthread::await(std::move(*input).via(&executor));
    return std::make_unique<int>(*ready + *pending);
  }));
  waitForResult(running);
  executor.stop();
  producer.setValue(std::make_unique<int>(22));
  auto value = waitForResult(result);
  ASSERT_NE(value, nullptr);
  EXPECT_EQ(*value, 42);
  input.reset();
  executor.join();
}

TEST(UvExecutorUthreadTest, testAsyncPropagatesOriginalBusinessExceptions) {
  for (auto policy : {uthread::Launch::Schedule, uthread::Launch::Current}) {
    SCOPED_TRACE(static_cast<int>(policy));
    auto executorOwner = UvExecutor::create();
    ASSERT_NE(executorOwner, nullptr);
    auto& executor = *executorOwner;
    auto valueResult = observe(
        uthread::async(policy, uthread::Attribute{&executor}, []() -> int { throw std::runtime_error("uthread value failure"); }));
    auto voidResult =
        observe(uthread::async(policy, uthread::Attribute{&executor}, [] { throw std::logic_error("uthread void failure"); }));
    try {
      (void)waitForResult(valueResult);
      ADD_FAILURE() << "value task discarded its business exception";
    } catch (const std::runtime_error& error) {
      EXPECT_STREQ(error.what(), "uthread value failure");
    }
    try {
      waitForResult(voidResult);
      ADD_FAILURE() << "void task discarded its business exception";
    } catch (const std::logic_error& error) {
      EXPECT_STREQ(error.what(), "uthread void failure");
    }
    executor.stop();
    executor.join();
  }
}

TEST(UvExecutorUthreadTest, testAsyncAcceptsFunctionNamesAndPointers) {
  for (auto policy : {uthread::Launch::Schedule, uthread::Launch::Current}) {
    auto executorOwner = UvExecutor::create();
    ASSERT_NE(executorOwner, nullptr);
    auto& executor = *executorOwner;
    auto named = observe(uthread::async(policy, uthread::Attribute{&executor}, incrementUthreadValue, 41));
    auto pointer = observe(uthread::async(policy, uthread::Attribute{&executor}, &incrementUthreadValue, 41));
    auto nonthrowing = observe(uthread::async(policy, uthread::Attribute{&executor}, incrementUthreadValueNoexcept, 41));
    EXPECT_EQ(waitForResult(named), 42);
    EXPECT_EQ(waitForResult(pointer), 42);
    EXPECT_EQ(waitForResult(nonthrowing), 42);
    executor.stop();
    executor.join();
  }
}

}  // namespace async_simple::executors
