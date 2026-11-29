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

#include <atomic>
#include <chrono>
#include <deque>
#include <future>
#include <memory>
#include <stdexcept>
#include <thread>
#include <type_traits>

#include "async_simple/DefaultKeepAliveExecutor.h"
#include "async_simple/test/unittest.h"

namespace async_simple {
namespace {

using namespace std::chrono_literals;

class CountingExecutor final : public DefaultKeepAliveExecutor {
 public:
  ~CountingExecutor() override { joinKeepAlive(); }

  using DefaultKeepAliveExecutor::joinAndResetKeepAlive;
  using DefaultKeepAliveExecutor::joinKeepAlive;
  using DefaultKeepAliveExecutor::keepAliveCount;
  using DefaultKeepAliveExecutor::releaseKeepAlive;

  bool reject = false;
  bool throwOnSchedule = false;
  std::deque<Func> queue;

  bool schedule(Func func) override {
    if (throwOnSchedule) {
      throw std::runtime_error("rejected by exception");
    }
    if (reject) {
      return false;
    }
    queue.push_back(std::move(func));
    return true;
  }

  bool currentThreadInExecutor() const override { return true; }

  void runOne() {
    auto func = std::move(queue.front());
    queue.pop_front();
    func();
  }
};

class DummyExecutor final : public Executor {
 public:
  bool schedule(Func func) override {
    func();
    return true;
  }

  template <typename T>
  static bool dummy(const Executor::KeepAlive<T>& token) {
    return isKeepAliveDummy(token);
  }
};

}  // namespace

TEST(ExecutorKeepAliveTest, testTokenValueSemantics) {
  static_assert(sizeof(Executor::KeepAlive<>) == sizeof(void*));
  static_assert(std::is_standard_layout_v<Executor::KeepAlive<>>);
  Executor::KeepAlive<> empty;
  EXPECT_FALSE(empty);
  EXPECT_EQ(empty.get(), nullptr);
  auto emptyCopy = empty;
  auto emptyAlias = empty.get_alias();
  EXPECT_FALSE(emptyCopy);
  EXPECT_FALSE(emptyAlias);
  EXPECT_FALSE(empty.copy());

  Executor::KeepAlive<> nullToken = nullptr;
  EXPECT_FALSE(nullToken);
  Executor::KeepAlive<CountingExecutor> typedEmpty;
  Executor::KeepAlive<> crossEmptyCopy = typedEmpty;
  Executor::KeepAlive<> crossEmptyMove = std::move(typedEmpty);
  EXPECT_FALSE(crossEmptyCopy);
  EXPECT_FALSE(crossEmptyMove);
  EXPECT_FALSE(typedEmpty);
  crossEmptyMove = typedEmpty;
  crossEmptyCopy = std::move(typedEmpty);
  EXPECT_FALSE(crossEmptyCopy);
  EXPECT_FALSE(crossEmptyMove);

  // Indirection exercises self assignment without a compiler warning.
  auto* self = &empty;
  empty = *self;
  empty = std::move(*self);
  EXPECT_FALSE(empty);

  CountingExecutor executor;
  EXPECT_EQ(executor.keepAliveCount(), 1u);
  {
    auto first = getKeepAliveToken(executor);
    EXPECT_EQ(executor.keepAliveCount(), 2u);
    EXPECT_EQ(first.get(), &executor);
    auto alias = first.get_alias();
    EXPECT_EQ(executor.keepAliveCount(), 2u);
    auto aliasCopy = alias;
    EXPECT_EQ(executor.keepAliveCount(), 3u);
    alias.reset();
    EXPECT_EQ(executor.keepAliveCount(), 3u);

    Executor::KeepAlive<> baseCopy = first;
    EXPECT_EQ(executor.keepAliveCount(), 4u);
    Executor::KeepAlive<> moved = std::move(first);
    EXPECT_FALSE(first);
    EXPECT_EQ(executor.keepAliveCount(), 4u);
    auto copied = getKeepAliveToken(baseCopy);
    auto staticCopy = Executor::getKeepAliveToken(baseCopy);
    EXPECT_EQ(executor.keepAliveCount(), 6u);

    auto* movedSelf = &moved;
    moved = *movedSelf;
    EXPECT_EQ(executor.keepAliveCount(), 6u);
    moved = std::move(*movedSelf);
    EXPECT_EQ(moved.get(), static_cast<Executor*>(&executor));
  }
  EXPECT_EQ(executor.keepAliveCount(), 1u);

  DummyExecutor dummy;
  auto dummyToken = getKeepAliveToken(dummy);
  EXPECT_TRUE(DummyExecutor::dummy(dummyToken));
  auto dummyCopy = dummyToken.copy();
  EXPECT_TRUE(DummyExecutor::dummy(dummyCopy));
  dummyToken.reset();
  dummyCopy.reset();
}

TEST(ExecutorKeepAliveTest, testTokenSubmission) {
  CountingExecutor executor;
  bool called = false;
  auto token = getKeepAliveToken(executor);
  ASSERT_TRUE(std::move(token).add([owned = std::make_unique<int>(42), &called, &executor](auto&& completingToken) {
    EXPECT_EQ(completingToken.get(), &executor);
    EXPECT_EQ(*owned, 42);
    called = true;
  }));
  EXPECT_FALSE(token);
  EXPECT_FALSE(called);
  EXPECT_EQ(executor.keepAliveCount(), 2u);
  executor.runOne();
  EXPECT_TRUE(called);
  EXPECT_EQ(executor.keepAliveCount(), 1u);

  executor.reject = true;
  auto rejected = getKeepAliveToken(executor);
  EXPECT_FALSE(std::move(rejected).add([](auto&&) {}));
  EXPECT_FALSE(rejected);
  EXPECT_EQ(executor.keepAliveCount(), 1u);
  executor.reject = false;
  executor.throwOnSchedule = true;
  EXPECT_THROW(std::move(getKeepAliveToken(executor)).add([](auto&&) {}), std::runtime_error);
  EXPECT_EQ(executor.keepAliveCount(), 1u);
}

TEST(ExecutorKeepAliveTest, testJoinAndReset) {
  CountingExecutor executor;
  auto token = getKeepAliveToken(executor);
  std::promise<void> entering;
  auto entered = entering.get_future();
  auto joining = std::async(std::launch::async, [&] {
    entering.set_value();
    executor.joinKeepAlive();
  });
  entered.get();
  EXPECT_EQ(joining.wait_for(25ms), std::future_status::timeout);
  token.reset();
  ASSERT_EQ(joining.wait_for(2s), std::future_status::ready);
  joining.get();
  EXPECT_EQ(executor.keepAliveCount(), 0u);

  executor.releaseKeepAlive();
  executor.releaseKeepAlive();
  executor.joinAndResetKeepAlive();
  EXPECT_EQ(executor.keepAliveCount(), 1u);
  auto afterReset = getKeepAliveToken(executor);
  EXPECT_EQ(executor.keepAliveCount(), 2u);
  afterReset.reset();
}

TEST(ExecutorKeepAliveTest, testWeakExecutor) {
  Executor::KeepAlive<> weak;
  unsigned calls = 0;
  {
    CountingExecutor executor;
    weak = getWeakRef(executor);
    auto weakCopy = weak;
    EXPECT_EQ(executor.keepAliveCount(), 1u);
    ASSERT_TRUE(weak->schedule([&] { ++calls; }));
    executor.runOne();
    EXPECT_EQ(calls, 1u);
    EXPECT_EQ(executor.keepAliveCount(), 1u);
    executor.joinKeepAlive();
    EXPECT_FALSE(weakCopy->schedule([&] { ++calls; }));
  }
  EXPECT_FALSE(weak->schedule([&] { ++calls; }));
  auto weakCompletion = weak;
  EXPECT_FALSE(std::move(weakCompletion).add([&](auto&&) { ++calls; }));
  EXPECT_FALSE(weak->currentThreadInExecutor());
  auto captured = std::make_shared<int>(1);
  std::weak_ptr<int> captureObserver = captured;
  EXPECT_FALSE(weak->schedule([captured = std::move(captured)] {}));
  EXPECT_TRUE(captureObserver.expired());
  weak.reset();
  EXPECT_EQ(calls, 1u);
}

TEST(ExecutorKeepAliveTest, testConcurrentFinalReleaseAndDestruction) {
  class InlineExecutor final : public DefaultKeepAliveExecutor {
   public:
    explicit InlineExecutor(std::atomic<bool>& entered) : entered_(entered) {}

    ~InlineExecutor() override {
      entered_.store(true, std::memory_order_release);
      joinKeepAlive();
    }

    bool schedule(Func func) override {
      func();
      return true;
    }

   private:
    std::atomic<bool>& entered_;
  };

  for (unsigned i = 0; i < 300; ++i) {
    std::atomic<bool> entered{false};
    auto executor = std::make_unique<InlineExecutor>(entered);
    auto token = getKeepAliveToken(executor.get());
    std::jthread destroyer([&] { executor.reset(); });
    while (!entered.load(std::memory_order_acquire)) {
      std::this_thread::yield();
    }
    token.reset();
  }
}

TEST(ExecutorKeepAliveTest, testBatonPublicationAndDestruction) {
  // A waiter may destroy the Baton while the posting call is returning.
  for (unsigned i = 0; i < 300; ++i) {
    auto baton = std::make_unique<detail::KeepAliveBaton>();
    auto* posting = baton.get();
    std::jthread waiter([owned = std::move(baton)]() mutable {
      owned->wait();
      owned.reset();
    });
    posting->post();
  }

  detail::KeepAliveBaton baton;
  baton.post();
  baton.wait();
  baton.reset();
  auto waiting = std::async(std::launch::async, [&] { baton.wait(); });
  EXPECT_EQ(waiting.wait_for(25ms), std::future_status::timeout);
  baton.post();
  ASSERT_EQ(waiting.wait_for(2s), std::future_status::ready);
  waiting.get();
}

}  // namespace async_simple
