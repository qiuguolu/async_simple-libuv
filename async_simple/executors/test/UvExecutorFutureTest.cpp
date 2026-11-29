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
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <type_traits>
#include <vector>

#include "async_simple/Collect.h"
#include "async_simple/DefaultKeepAliveExecutor.h"
#include "async_simple/Promise.h"
#include "async_simple/executors/UvExecutor.h"
#include "async_simple/test/unittest.h"

using namespace std::chrono_literals;
using async_simple::executors::UvExecutor;

namespace {
template <typename T>
T await(std::future<T>& future, const char* operation) {
  if (future.wait_for(3s) != std::future_status::ready) {
    throw std::runtime_error(std::string(operation) + " timed out");
  }
  if constexpr (std::is_void_v<T>) {
    future.get();
  } else {
    return future.get();
  }
}

template <typename T>
std::future<T> observe(async_simple::Future<T> future) {
  auto promise = std::make_shared<std::promise<T>>();
  auto result = promise->get_future();
  [[maybe_unused]] auto ignored = std::move(future).thenTry([promise](async_simple::Try<T>&& value) {
    if (value.hasError()) {
      promise->set_exception(value.getException());
    } else if constexpr (std::is_void_v<T>) {
      promise->set_value();
    } else {
      promise->set_value(std::move(value).value());
    }
  });
  return result;
}

class Joining {
 public:
  explicit Joining(UvExecutor& executor) : future_(done_.get_future()) {
    executor.stop();
    thread_ = std::jthread([this, &executor] {
      executor.join();
      done_.set_value();
    });
  }
  void mustWait(const char* reason) { EXPECT_EQ(std::future_status::timeout, future_.wait_for(25ms)) << reason; }
  void finish() {
    await(future_, "executor join");
    thread_.join();
  }
  ~Joining() {
    if (thread_.joinable()) {
      ADD_FAILURE() << "test left a join thread running";
      thread_.join();
    }
  }

 private:
  std::promise<void> done_;
  std::future<void> future_;
  std::jthread thread_;
};

TEST(UvExecutorFutureTest, testPendingChainOwnsExecutor) {
  auto executorOwner = UvExecutor::create();
  ASSERT_NE(executorOwner, nullptr);
  auto& executor = *executorOwner;
  async_simple::Promise<int> input;
  auto result = observe(input.getFuture()
                            .via(&executor)
                            .thenValue([&executor](int value) {
                              EXPECT_TRUE(executor.currentThreadInExecutor()) << "first Future callback left loop";
                              return value + 1;
                            })
                            .thenTry([&executor](async_simple::Try<int>&& value) {
                              EXPECT_TRUE(executor.currentThreadInExecutor()) << "second Future callback left loop";
                              return std::move(value).value() * 2;
                            }));
  Joining joining(executor);
  joining.mustWait("pending Future chain did not retain executor with an empty queue");
  std::jthread producer([input = std::move(input)]() mutable { input.setValue(20); });
  producer.join();
  EXPECT_EQ(42, await(result, "pending Future chain")) << "incorrect chain result";
  joining.finish();
}

TEST(UvExecutorFutureTest, testCompletedConsumedCoreDoesNotPinExecutorThroughProducer) {
  auto executorOwner = UvExecutor::create();
  ASSERT_NE(executorOwner, nullptr);
  auto& executor = *executorOwner;
  async_simple::Promise<int> producer;  // Intentionally outlives join().
  auto result = observe(producer.getFuture().via(&executor).thenValue([&executor](int value) {
    EXPECT_TRUE(executor.currentThreadInExecutor()) << "consumed Core callback left loop";
    return value;
  }));
  producer.setValue(42);
  EXPECT_EQ(42, await(result, "consumed Future with live producer")) << "consumed Future result corrupted";
  Joining joining(executor);
  joining.finish();
  EXPECT_TRUE(producer.valid()) << "test did not retain producer across join";
}

TEST(UvExecutorFutureTest, testFlattenedFutureCarriesBindingAcrossSecondWait) {
  auto executorOwner = UvExecutor::create();
  ASSERT_NE(executorOwner, nullptr);
  auto& executor = *executorOwner;
  async_simple::Promise<int> first;
  async_simple::Promise<int> second;
  auto entered = std::make_shared<std::promise<void>>();
  auto enteredFuture = entered->get_future();
  auto result = observe(first.getFuture()
                            .via(&executor)
                            .thenValue([&executor, nested = second.getFuture(), entered](int value) mutable {
                              EXPECT_TRUE(value == 1 && executor.currentThreadInExecutor())
                                  << "flattening callback did not run on owner loop";
                              entered->set_value();
                              return std::move(nested);
                            })
                            .thenValue([&executor](int value) {
                              EXPECT_TRUE(executor.currentThreadInExecutor()) << "flattened continuation left loop";
                              return value + 1;
                            }));
  Joining joining(executor);
  joining.mustWait("outer Future did not keep executor alive");
  std::jthread firstProducer([first = std::move(first)]() mutable { first.setValue(1); });
  firstProducer.join();
  await(enteredFuture, "nested Future creation");
  joining.mustWait("flattened pending Future lost executor after outer callback returned");
  std::jthread secondProducer([second = std::move(second)]() mutable { second.setValue(41); });
  secondProducer.join();
  EXPECT_EQ(42, await(result, "flattened Future")) << "incorrect flattened result";
  joining.finish();
}

TEST(UvExecutorFutureTest, testStoredFunctorDiesBeforeFulfillingDownstreamPromise) {
  {
    auto executorOwner = UvExecutor::create();
    ASSERT_NE(executorOwner, nullptr);
    auto& executor = *executorOwner;
    auto dependencyOwner = UvExecutor::create();
    ASSERT_NE(dependencyOwner, nullptr);
    auto& dependency = *dependencyOwner;
    async_simple::Promise<int> producer;
    auto result = observe(producer.getFuture()
                              .via(&executor)
                              .thenValue([hold = async_simple::getKeepAliveToken(&dependency)](int value) { return value; })
                              .thenValue([&dependency](int value) {
                                // This is another executor, so joining is valid. The
                                // previous functor's capture must already have released its
                                // only token.
                                dependency.stop();
                                dependency.join();
                                return value;
                              }));
    producer.setValue(42);
    EXPECT_EQ(42, await(result, "functor destruction before downstream fulfillment")) << "functor barrier corrupted result";
    Joining joining(executor);
    joining.finish();
  }
  {
    // Also cover the no-Core ready fast path: the user's temporary must
    // be moved from and destroyed before the chained full-expression ends.
    auto dependencyOwner = UvExecutor::create();
    ASSERT_NE(dependencyOwner, nullptr);
    auto& dependency = *dependencyOwner;
    auto completed = std::make_shared<std::promise<int>>();
    auto completedFuture = completed->get_future();
    std::jthread evaluator([&dependency, completed] {
      auto result = async_simple::makeReadyFuture(42)
                        .thenTry([hold = async_simple::getKeepAliveToken(&dependency)](async_simple::Try<int>&& value) {
                          return std::move(value).value();
                        })
                        .thenValue([&dependency](int value) {
                          dependency.stop();
                          dependency.join();
                          return value;
                        });
      completed->set_value(result.value());
    });
    EXPECT_EQ(42, await(completedFuture, "ready Future functor destruction barrier")) << "ready functor barrier corrupted result";
    evaluator.join();
  }
}

TEST(UvExecutorFutureTest, testFlatteningDoesNotRetainAnUnneededOuterExecutor) {
  auto outerExecutorOwner = UvExecutor::create();
  ASSERT_NE(outerExecutorOwner, nullptr);
  auto& outerExecutor = *outerExecutorOwner;
  auto innerExecutorOwner = UvExecutor::create();
  ASSERT_NE(innerExecutorOwner, nullptr);
  auto& innerExecutor = *innerExecutorOwner;
  async_simple::Promise<int> first;
  async_simple::Promise<int> second;
  auto entered = std::make_shared<std::promise<void>>();
  auto enteredFuture = entered->get_future();
  auto result = observe(first.getFuture()
                            .via(&outerExecutor)
                            .thenValue([nested = second.getFuture().via(&innerExecutor), entered](int) mutable {
                              entered->set_value();
                              return std::move(nested);
                            })
                            .via(&innerExecutor)
                            .thenValue([&innerExecutor](int value) {
                              EXPECT_TRUE(innerExecutor.currentThreadInExecutor()) << "bound inner result left its executor";
                              return value;
                            }));
  first.setValue(1);
  await(enteredFuture, "outer callback returning bound inner Future");
  Joining outerJoining(outerExecutor);
  // The first Promise intentionally remains alive, and the inner result is
  // still pending. Neither needs the outer executor after the callback ends.
  outerJoining.finish();
  Joining innerJoining(innerExecutor);
  innerJoining.mustWait("bound inner Future did not retain its own executor");
  second.setValue(42);
  EXPECT_EQ(42, await(result, "bound inner Future after outer executor joined")) << "bound inner Future lost its result";
  innerJoining.finish();
}

TEST(UvExecutorFutureTest, testCompletedFutureBindingsSurviveUntilReleased) {
  for (bool local : {false, true}) {
    SCOPED_TRACE(::testing::Message() << "local=" << local);
    auto executorOwner = UvExecutor::create();
    ASSERT_NE(executorOwner, nullptr);
    auto& executor = *executorOwner;
    std::optional<async_simple::Future<int>> result;
    if (local) {
      result.emplace(async_simple::makeReadyFuture(7).via(&executor));
    } else {
      async_simple::Promise<int> producer;
      result.emplace(producer.getFuture().via(&executor));
      producer.setValue(7);
    }
    EXPECT_TRUE(result->hasResult() && result->value() == 7) << "completed Future lost its result";
    Joining joining(executor);
    joining.mustWait("completed unconsumed Future did not retain its binding");
    // Moving a local or shared Future transfers, rather than drops, safety.
    std::optional<async_simple::Future<int>> moved(std::move(*result));
    result.reset();
    joining.mustWait("moving a completed Future dropped its token");
    moved.reset();
    joining.finish();
  }
}

TEST(UvExecutorFutureTest, testWaitAndGetReleaseTheConsumedExecutorBinding) {
  for (bool useGet : {false, true}) {
    SCOPED_TRACE(::testing::Message() << "useGet=" << useGet);
    for (bool local : {false, true}) {
      SCOPED_TRACE(::testing::Message() << "local=" << local);
      auto executorOwner = UvExecutor::create();
      ASSERT_NE(executorOwner, nullptr);
      auto& executor = *executorOwner;
      std::optional<async_simple::Future<int>> future;
      if (local) {
        future.emplace(async_simple::makeReadyFuture(42).via(&executor));
      } else {
        async_simple::Promise<int> producer;
        future.emplace(producer.getFuture().via(&executor));
        producer.setValue(42);
      }
      if (useGet) {
        EXPECT_EQ(42, std::move(*future).get()) << "ready get lost its value";
      } else {
        future->wait();
      }
      EXPECT_EQ(nullptr, future->getExecutor()) << "ready wait/get retained old executor binding";
      Joining joining(executor);
      joining.finish();  // The Future remains alive until after join.
    }
    auto executorOwner = UvExecutor::create();
    ASSERT_NE(executorOwner, nullptr);
    auto& executor = *executorOwner;
    async_simple::Promise<int> producer;
    auto future = producer.getFuture().via(&executor);
    auto completed = std::make_shared<std::promise<int>>();
    auto completedFuture = completed->get_future();
    std::jthread waiter([future = std::move(future), completed, useGet]() mutable {
      if (useGet) {
        completed->set_value(std::move(future).get());
      } else {
        future.wait();
        EXPECT_EQ(nullptr, future.getExecutor()) << "pending wait restored old binding";
        completed->set_value(future.value());
      }
    });
    // Completion is still pending. wait/get must release the old binding
    // before blocking, just as Folly's waitImpl binds InlineExecutor.
    Joining joining(executor);
    joining.finish();
    EXPECT_EQ(std::future_status::timeout, completedFuture.wait_for(0ms)) << "pending wait/get finished without a producer result";
    producer.setValue(42);
    EXPECT_EQ(42, await(completedFuture, "pending wait/get after old executor joined")) << "pending wait/get lost its value";
    waiter.join();
  }
}

TEST(UvExecutorFutureTest, testManyPromiseCopiesCannotOverflowTheCoreReferenceCount) {
  auto executorOwner = UvExecutor::create();
  ASSERT_NE(executorOwner, nullptr);
  auto& executor = *executorOwner;
  std::optional<async_simple::Promise<int>> producer(std::in_place);
  auto result = observe(producer->getFuture().via(&executor).thenTry([&executor](async_simple::Try<int>&& value) {
    EXPECT_TRUE(executor.currentThreadInExecutor()) << "many-copy completion left loop";
    EXPECT_TRUE(value.hasError()) << "last copied Promise did not break pending result";
    return 42;
  }));
  std::vector<async_simple::Promise<int>> copies;
  copies.reserve(320);
  for (unsigned index = 0; index < 320; ++index) {
    copies.push_back(*producer);
  }
  producer.reset();
  Joining joining(executor);
  joining.mustWait("copied producers lost their shared Core/token");
  copies.clear();
  EXPECT_EQ(42, await(result, "last of 320 Promise copies destroyed")) << "many Promise copies corrupted completion";
  joining.finish();
}

class CopyingScheduler final : public async_simple::Executor {
 public:
  bool schedule(Func func) override {
    for (unsigned index = 0; index < 320; ++index) {
      copies.push_back(func);
    }
    return true;
  }
  bool currentThreadInExecutor() const override { return false; }
  std::vector<Func> copies;
};

TEST(UvExecutorFutureTest, testManyQueuedFunctionCopiesCannotOverflowCallbackReferences) {
  CopyingScheduler executor;
  async_simple::Promise<int> producer;
  unsigned calls = 0;
  auto result = producer.getFuture().via(&executor).thenValue([&calls](int value) {
    ++calls;
    return value;
  });
  producer.setValue(42);
  EXPECT_EQ(320, executor.copies.size()) << "copying scheduler did not retain its work copies";
  executor.copies.front()();  // The accepted work is executed exactly once.
  executor.copies.clear();
  EXPECT_TRUE(calls == 1 && result.hasResult() && result.value() == 42) << "queued function copies corrupted Core/callback ownership";
  result.setExecutor(nullptr);
}

TEST(UvExecutorFutureTest, testRebindReleasesOldExecutorAndClearsItsContext) {
  auto oldExecutorOwner = UvExecutor::create();
  ASSERT_NE(oldExecutorOwner, nullptr);
  auto& oldExecutor = *oldExecutorOwner;
  auto newExecutorOwner = UvExecutor::create();
  ASSERT_NE(newExecutorOwner, nullptr);
  auto& newExecutor = *newExecutorOwner;
  async_simple::Promise<int> producer;
  auto future = producer.getFuture().via(&oldExecutor);
  auto checkedOut = std::make_shared<std::promise<void>>();
  auto checkedOutFuture = checkedOut->get_future();
  EXPECT_TRUE(oldExecutor.post([producer, checkedOut]() mutable {
    producer.checkout();
    checkedOut->set_value();
  })) << "checkout task rejected";
  await(checkedOutFuture, "old executor context checkout");
  Joining oldJoining(oldExecutor);
  oldJoining.mustWait("initial Future binding did not retain old executor");
  future.setExecutor(&newExecutor);
  oldJoining.finish();
  auto result = observe(std::move(future).thenValue([&newExecutor](int value) {
    EXPECT_TRUE(newExecutor.currentThreadInExecutor()) << "rebound Future used old context";
    return value;
  }));
  Joining newJoining(newExecutor);
  newJoining.mustWait("rebound Future did not retain its new executor");
  std::jthread writer([producer = std::move(producer)]() mutable { producer.setValue(42); });
  writer.join();
  EXPECT_EQ(42, await(result, "rebound Future result")) << "rebound result corrupted";
  newJoining.finish();
}

TEST(UvExecutorFutureTest, testMoveAssignmentImmediatelyReleasesOverwrittenBinding) {
  auto oldExecutorOwner = UvExecutor::create();
  ASSERT_NE(oldExecutorOwner, nullptr);
  auto& oldExecutor = *oldExecutorOwner;
  auto newExecutorOwner = UvExecutor::create();
  ASSERT_NE(newExecutorOwner, nullptr);
  auto& newExecutor = *newExecutorOwner;
  auto target = async_simple::makeReadyFuture(1).via(&oldExecutor);
  auto source = async_simple::makeReadyFuture(2).via(&newExecutor);
  Joining oldJoining(oldExecutor);
  oldJoining.mustWait("move target was not bound");
  target = std::move(source);
  oldJoining.finish();
  Joining newJoining(newExecutor);
  newJoining.mustWait("move assignment dropped incoming binding");
  target.setExecutor(nullptr);
  newJoining.finish();
}

TEST(UvExecutorFutureTest, testVoidFutureAndExceptionChains) {
  auto executorOwner = UvExecutor::create();
  ASSERT_NE(executorOwner, nullptr);
  auto& executor = *executorOwner;
  async_simple::Promise<void> producer;
  auto result = observe(producer.getFuture()
                            .via(&executor)
                            .thenValue([&executor] {
                              EXPECT_TRUE(executor.currentThreadInExecutor()) << "void Future callback left loop";
                              throw std::runtime_error("expected callback error");
                            })
                            .thenTry([&executor](async_simple::Try<void>&& value) {
                              EXPECT_TRUE(executor.currentThreadInExecutor()) << "exception continuation left loop";
                              EXPECT_TRUE(value.hasError()) << "throwing continuation lost its error";
                              try {
                                value.value();
                              } catch (const std::runtime_error& error) {
                                EXPECT_EQ("expected callback error", std::string(error.what())) << "wrong callback error";
                                return 42;
                              }
                              throw std::runtime_error("callback exception was not propagated");
                            }));
  Joining joining(executor);
  joining.mustWait("Future<void> did not retain executor");
  std::jthread writer([producer = std::move(producer)]() mutable { producer.setValue(); });
  writer.join();
  EXPECT_EQ(42, await(result, "void/exception chain")) << "incorrect error recovery value";
  joining.finish();
}

TEST(UvExecutorFutureTest, testBrokenPromiseAndDestroyedConsumerReleaseTokens) {
  {
    auto executorOwner = UvExecutor::create();
    ASSERT_NE(executorOwner, nullptr);
    auto& executor = *executorOwner;
    std::optional<async_simple::Promise<int>> producer(std::in_place);
    auto result = observe(producer->getFuture().via(&executor).thenTry([&executor](async_simple::Try<int>&& value) {
      EXPECT_TRUE(executor.currentThreadInExecutor()) << "broken Promise callback left loop";
      EXPECT_TRUE(value.hasError()) << "broken Promise was treated as a value";
      return 42;
    }));
    Joining joining(executor);
    joining.mustWait("broken-Promise test lost pending binding");
    producer.reset();
    EXPECT_EQ(42, await(result, "broken Promise result")) << "broken Promise handler failed";
    joining.finish();
  }
  {
    auto executorOwner = UvExecutor::create();
    ASSERT_NE(executorOwner, nullptr);
    auto& executor = *executorOwner;
    std::optional<async_simple::Promise<int>> producer(std::in_place);
    {
      auto consumer = producer->getFuture().via(&executor);
    }
    Joining joining(executor);
    joining.mustWait("destroyed consumer freed a Core still owned by its producer");
    producer.reset();
    joining.finish();
  }
}

TEST(UvExecutorFutureTest, testContinuationMayRebindAndDestroyItsOriginalFuture) {
  auto executorOwner = UvExecutor::create();
  ASSERT_NE(executorOwner, nullptr);
  auto& executor = *executorOwner;
  std::optional<async_simple::Future<int>> original(async_simple::makeReadyFuture(42).via(&executor));
  auto called = std::make_shared<std::promise<void>>();
  auto calledFuture = called->get_future();
  auto joined = std::make_shared<std::promise<void>>();
  auto joinedFuture = joined->get_future();
  std::jthread joiner;
  original->setContinuation([&executor, &original, &joiner, &joinedFuture, called, joined](async_simple::Try<int>&& result) {
    original->setExecutor(nullptr);
    original.reset();
    EXPECT_TRUE(executor.currentThreadInExecutor()) << "destructive callback left owner loop";
    EXPECT_EQ(42, result.value()) << "destroying original Future invalidated callback result";
    auto stopping = std::make_shared<std::promise<void>>();
    auto stoppingFuture = stopping->get_future();
    joiner = std::jthread([&executor, stopping, joined] {
      executor.stop();
      stopping->set_value();
      executor.join();
      joined->set_value();
    });
    await(stoppingFuture, "stop during destructive callback");
    EXPECT_EQ(std::future_status::timeout, joinedFuture.wait_for(25ms)) << "executor joined before its executing callback returned";
    called->set_value();
  });
  await(calledFuture, "callback that destroys original Future");
  await(joinedFuture, "join after destructive callback returned");
  joiner.join();
}

TEST(UvExecutorFutureTest, testCollectKeepsPendingInputBindings) {
  auto executorOwner = UvExecutor::create();
  ASSERT_NE(executorOwner, nullptr);
  auto& executor = *executorOwner;
  async_simple::Promise<int> first;
  async_simple::Promise<int> second;
  std::vector<async_simple::Future<int>> inputs;
  inputs.push_back(first.getFuture().via(&executor));
  inputs.push_back(second.getFuture().via(&executor));
  auto result = observe(async_simple::collectAll(inputs.begin(), inputs.end())
                            .via(&executor)
                            .thenValue([&executor](std::vector<async_simple::Try<int>> values) {
                              EXPECT_TRUE(executor.currentThreadInExecutor()) << "collect continuation left owner loop";
                              return values[0].value() + values[1].value();
                            }));
  inputs.clear();
  Joining joining(executor);
  joining.mustWait("collect inputs lost their executor while pending");
  std::jthread writer([first = std::move(first), second = std::move(second)]() mutable {
    first.setValue(20);
    second.setValue(22);
  });
  writer.join();
  EXPECT_EQ(42, await(result, "collected Future result")) << "incorrect collect result";
  joining.finish();
}

void expectBroken(async_simple::Future<int>& future) {
  EXPECT_TRUE(future.hasResult()) << "dropped callback left downstream Future pending";
  bool broken = false;
  try {
    (void)future.value();
  } catch (const std::runtime_error& error) {
    broken = std::string(error.what()) == "Promise is broken";
  }
  EXPECT_TRUE(broken) << "dropped callback did not break its downstream Promise";
}

TEST(UvExecutorFutureTest, testExpiredWeakFutureNeverRunsBusinessCallbacks) {
  auto executor = UvExecutor::create();
  ASSERT_NE(executor, nullptr);
  auto weak = executor->weakRef();
  async_simple::Promise<int> producer;
  std::atomic<unsigned> successCalls{0};
  std::atomic<unsigned> tryCalls{0};
  auto result = producer.getFuture()
                    .via(weak)
                    .thenValue([&successCalls](int value) {
                      ++successCalls;
                      return value;
                    })
                    .thenTry([&tryCalls](async_simple::Try<int>&&) {
                      ++tryCalls;
                      return 1;
                    });
  Joining joining(*executor);
  joining.finish();  // A weak proxy must not keep its target alive.
  executor.reset();
  producer.setValue(42);
  EXPECT_TRUE(successCalls.load() == 0 && tryCalls.load() == 0) << "expired weak Future ran callbacks on the caller thread";
  expectBroken(result);

  auto ready = async_simple::makeReadyFuture(42).via(weak).thenTry([&tryCalls](async_simple::Try<int>&&) {
    ++tryCalls;
    return 2;
  });
  EXPECT_EQ(0, tryCalls.load()) << "ready Future bypassed expired weak executor";
  expectBroken(ready);
}

TEST(UvExecutorFutureTest, testCollectRepresentsDroppedWeakInputsAsErrors) {
  auto executor = UvExecutor::create();
  ASSERT_NE(executor, nullptr);
  auto weak = executor->weakRef();
  async_simple::Promise<int> first;
  async_simple::Promise<int> second;
  std::vector<async_simple::Future<int>> inputs;
  inputs.push_back(first.getFuture().via(weak));
  inputs.push_back(second.getFuture().via(weak));
  auto result =
      observe(async_simple::collectAll(inputs.begin(), inputs.end()).thenValue([](std::vector<async_simple::Try<int>> values) {
        EXPECT_TRUE(values.size() == 2 && values[0].hasError() && values[1].hasError())
            << "collect returned empty/success Try for dropped weak "
               "callback";
        return values.size();
      }));
  inputs.clear();
  Joining joining(*executor);
  joining.finish();
  executor.reset();
  first.setValue(1);
  second.setValue(2);
  EXPECT_EQ(2, await(result, "collect of dropped weak callbacks")) << "collect lost a dropped input";
}

class ThrowingExecutor final : public async_simple::Executor {
 public:
  bool schedule(Func) override { throw std::runtime_error("schedule throws"); }
  bool currentThreadInExecutor() const override { return false; }
};

TEST(UvExecutorFutureTest, testThrowingSchedulerReportsErrorWithoutSuccessFallback) {
  ThrowingExecutor executor;
  unsigned successes = 0;
  auto result = async_simple::makeReadyFuture(42).via(&executor).thenValue([&successes](int value) {
    ++successes;
    return value;
  });
  EXPECT_EQ(0, successes) << "throwing scheduler ran original success callback inline";
  EXPECT_TRUE(result.hasResult()) << "throwing scheduler did not complete its downstream Future";
  bool correct = false;
  try {
    (void)result.value();
  } catch (const std::runtime_error& error) {
    correct = std::string(error.what()) == "schedule throws";
  }
  EXPECT_TRUE(correct) << "scheduler exception was not propagated as an error";
}

class EnqueueThenThrowExecutor final : public async_simple::Executor {
 public:
  enum class Mode { Late, Race, WorkerWins };
  explicit EnqueueThenThrowExecutor(Mode mode)
      : mode_(mode), gateFuture_(gate_.get_future().share()), doneFuture_(done_.get_future()) {}
  ~EnqueueThenThrowExecutor() override {
    if (worker_.joinable()) {
      releaseWorker();
      worker_.join();
    }
  }

  bool schedule(Func func) override {
    EXPECT_FALSE(worker_.joinable()) << "enqueue-then-throw test scheduled more than once";
    worker_ = std::jthread([this, func = std::move(func)]() mutable {
      if (mode_ == Mode::Late) {
        EXPECT_EQ(std::future_status::ready, gateFuture_.wait_for(3s)) << "late callback release timed out";
      }
      try {
        func();
        done_.set_value();
      } catch (...) {
        done_.set_exception(std::current_exception());
      }
    });
    if (mode_ == Mode::WorkerWins) {
      EXPECT_EQ(std::future_status::ready, doneFuture_.wait_for(3s)) << "early queued callback timed out";
    }
    throw std::runtime_error("enqueue then throw");
  }
  bool currentThreadInExecutor() const override { return false; }

  void joinWork() {
    if (!worker_.joinable()) {
      return;
    }
    releaseWorker();
    try {
      await(doneFuture_, "enqueue-then-throw worker");
    } catch (...) {
      worker_.join();
      throw;
    }
    worker_.join();
  }

 private:
  void releaseWorker() {
    if (!gateReleased_) {
      gateReleased_ = true;
      gate_.set_value();
    }
  }

  bool gateReleased_ = false;
  Mode mode_;
  std::promise<void> gate_;
  std::shared_future<void> gateFuture_;
  std::promise<void> done_;
  std::future<void> doneFuture_;
  std::jthread worker_;
};

TEST(UvExecutorFutureTest, testEnqueueThenThrowRacesCallbackWithoutDoubleExecution) {
  using Mode = EnqueueThenThrowExecutor::Mode;
  // Deterministically cover each winner, then race them repeatedly. Neither
  // path may rewrite/read Try until it has atomically claimed the callback.
  for (unsigned iteration = 0; iteration < 102; ++iteration) {
    SCOPED_TRACE(iteration);
    const auto mode = iteration == 0 ? Mode::Late : iteration == 1 ? Mode::WorkerWins : Mode::Race;
    EnqueueThenThrowExecutor executor(mode);
    async_simple::Promise<int> producer;
    std::atomic<unsigned> calls{0};
    auto result = producer.getFuture().via(&executor).thenTry([&calls](async_simple::Try<int>&& value) {
      EXPECT_EQ(0, calls.fetch_add(1)) << "enqueue-then-throw invoked callback twice";
      if (value.hasError()) {
        try {
          (void)value.value();
        } catch (const std::runtime_error& error) {
          EXPECT_EQ("enqueue then throw", std::string(error.what())) << "enqueue-then-throw propagated incorrect "
                                                                        "exception";
          return 1;
        }
        throw std::runtime_error("enqueue-then-throw lost scheduling error");
      }
      EXPECT_EQ(42, value.value()) << "queued winner saw a corrupted result";
      return 2;
    });
    bool rethrown = false;
    try {
      producer.setValue(42);
    } catch (const std::runtime_error& error) {
      EXPECT_EQ("enqueue then throw", std::string(error.what())) << "queued winner rethrew incorrect scheduling exception";
      rethrown = true;
    }
    executor.joinWork();
    EXPECT_TRUE(calls.load() == 1 && result.hasResult()) << "enqueue-then-throw did not complete exactly once";
    const int winner = result.value();
    EXPECT_TRUE((winner == 1 && !rethrown) || (winner == 2 && rethrown))
        << "enqueue-then-throw result disagrees with its callback winner";
    if (mode == Mode::Late) {
      EXPECT_EQ(1, winner) << "late queued work beat synchronous error";
    }
    if (mode == Mode::WorkerWins) {
      EXPECT_EQ(2, winner) << "queued success did not retain ownership";
    }
    result.setExecutor(nullptr);
  }
}

int incrementTry(async_simple::Try<int>&& value) { return value.value() + 1; }
int incrementValue(int value) { return value + 1; }
int incrementTryNoexcept(async_simple::Try<int>&& value) noexcept { return value.value() + 1; }
int incrementValueNoexcept(int value) noexcept { return value + 1; }
async_simple::Future<int> incrementWithFuture(async_simple::Try<int>&& value) {
  return async_simple::makeReadyFuture(value.value() + 1);
}

TEST(UvExecutorFutureTest, testPlainFunctionContinuationsReadyAndPending) {
  auto executorOwner = UvExecutor::create();
  ASSERT_NE(executorOwner, nullptr);
  auto& executor = *executorOwner;
  for (bool ready : {false, true}) {
    for (bool bound : {false, true}) {
      SCOPED_TRACE(::testing::Message() << "ready=" << ready << " bound=" << bound);
      auto check = [&]<bool UseTry, typename F>(std::bool_constant<UseTry>, F&& function) {
        async_simple::Promise<int> producer;
        auto input = ready ? async_simple::makeReadyFuture(41) : producer.getFuture();
        if (bound) {
          input = std::move(input).via(&executor);
        }
        auto result = observe([&] {
          if constexpr (UseTry) {
            return std::move(input).thenTry(std::forward<F>(function));
          } else {
            return std::move(input).thenValue(std::forward<F>(function));
          }
        }());
        if (!ready) {
          producer.setValue(41);
        }
        EXPECT_EQ(42, await(result, "plain function continuation"));
      };
      check(std::true_type{}, incrementTry);
      check(std::false_type{}, incrementValue);
      check(std::true_type{}, incrementWithFuture);
      check(std::true_type{}, &incrementTry);
      check(std::false_type{}, &incrementValue);
      check(std::true_type{}, &incrementWithFuture);
      check(std::true_type{}, incrementTryNoexcept);
      check(std::false_type{}, incrementValueNoexcept);
    }
  }
  executor.stop();
  executor.join();
}

}  // namespace
