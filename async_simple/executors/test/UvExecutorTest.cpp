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
#include <exception>
#include <future>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <type_traits>
#include <vector>

#include "async_simple/Promise.h"
#include "async_simple/Signal.h"
#include "async_simple/coro/FutureAwaiter.h"
#include "async_simple/coro/Lazy.h"
#include "async_simple/coro/Sleep.h"
#include "async_simple/executors/UvExecutor.h"
#include "async_simple/test/unittest.h"

using namespace std::chrono_literals;
using async_simple::coro::Lazy;
using async_simple::executors::UvExecutor;

namespace {

template <typename T>
T ready(std::future<T>& future, const char* operation, std::chrono::milliseconds timeout = 3000ms) {
  if (future.wait_for(timeout) != std::future_status::ready) {
    throw std::runtime_error(std::string(operation) + " timed out");
  }
  return future.get();
}

template <typename T>
std::future<T> observe(async_simple::Future<T> future) {
  auto result = std::make_shared<std::promise<T>>();
  auto observed = result->get_future();
  [[maybe_unused]] auto completion = std::move(future).thenTry([result](async_simple::Try<T>&& value) {
    if (value.hasError()) {
      result->set_exception(value.getException());
    } else if constexpr (std::is_void_v<T>) {
      value.value();
      result->set_value();
    } else {
      result->set_value(std::move(value).value());
    }
  });
  return observed;
}

void barrier(UvExecutor& executor) {
  auto signal = std::make_shared<std::promise<void>>();
  auto done = signal->get_future();
  EXPECT_TRUE(executor.schedule([signal] { signal->set_value(); })) << "barrier rejected";
  ready(done, "loop barrier");
}

TEST(UvExecutorTest, testLoopAccessAndMultipleProducers) {
  auto executorOwner = UvExecutor::create();
  ASSERT_NE(executorOwner, nullptr);
  auto& executor = *executorOwner;
  EXPECT_FALSE(executor.currentThreadInExecutor()) << "caller incorrectly identified as loop thread";
  bool rejected = false;
  try {
    (void)executor.getLoop();
  } catch (const std::logic_error&) {
    rejected = true;
  }
  EXPECT_TRUE(rejected) << "getLoop() allowed access from another thread";

  auto identified = std::make_shared<std::promise<std::thread::id>>();
  auto identifiedFuture = identified->get_future();
  EXPECT_TRUE(executor.post([&executor, identified] {
    EXPECT_TRUE(executor.currentThreadInExecutor()) << "post callback is outside executor";
    auto* loop = executor.getLoop();
    EXPECT_EQ(executor.checkout(), loop) << "getLoop differs from the executor context";
    identified->set_value(std::this_thread::get_id());
  })) << "post rejected while running";
  auto owner = ready(identifiedFuture, "identify loop");

  constexpr unsigned producers = 6;
  constexpr unsigned perProducer = 2000;
  constexpr unsigned total = producers * perProducer;
  std::vector<std::atomic<unsigned>> seen(total);
  for (auto& count : seen) {
    count.store(0);
  }
  std::atomic<unsigned> remaining{total};
  auto finished = std::make_shared<std::promise<void>>();
  auto finishedFuture = finished->get_future();
  std::vector<std::jthread> threads;
  for (unsigned producer = 0; producer < producers; ++producer) {
    threads.emplace_back([&, producer] {
      for (unsigned index = 0; index < perProducer; ++index) {
        const unsigned id = producer * perProducer + index;
        EXPECT_TRUE(executor.schedule([&, id] {
          EXPECT_EQ(std::this_thread::get_id(), owner) << "task migrated away from owner loop";
          seen[id].fetch_add(1);
          if (remaining.fetch_sub(1) == 1) {
            finished->set_value();
          }
        })) << "producer task rejected while running";
      }
    });
  }
  for (auto& thread : threads) {
    thread.join();
  }
  ready(finishedFuture, "multiple producers");
  for (const auto& count : seen) {
    EXPECT_EQ(count.load(), 1) << "task lost or executed more than once";
  }
}

TEST(UvExecutorTest, testCheckinAndYieldDoNotReenter) {
  auto executorOwner = UvExecutor::create();
  ASSERT_NE(executorOwner, nullptr);
  auto& executor = *executorOwner;
  struct State {
    bool insideOuter = false;
    unsigned completed = 0;
    std::promise<void> done;
  };
  auto state = std::make_shared<State>();
  auto done = state->done.get_future();
  EXPECT_TRUE(executor.schedule([&executor, state] {
    state->insideOuter = true;
    auto context = executor.checkout();
    EXPECT_NE(context, async_simple::Executor::NULLCTX) << "owner checkout returned NULLCTX";
    async_simple::ScheduleOptions options;
    options.prompt = false;
    EXPECT_TRUE(executor.checkin(
        [&executor, state, context] {
          EXPECT_FALSE(state->insideOuter) << "prompt=false checkin ran reentrantly";
          EXPECT_EQ(executor.checkout(), context) << "checkin changed context";
          if (++state->completed == 2) {
            state->done.set_value();
          }
        },
        context, options))
        << "checkin rejected";
    EXPECT_TRUE(executor.schedule(
        [state] {
          EXPECT_FALSE(state->insideOuter) << "YIELD schedule ran reentrantly";
          if (++state->completed == 2) {
            state->done.set_value();
          }
        },
        static_cast<uint64_t>(async_simple::Executor::Priority::YIELD)))
        << "YIELD schedule rejected";
    EXPECT_EQ(state->completed, 0) << "queued callbacks executed inside scheduling call";
    state->insideOuter = false;
  })) << "outer task rejected";
  ready(done, "checkin and YIELD");
}

Lazy<int> awaitExternalResult(UvExecutor* executor, async_simple::Future<int> incoming,
                              std::shared_ptr<std::promise<std::thread::id>> started) {
  EXPECT_TRUE(executor->currentThreadInExecutor()) << "spawn did not start on owner loop";
  auto owner = std::this_thread::get_id();
  auto context = executor->checkout();
  started->set_value(owner);
  int value = co_await std::move(incoming);
  EXPECT_EQ(std::this_thread::get_id(), owner) << "Future resumed coroutine on producer thread";
  EXPECT_EQ(executor->checkout(), context) << "Future resumed coroutine in another context";
  co_return value + 1;
}

TEST(UvExecutorTest, testFutureResumption) {
  auto executorOwner = UvExecutor::create();
  ASSERT_NE(executorOwner, nullptr);
  auto& executor = *executorOwner;
  async_simple::Promise<int> input;
  auto started = std::make_shared<std::promise<std::thread::id>>();
  auto startFuture = started->get_future();
  auto result = observe(executor.spawn(awaitExternalResult(&executor, input.getFuture(), started)));
  auto owner = ready(startFuture, "coroutine start");
  barrier(executor);
  std::jthread producer([promise = std::move(input), owner]() mutable {
    EXPECT_NE(std::this_thread::get_id(), owner) << "test producer unexpectedly is loop thread";
    promise.setValue(41);
  });
  producer.join();
  EXPECT_EQ(ready(result, "cross-thread Future resumption"), 42) << "Future value corrupted";
}

Lazy<void> cancellableTimer(UvExecutor* executor, std::shared_ptr<std::promise<void>> started) {
  auto owner = std::this_thread::get_id();
  started->set_value();
  bool cancelled = false;
  try {
    co_await async_simple::coro::sleep(30s);
  } catch (const async_simple::SignalException& error) {
    EXPECT_EQ(error.value(), async_simple::SignalType::Terminate) << "timer reported incorrect cancellation signal";
    cancelled = true;
  }
  EXPECT_TRUE(cancelled) << "cancelled timer returned normally";
  EXPECT_TRUE(executor->currentThreadInExecutor() && std::this_thread::get_id() == owner)
      << "timer cancellation resumed outside owner loop";
}

TEST(UvExecutorTest, testTimerCancellation) {
  auto executorOwner = UvExecutor::create();
  ASSERT_NE(executorOwner, nullptr);
  auto& executor = *executorOwner;
  auto signal = async_simple::Signal::create();
  auto started = std::make_shared<std::promise<void>>();
  auto startFuture = started->get_future();
  auto result = observe(executor.spawn(cancellableTimer(&executor, started).setLazyLocal(signal.get())));
  ready(startFuture, "cancellable timer start");
  barrier(executor);
  barrier(executor);
  std::jthread canceller([signal] { signal->emits(async_simple::SignalType::Terminate); });
  canceller.join();
  ready(result, "timer cancellation");
}

struct TimerRaceState {
  std::atomic<unsigned> resumes{0};
};

Lazy<bool> racingTimer(UvExecutor* executor, std::shared_ptr<TimerRaceState> state, std::chrono::milliseconds delay) {
  bool cancelled = false;
  try {
    co_await async_simple::coro::sleep(delay);
  } catch (const async_simple::SignalException& error) {
    EXPECT_EQ(error.value(), async_simple::SignalType::Terminate) << "timer race reported incorrect signal";
    cancelled = true;
  }
  EXPECT_TRUE(executor->currentThreadInExecutor()) << "timer race resumed outside owner loop";
  EXPECT_EQ(state->resumes.fetch_add(1), 0) << "timer race resumed the same operation twice";
  co_return cancelled;
}

TEST(UvExecutorTest, testTimerExpiryCancellationRace) {
  auto executorOwner = UvExecutor::create();
  ASSERT_NE(executorOwner, nullptr);
  auto& executor = *executorOwner;
  unsigned cancelled = 0;
  unsigned expired = 0;
  constexpr unsigned iterations = 160;
  for (unsigned iteration = 0; iteration < iterations; ++iteration) {
    auto signal = async_simple::Signal::create();
    auto state = std::make_shared<TimerRaceState>();
    const unsigned mode = iteration % 4;
    const auto delay = mode == 0 ? 0ms : mode == 3 ? 50ms : 1ms;
    auto result = observe(executor.spawn(racingTimer(&executor, state, delay).setLazyLocal(signal.get())));

    if (mode == 0) {
      // The result callback runs after the awaited coroutine frame has
      // been destroyed. A later emit must not retain its Slot/awaiter.
      EXPECT_TRUE(!ready(result, "naturally expired timer before late signal")) << "timer was cancelled before any signal was emitted";
      ++expired;
      std::jthread late([signal] { signal->emits(async_simple::SignalType::Terminate); });
      late.join();
    } else {
      if (mode == 3) {
        // In addition to racing registration, exercise cancellation
        // after the uv handle and Slot handler have been installed.
        barrier(executor);
        barrier(executor);
      }
      std::jthread canceller([signal, mode] {
        if (mode == 2) {
          std::this_thread::sleep_for(1ms);
        }
        signal->emits(async_simple::SignalType::Terminate);
      });
      const bool wasCancelled = ready(result, "timer expiry/cancel race");
      canceller.join();
      cancelled += wasCancelled;
      expired += !wasCancelled;
    }
    // Drain cancellation messages that may have been queued after expiry.
    // Only emits() runs on the foreign thread; Slot methods stay on-loop.
    barrier(executor);
    EXPECT_EQ(state->resumes.load(), 1) << "timer race produced an incorrect completion count";
  }
  EXPECT_GT(cancelled, 0) << "timer race did not exercise cancellation";
  EXPECT_GT(expired, 0) << "timer race did not exercise expiry";
  EXPECT_EQ(cancelled + expired, iterations) << "timer race lost a completion";
}

struct RawTimerState {
  uv_timer_t handle{};
  std::thread::id owner;
  std::promise<void> closed;
};

void closeRawTimer(UvExecutor& executor, const std::shared_ptr<RawTimerState>& state) {
  EXPECT_TRUE(executor.schedule([state] {
    EXPECT_EQ(std::this_thread::get_id(), state->owner) << "raw timer close ran outside owner loop";
    uv_timer_stop(&state->handle);
    uv_close(reinterpret_cast<uv_handle_t*>(&state->handle), [](uv_handle_t* handle) {
      auto* timer = static_cast<RawTimerState*>(handle->data);
      EXPECT_EQ(std::this_thread::get_id(), timer->owner) << "raw close callback ran outside owner loop";
      timer->closed.set_value();
    });
  })) << "draining rejected raw handle close";
}

TEST(UvExecutorTest, testRawInactiveAndUnrefHandlesRetainLoop) {
  // Exercise each case alone: one handle must not hide a shutdown bug in
  // the other case by independently keeping the loop alive.
  for (bool unreferenced : {false, true}) {
    auto executorOwner = UvExecutor::create();
    ASSERT_NE(executorOwner, nullptr);
    auto& executor = *executorOwner;
    auto raw = std::make_shared<RawTimerState>();
    auto closedFuture = raw->closed.get_future();
    auto initialized = std::make_shared<std::promise<void>>();
    auto initializedFuture = initialized->get_future();
    EXPECT_TRUE(executor.post([&executor, raw, unreferenced, initialized] {
      auto* loop = executor.getLoop();
      raw->owner = std::this_thread::get_id();
      EXPECT_EQ(uv_timer_init(loop, &raw->handle), 0) << "raw timer init failed";
      raw->handle.data = raw.get();
      if (unreferenced) {
        EXPECT_EQ(uv_timer_start(
                      &raw->handle, [](uv_timer_t*) { ADD_FAILURE() << "long raw timer fired unexpectedly"; }, 60000, 0),
                  0)
            << "unref raw timer start failed";
        uv_unref(reinterpret_cast<uv_handle_t*>(&raw->handle));
        EXPECT_TRUE(uv_is_active(reinterpret_cast<uv_handle_t*>(&raw->handle)) &&
                    !uv_has_ref(reinterpret_cast<uv_handle_t*>(&raw->handle)))
            << "raw timer is not active and unreferenced";
      } else {
        EXPECT_TRUE(!uv_is_active(reinterpret_cast<uv_handle_t*>(&raw->handle))) << "new raw timer unexpectedly active";
      }
      initialized->set_value();
    })) << "raw timer setup rejected";
    ready(initializedFuture, "raw handle initialization");
    executor.stop();
    auto joined = std::make_shared<std::promise<void>>();
    auto joinFuture = joined->get_future();
    std::jthread joiner([&executor, joined] {
      executor.join();
      joined->set_value();
    });
    EXPECT_EQ(joinFuture.wait_for(30ms), std::future_status::timeout)
        << (unreferenced ? "shutdown ignored an unref raw handle" : "shutdown ignored an inactive raw handle");
    closeRawTimer(executor, raw);
    ready(closedFuture, "raw handle close");
    ready(joinFuture, "join after raw handle close");
    joiner.join();
  }
}

TEST(UvExecutorTest, testUnhandledTaskExceptionDoesNotStopLoop) {
  auto reported = std::make_shared<std::promise<std::string>>();
  auto reportFuture = reported->get_future();
  auto count = std::make_shared<std::atomic<unsigned>>(0);
  UvExecutor::Options options;
  options.on_unhandled_exception = [reported, count](std::exception_ptr error) {
    EXPECT_EQ(count->fetch_add(1), 0) << "task exception reported more than once";
    try {
      std::rethrow_exception(error);
    } catch (const std::runtime_error& caught) {
      reported->set_value(caught.what());
    } catch (...) {
      ADD_FAILURE() << "unhandled exception hook received incorrect exception type";
    }
  };
  auto executorOwner = UvExecutor::create(options);
  ASSERT_NE(executorOwner, nullptr);
  auto& executor = *executorOwner;
  EXPECT_TRUE(executor.schedule([] { throw std::runtime_error("expected-task-failure"); })) << "throwing task rejected";
  auto following = std::make_shared<std::promise<void>>();
  auto followingFuture = following->get_future();
  EXPECT_TRUE(executor.schedule([&executor, following] {
    EXPECT_TRUE(executor.currentThreadInExecutor()) << "task after exception ran outside owner loop";
    following->set_value();
  })) << "task following exception rejected";
  EXPECT_EQ(ready(reportFuture, "unhandled exception hook"), "expected-task-failure")
      << "unhandled exception hook lost original exception";
  ready(followingFuture, "task following an exception");
  barrier(executor);
  EXPECT_EQ(count->load(), 1) << "incorrect exception hook count";
}

TEST(UvExecutorTest, testDrainingRetainsSuspendedTasks) {
  auto executorOwner = UvExecutor::create();
  ASSERT_NE(executorOwner, nullptr);
  auto& executor = *executorOwner;
  async_simple::Promise<int> input;
  auto started = std::make_shared<std::promise<std::thread::id>>();
  auto startFuture = started->get_future();
  auto result = observe(executor.spawn(awaitExternalResult(&executor, input.getFuture(), started)));
  ready(startFuture, "draining coroutine start");
  barrier(executor);
  executor.stop();
  EXPECT_FALSE(executor.post([] {})) << "draining admitted new business";
  barrier(executor);  // Existing continuations still have a progress path.

  auto joined = std::make_shared<std::promise<void>>();
  auto joinFuture = joined->get_future();
  std::jthread joiner([&executor, joined] {
    executor.join();
    joined->set_value();
  });
  EXPECT_EQ(joinFuture.wait_for(30ms), std::future_status::timeout) << "join ignored a suspended spawned coroutine";
  std::jthread producer([promise = std::move(input)]() mutable { promise.setValue(99); });
  producer.join();
  EXPECT_EQ(ready(result, "suspended task during draining"), 100) << "draining lost Future value";
  ready(joinFuture, "join after spawned coroutine completes");
  joiner.join();
}

TEST(UvExecutorTest, testExplicitKeepAliveCopiesDelayShutdown) {
  auto executorOwner = UvExecutor::create();
  ASSERT_NE(executorOwner, nullptr);
  auto& executor = *executorOwner;
  using KeepAlive = async_simple::Executor::KeepAlive<>;
  std::optional<KeepAlive> first(async_simple::getKeepAliveToken(executor));
  std::optional<KeepAlive> second(*first);
  executor.stop();
  auto joined = std::make_shared<std::promise<void>>();
  auto joinFuture = joined->get_future();
  std::jthread joiner([&executor, joined] {
    executor.join();
    joined->set_value();
  });
  EXPECT_EQ(joinFuture.wait_for(30ms), std::future_status::timeout) << "join ignored a live KeepAlive";
  first.reset();
  EXPECT_EQ(joinFuture.wait_for(30ms), std::future_status::timeout) << "join ignored a copied KeepAlive";
  second.reset();
  ready(joinFuture, "join after final KeepAlive release");
  joiner.join();
}

TEST(UvExecutorTest, testStopRacesFinalKeepAliveRelease) {
  constexpr unsigned iterations = 64;
  for (unsigned iteration = 0; iteration < iterations; ++iteration) {
    auto executorOwner = UvExecutor::create();
    ASSERT_NE(executorOwner, nullptr);
    auto& executor = *executorOwner;
    auto keepAlive = async_simple::getKeepAliveToken(executor);
    auto releaseGo = std::make_shared<std::promise<void>>();
    auto go = releaseGo->get_future().share();
    auto stopped = std::make_shared<std::promise<void>>();
    auto stoppedFuture = stopped->get_future();
    auto released = std::make_shared<std::promise<void>>();
    auto releasedFuture = released->get_future();
    std::jthread stopper([&executor, go, stopped, iteration] {
      EXPECT_EQ(go.wait_for(3s), std::future_status::ready) << "stop/release start gate timed out";
      if (iteration % 2) {
        std::this_thread::yield();
      }
      executor.stop();
      executor.stop();  // Also exercise stop's idempotence.
      stopped->set_value();
    });
    std::jthread releaser([keepAlive = std::move(keepAlive), go, released, iteration]() mutable {
      EXPECT_EQ(go.wait_for(3s), std::future_status::ready) << "KeepAlive release start gate timed out";
      if (!(iteration % 2)) {
        std::this_thread::yield();
      }
      keepAlive.reset();
      released->set_value();
    });
    releaseGo->set_value();
    ready(stoppedFuture, "concurrent stop");
    ready(releasedFuture, "concurrent final KeepAlive release");
    stopper.join();
    releaser.join();
    auto joined = std::make_shared<std::promise<void>>();
    auto joinFuture = joined->get_future();
    std::jthread joiner([&executor, joined] {
      executor.join();
      joined->set_value();
    });
    ready(joinFuture, "join after stop/final-KeepAlive race");
    joiner.join();
    EXPECT_FALSE(executor.schedule([] {})) << "stopped executor accepted a task after join";
  }
}

Lazy<unsigned> fairnessTimer(std::atomic<unsigned>* processed, std::shared_ptr<std::promise<void>> started) {
  started->set_value();
  co_await async_simple::coro::sleep(25ms);
  co_return processed->load();
}

TEST(UvExecutorTest, testFloodDoesNotStarveTimer) {
  auto executorOwner = UvExecutor::create();
  ASSERT_NE(executorOwner, nullptr);
  auto& executor = *executorOwner;
  constexpr unsigned total = 1200;
  std::atomic<unsigned> processed{0};
  auto started = std::make_shared<std::promise<void>>();
  auto startFuture = started->get_future();
  auto timer = observe(executor.spawn(fairnessTimer(&processed, started)));
  ready(startFuture, "fairness timer start");
  barrier(executor);
  barrier(executor);
  auto complete = std::make_shared<std::promise<void>>();
  auto completeFuture = complete->get_future();
  EXPECT_TRUE(executor.schedule([&executor, &processed, complete] {
    // Queue the entire flood before allowing another uv iteration.
    for (unsigned index = 0; index < total; ++index) {
      EXPECT_TRUE(executor.schedule([&processed, complete] {
        auto until = std::chrono::steady_clock::now() + 150us;
        while (std::chrono::steady_clock::now() < until) {
          std::atomic_signal_fence(std::memory_order_seq_cst);
        }
        if (processed.fetch_add(1) + 1 == total) {
          complete->set_value();
        }
      })) << "flood task rejected";
    }
  })) << "flood setup rejected";
  auto observed = ready(timer, "timer under task flood");
  EXPECT_LT(observed, total) << "mailbox drained entire task flood before servicing timer";
  ready(completeFuture, "task flood completion");
}

}  // namespace
