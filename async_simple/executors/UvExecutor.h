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

#ifndef ASYNC_SIMPLE_EXECUTORS_UVEXECUTOR_H
#define ASYNC_SIMPLE_EXECUTORS_UVEXECUTOR_H

#include <uv.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <exception>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <thread>
#include <utility>

#include "async_simple/DefaultKeepAliveExecutor.h"
#include "async_simple/Promise.h"
#include "async_simple/coro/Lazy.h"

namespace async_simple {
namespace executors {

class UvExecutor final : public async_simple::DefaultKeepAliveExecutor {
  struct Timer;

 public:
  struct Options {
    std::size_t max_tasks_per_tick = 128;
    std::chrono::microseconds max_task_time_per_tick{1000};
    std::function<void(std::exception_ptr)> on_unhandled_exception;
  };

  static std::shared_ptr<UvExecutor> create() noexcept;
  static std::shared_ptr<UvExecutor> create(const Options& options) noexcept;

  ~UvExecutor() override;
  UvExecutor(const UvExecutor&) = delete;
  UvExecutor& operator=(const UvExecutor&) = delete;

  using Executor::checkin;

  bool schedule(Func func) override;
  bool schedule(Func func, std::uint64_t schedule_info) override;

  bool currentThreadInExecutor() const override;
  std::size_t currentContextId() const override;
  Context checkout() override;
  bool checkin(Func func, Context context, async_simple::ScheduleOptions opts) override;
  async_simple::IOExecutor* getIOExecutor() override { return nullptr; }

  // New business enters here. These reject work once draining starts.
  bool post(Func func);

  // Access/modify native handles only on this executor's thread. Every
  // successful uv_*_init must eventually be paired with uv_close.
  uv_loop_t* getLoop();

  // Raw Future/Lazy .via(this) now acquire KeepAlive automatically as well.
  // spawn additionally gates new roots and returns an executor-bound Future.
  template <typename T>
  async_simple::Future<T> spawn(async_simple::coro::Lazy<T> task) {
    static_assert(std::is_void_v<T> || std::is_nothrow_move_constructible_v<T>,
                  "async_simple Lazy result transfer requires a nonthrowing move");
    auto keep_alive = AcquireKeepAlive(true);
    async_simple::Promise<T> promise;
    auto future = promise.getFuture().via(keep_alive);
    try {
      std::move(task).via(this).start([this, promise, keep_alive = std::move(keep_alive)](async_simple::Try<T> result) mutable {
        try {
          if (result.hasError()) {
            promise.setException(result.getException());
          } else if constexpr (std::is_void_v<T>) {
            promise.setValue();
          } else {
            promise.setValue(std::move(result).value());
          }
        } catch (...) {
          ReportException(std::current_exception());
        }
      });
    } catch (...) {
      promise.setException(std::current_exception());
    }

    return future;
  }

  // Does not force-cancel user I/O. Existing progress may still use schedule
  // and checkin while draining. Close native handles and settle producers.
  void stop();
  void join();

 protected:
  void keepAliveRelease() noexcept override;
  void schedule(Func func, Duration delay) override;
  void schedule(Func func, Duration delay, std::uint64_t schedule_info, async_simple::Slot* slot) override;

 private:
  explicit UvExecutor(const Options& options);
  void StartAndWait();

  using Task = async_simple::util::move_only_function<void()>;
  enum class State { Starting, Running, Draining, Closing, Stopped };

  bool Enqueue(Func func, bool root);
  Executor::KeepAlive<> AcquireKeepAlive(bool root);
  void Run() noexcept;
  void DrainTasks() noexcept;
  void MaybeFinish() noexcept;
  void StartTimer(const std::shared_ptr<Timer>& timer) noexcept;
  void FinishTimer(const std::shared_ptr<Timer>& timer) noexcept;
  void ReportException(std::exception_ptr error) noexcept;

  static void OnAsync(uv_async_t* handle) noexcept;
  static void OnPrepare(uv_prepare_t* handle) noexcept;
  static void OnTimer(uv_timer_t* handle) noexcept;
  static void OnTimerClosed(uv_handle_t* handle) noexcept;
  static thread_local UvExecutor* current_;

  Options options_;
  uv_loop_t loop_{};
  uv_async_t wakeup_{};
  uv_prepare_t prepare_{};

  std::thread thread_;
  std::promise<void> ready_promise_;

  std::mutex mutex_;
  std::mutex join_mutex_;
  std::deque<Task> queue_;

  State state_ = State::Starting;
  bool ready_ = false;  // loop-thread only
};

}  // namespace executors
}  // namespace async_simple

#endif  // ASYNC_SIMPLE_EXECUTORS_UVEXECUTOR_H
