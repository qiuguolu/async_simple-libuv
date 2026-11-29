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

#include "async_simple/executors/UvExecutor.h"

#include <cstdio>
#include <stdexcept>
#include <string>

namespace async_simple {
namespace executors {
namespace {

using Clock = std::chrono::steady_clock;

void ReportFatalUvError(int status, const char* operation) noexcept {
  if (status < 0) {
    std::fprintf(stderr, "%s: %s\n", operation, uv_strerror(status));
    std::terminate();
  }
}
}  // namespace

thread_local UvExecutor* UvExecutor::current_ = nullptr;

struct UvExecutor::Timer {
  UvExecutor* owner_;
  Executor::KeepAlive<> keep_alive_;
  Func continuation_;
  async_simple::Slot* slot_;
  Clock::time_point deadline_;
  uv_timer_t handle_{};
  std::shared_ptr<Timer> handle_owner_;
  bool initialized_ = false;  // all flags below are loop-thread only
  bool finished_ = false;
};

std::shared_ptr<UvExecutor> UvExecutor::create() noexcept { return create(Options{}); }

std::shared_ptr<UvExecutor> UvExecutor::create(const Options& options) noexcept {
  try {
    auto executor = std::shared_ptr<UvExecutor>(new UvExecutor(options));
    executor->StartAndWait();
    return executor;
  } catch (...) {
    return nullptr;
  }
}

UvExecutor::UvExecutor(const Options& options) : Executor("libuv"), options_(options) {
  if (options_.max_tasks_per_tick == 0 || options_.max_task_time_per_tick.count() <= 0) {
    throw std::invalid_argument("UvExecutor requires a positive task budget");
  }
}

void UvExecutor::StartAndWait() {
  auto ready_future = ready_promise_.get_future();
  thread_ = std::thread([this] { Run(); });
  ready_future.get();
}

UvExecutor::~UvExecutor() {
  if (currentThreadInExecutor()) {
    std::fputs("UvExecutor must be destroyed outside its loop thread\n", stderr);
    std::terminate();
  }

  stop();
  join();
  joinKeepAlive();
}

bool UvExecutor::Enqueue(Func func, bool root) {
  if (!func) {
    throw std::invalid_argument("cannot schedule an empty function");
  }

  // std::function moves can retain SBO captures in the source. Wrap before
  // locking so queue extraction/destruction never releases user state
  // in-lock.
  Task task(std::move(func));
  std::lock_guard lock(mutex_);
  if (state_ != State::Running && !(state_ == State::Draining && !root)) {
    return false;
  }

  queue_.push_back(std::move(task));

  // Serialize sends with the Closing transition and uv_close(wakeup_).
  const int status = uv_async_send(&wakeup_);
  ReportFatalUvError(status, "uv_async_send");
  return true;
}

bool UvExecutor::schedule(Func func) { return Enqueue(std::move(func), false); }

bool UvExecutor::schedule(Func func, std::uint64_t /*schedule_info*/) {
  // A FIFO always-post policy satisfies YIELD and avoids recursive execution.
  return schedule(std::move(func));
}

bool UvExecutor::post(Func func) { return Enqueue(std::move(func), true); }

bool UvExecutor::currentThreadInExecutor() const { return current_ == this; }

std::size_t UvExecutor::currentContextId() const { return currentThreadInExecutor() ? reinterpret_cast<std::size_t>(&loop_) : 0; }

UvExecutor::Context UvExecutor::checkout() { return currentThreadInExecutor() ? &loop_ : nullptr; }

bool UvExecutor::checkin(Func func, Context context, async_simple::ScheduleOptions /*opts*/) {
  if (context && context != &loop_) {
    throw std::invalid_argument("context belongs to another executor");
  }

  return schedule(std::move(func));
}

uv_loop_t* UvExecutor::getLoop() {
  if (!currentThreadInExecutor()) {
    throw std::logic_error("getLoop() is only valid on the owning loop thread");
  }

  return &loop_;
}

async_simple::Executor::KeepAlive<> UvExecutor::AcquireKeepAlive(bool root) {
  std::lock_guard lock(mutex_);
  if (state_ != State::Running && !(state_ == State::Draining && !root)) {
    throw std::runtime_error("UvExecutor is no longer accepting new work");
  }

  if (keepAliveCount() == 0) {
    throw std::runtime_error("cannot revive a stopped executor");
  }

  return async_simple::getKeepAliveToken(this);
}

void UvExecutor::keepAliveRelease() noexcept {
  // A final decrement, its wakeup, and the Closing transition share a lock.
  // WeakRef's successful CAS acquisition likewise cannot revive a zero count.
  std::lock_guard lock(mutex_);
  async_simple::DefaultKeepAliveExecutor::keepAliveRelease();
  if (state_ == State::Running || state_ == State::Draining) {
    const int status = uv_async_send(&wakeup_);
    ReportFatalUvError(status, "uv_async_send(release keepalive)");
  }
}

void UvExecutor::stop() {
  bool release_owner = false;
  {
    std::lock_guard lock(mutex_);
    if (state_ == State::Running) {
      state_ = State::Draining;
      release_owner = true;
    }
  }

  // releaseKeepAlive invokes our virtual release, so never call it while
  // holding mutex_. The owner token prevents closing in this brief interval.
  if (release_owner) {
    releaseKeepAlive();
  }
}

void UvExecutor::join() {
  if (currentThreadInExecutor()) {
    throw std::logic_error("join() cannot run on the executor thread");
  }

  std::lock_guard lock(join_mutex_);
  if (thread_.joinable()) {
    thread_.join();
  }
}

void UvExecutor::Run() noexcept {
  current_ = this;
  bool loop_initialized = false;
  bool async_initialized = false;
  bool prepare_initialized = false;
  try {
    auto check = [](int status, const char* operation) {
      if (status < 0) {
        throw std::runtime_error(std::string(operation) + ": " + uv_strerror(status));
      }
    };

    const int loop_init_status = uv_loop_init(&loop_);
    check(loop_init_status, "uv_loop_init");
    loop_initialized = true;

    const int async_init_status = uv_async_init(&loop_, &wakeup_, &UvExecutor::OnAsync);
    check(async_init_status, "uv_async_init");
    async_initialized = true;
    wakeup_.data = this;

    const int prepare_init_status = uv_prepare_init(&loop_, &prepare_);
    check(prepare_init_status, "uv_prepare_init");
    prepare_initialized = true;
    prepare_.data = this;

    const int prepare_start_status = uv_prepare_start(&prepare_, &UvExecutor::OnPrepare);
    check(prepare_start_status, "uv_prepare_start");
  } catch (...) {
    auto error = std::current_exception();
    if (prepare_initialized) {
      uv_close(reinterpret_cast<uv_handle_t*>(&prepare_), nullptr);
    }

    if (async_initialized) {
      uv_close(reinterpret_cast<uv_handle_t*>(&wakeup_), nullptr);
    }

    if (loop_initialized) {
      uv_run(&loop_, UV_RUN_DEFAULT);
      const int status = uv_loop_close(&loop_);
      ReportFatalUvError(status, "uv_loop_close(start failure)");
    }

    {
      std::lock_guard lock(mutex_);
      state_ = State::Stopped;
    }

    ready_promise_.set_exception(error);
    current_ = nullptr;
    return;
  }

  uv_run(&loop_, UV_RUN_DEFAULT);
  const int status = uv_loop_close(&loop_);
  ReportFatalUvError(status, "uv_loop_close");

  {
    std::lock_guard lock(mutex_);
    state_ = State::Stopped;
  }

  current_ = nullptr;
}

void UvExecutor::OnAsync(uv_async_t* handle) noexcept { static_cast<UvExecutor*>(handle->data)->DrainTasks(); }

void UvExecutor::OnPrepare(uv_prepare_t* handle) noexcept {
  auto& executor = *static_cast<UvExecutor*>(handle->data);
  if (!executor.ready_) {
    {
      std::lock_guard lock(executor.mutex_);
      executor.state_ = State::Running;
    }

    executor.ready_ = true;
    executor.ready_promise_.set_value();
  }

  executor.MaybeFinish();
}

void UvExecutor::DrainTasks() noexcept {
  const auto started = Clock::now();
  std::size_t count = 0;
  while (count < options_.max_tasks_per_tick) {
    Task work;
    {
      std::lock_guard lock(mutex_);
      if (queue_.empty()) {
        break;
      }

      work = std::move(queue_.front());
      queue_.pop_front();
    }

    try {
      work();
    } catch (...) {
      ReportException(std::current_exception());
    }

    ++count;

    // Release captures (including KeepAlive tokens) before checking for shutdown.
    work = {};
    if (Clock::now() - started >= options_.max_task_time_per_tick) {
      break;
    }
  }

  std::lock_guard lock(mutex_);
  if (!queue_.empty()) {
    const int status = uv_async_send(&wakeup_);
    ReportFatalUvError(status, "uv_async_send(remaining tasks)");
  }
}

void UvExecutor::MaybeFinish() noexcept {
  std::lock_guard lock(mutex_);
  if (state_ != State::Draining || !queue_.empty() || keepAliveCount() != 0) {
    return;
  }

  struct WalkState {
    UvExecutor* owner_;
    std::size_t external_ = 0;
  } walk{this};

  uv_walk(
      &loop_,
      [](uv_handle_t* handle, void* data) {
        auto& info = *static_cast<WalkState*>(data);
        if (handle != reinterpret_cast<uv_handle_t*>(&info.owner_->wakeup_) &&
            handle != reinterpret_cast<uv_handle_t*>(&info.owner_->prepare_)) {
          ++info.external_;
        }
      },
      &walk);

  // Inactive/unref handles also need closing, even when uv_loop_alive is false.
  if (walk.external_ != 0) {
    return;
  }

  uv_unref(reinterpret_cast<uv_handle_t*>(&wakeup_));
  uv_unref(reinterpret_cast<uv_handle_t*>(&prepare_));
  const bool outstanding_requests = uv_loop_alive(&loop_) != 0;
  uv_ref(reinterpret_cast<uv_handle_t*>(&wakeup_));
  uv_ref(reinterpret_cast<uv_handle_t*>(&prepare_));

  if (outstanding_requests) {
    return;
  }

  state_ = State::Closing;
  uv_prepare_stop(&prepare_);
  uv_close(reinterpret_cast<uv_handle_t*>(&prepare_), nullptr);
  uv_close(reinterpret_cast<uv_handle_t*>(&wakeup_), nullptr);
}

void UvExecutor::schedule(Func func, Duration delay) {
  schedule(std::move(func), delay, static_cast<std::uint64_t>(Priority::DEFAULT), nullptr);
}

void UvExecutor::schedule(Func func, Duration delay, std::uint64_t /*schedule_info*/, async_simple::Slot* slot) {
  if (!func) {
    throw std::invalid_argument("cannot schedule an empty timer callback");
  }

  auto timer = std::make_shared<Timer>();
  timer->owner_ = this;
  timer->keep_alive_ = AcquireKeepAlive(false);
  timer->continuation_ = std::move(func);
  timer->slot_ = slot;
  const auto now = Clock::now();
  const auto available = std::chrono::duration_cast<Duration>(Clock::time_point::max() - now);
  timer->deadline_ = delay <= Duration::zero() ? now : delay >= available ? Clock::time_point::max() : now + delay;

  if (!Enqueue([timer] { timer->owner_->StartTimer(timer); }, false)) {
    std::terminate();
  }
}

void UvExecutor::StartTimer(const std::shared_ptr<Timer>& timer) noexcept {
  if (timer->finished_) {
    return;
  }

  if (timer->slot_) {
    std::weak_ptr<Timer> weak = timer;
    const bool not_canceled = async_simple::signalHelper{async_simple::Terminate}.tryEmplace(timer->slot_, [weak](auto&&...) {
      if (auto pending = weak.lock()) {
        auto* owner = pending->owner_;
        // The timer's keep_alive_ protects even a signal handler that was already running when the loop cleared its registration.
        if (!owner->schedule([pending] { pending->owner_->FinishTimer(pending); })) {
          std::terminate();
        }
      }
    });

    if (!not_canceled) {
      FinishTimer(timer);
      return;
    }
  }

  const int init_status = uv_timer_init(&loop_, &timer->handle_);
  ReportFatalUvError(init_status, "uv_timer_init");
  timer->initialized_ = true;
  timer->handle_.data = timer.get();
  timer->handle_owner_ = timer;

  const auto now = Clock::now();
  const auto remaining = timer->deadline_ > now ? timer->deadline_ - now : Clock::duration::zero();
  const auto millis = std::chrono::ceil<std::chrono::milliseconds>(remaining).count();

  // libuv caches loop time. Refresh it after potentially long task batches.
  uv_update_time(&loop_);
  const int start_status = uv_timer_start(&timer->handle_, &UvExecutor::OnTimer, static_cast<std::uint64_t>(millis), 0);
  ReportFatalUvError(start_status, "uv_timer_start");
}

void UvExecutor::OnTimer(uv_timer_t* handle) noexcept {
  auto* timer = static_cast<Timer*>(handle->data);
  auto keep_alive = timer->handle_owner_;
  timer->owner_->FinishTimer(keep_alive);
}

void UvExecutor::FinishTimer(const std::shared_ptr<Timer>& timer) noexcept {
  if (timer->finished_) {
    return;
  }

  timer->finished_ = true;
  if (auto* slot = std::exchange(timer->slot_, nullptr)) {
    slot->clear(async_simple::Terminate);
  }

  if (timer->initialized_) {
    uv_timer_stop(&timer->handle_);
    uv_close(reinterpret_cast<uv_handle_t*>(&timer->handle_), &UvExecutor::OnTimerClosed);
  }

  auto continuation = std::move(timer->continuation_);
  try {
    continuation();
  } catch (...) {
    ReportException(std::current_exception());
  }
  // No access to the Slot/coroutine frame after continuation: it may be gone.
}

void UvExecutor::OnTimerClosed(uv_handle_t* handle) noexcept {
  auto* timer = static_cast<Timer*>(handle->data);
  // A concurrent signal callback can retain another reference. Its keep_alive_
  // keeps the executor usable until its late cancellation command completes.
  auto keep_alive = std::move(timer->handle_owner_);
}

void UvExecutor::ReportException(std::exception_ptr error) noexcept {
  try {
    if (options_.on_unhandled_exception) {
      options_.on_unhandled_exception(std::move(error));
    } else {
      try {
        std::rethrow_exception(error);
      } catch (const std::exception& e) {
        std::fprintf(stderr, "UvExecutor task error: %s\n", e.what());
      } catch (...) {
        std::fputs("UvExecutor task error: unknown exception\n", stderr);
      }
    }
  } catch (...) {
    std::fputs("UvExecutor exception handler threw\n", stderr);
  }
}

}  // namespace executors
}  // namespace async_simple
