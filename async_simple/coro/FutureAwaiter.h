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
#ifndef ASYNC_SIMPLE_CORO_FUTURE_AWAITER_H
#define ASYNC_SIMPLE_CORO_FUTURE_AWAITER_H

#ifndef ASYNC_SIMPLE_USE_MODULES
#include <atomic>
#include <exception>
#include <memory>
#include <type_traits>

#include "async_simple/Future.h"
#include "async_simple/Signal.h"
#include "async_simple/coro/Lazy.h"
#include "async_simple/experimental/coroutine.h"

#endif  // ASYNC_SIMPLE_USE_MODULES

namespace async_simple {

namespace coro::detail {
template <typename T>
struct FutureAwaiter {
  Future<T> future_;
  Slot* cancellationSlot_ = nullptr;
  bool await_ready() { return future_.hasResult(); }

  struct ResumeState {
    std::atomic<bool> pending{true};
    Executor::KeepAlive<> executor;
    Executor::Context context;

    ResumeState(Executor::KeepAlive<> ex, Executor::Context ctx) : executor(std::move(ex)), context(ctx) {}

    // Only the atomic winner may call this. Losing callbacks can outlive
    // both the awaiting frame and the executor: their state no longer
    // contains a strong reference and they never dereference either one.
    void resume(std::coroutine_handle<> continuation) {
      auto owner = std::move(executor);
      if (owner) {
        // The local owner protects checkin itself (including an inline
        // implementation); the queued owner protects later resumption.
        owner->checkin(
            [continuation, lifetime = owner.copy()]() mutable {
              (void)lifetime;
              continuation.resume();
            },
            context);
      } else {
        continuation.resume();
      }
    }
  };

  template <typename PromiseType>
  bool await_suspend_cancellable(CoroHandle<PromiseType> continuation, Executor::KeepAlive<> ex, Executor::Context ctx,
                                 Slot* cancellationSlot) {
    cancellationSlot_ = cancellationSlot;
    auto future = std::make_unique<Future<T>>(std::move(future_));
    future_ = makeReadyFuture<T>(
        std::make_exception_ptr(async_simple::SignalException(SignalType::Terminate, "FutureAwaiter is cancelled by signal")));
    // Add thread fence, make sure future_ has being assigned before
    // continuation or cancellation in arm.
    std::atomic_thread_fence(std::memory_order_acq_rel);
    auto state = std::make_shared<ResumeState>(std::move(ex), ctx);
    if (!signalHelper{Terminate}.tryEmplace(cancellationSlot, [continuation, state](auto&&...) mutable {
          if (!state->pending.exchange(false)) {
            return;
          }
          state->resume(continuation);
        })) {
      return false;
    }
    auto future_ptr = future.get();
    future_ptr->setContinuation([this, continuation, state = std::move(state), future = std::move(future)](auto&&...) mutable {
      // Cancellation may already have destroyed *this. The losing
      // late callback must touch neither the awaiter nor its frame,
      // and must not retain the executor after cancellation won.
      if (!state->pending.exchange(false)) {
        return;
      }
      this->future_ = std::move(*future);
      state->resume(continuation);
    });
    return true;
  }

  template <typename PromiseType>
  bool await_suspend(CoroHandle<PromiseType> continuation) {
    static_assert(std::is_base_of_v<LazyPromiseBase, PromiseType>, "FutureAwaiter is only allowed to be called by Lazy");
    auto ex = continuation.promise()._executor.copy();
    Executor::Context ctx = Executor::NULLCTX;
    if (ex) {
      ctx = ex->checkout();
    }
    if (continuation.promise()._lazy_local) {
      if (auto cancellationSlot = continuation.promise()._lazy_local->getSlot()) {
        return await_suspend_cancellable(continuation, std::move(ex), ctx, cancellationSlot);
      }
    }
    future_.setContinuation([continuation, ex = std::move(ex), ctx](Try<T>&& t) mutable {
      if (ex) {
        ex->checkin(continuation, ctx);
      } else {
        continuation.resume();
      }
    });
    return true;
  }
  auto await_resume() {
    // Signal owns handler nodes beyond Slot destruction. On ordinary
    // completion remove our unused cancellation handler now, otherwise a
    // still-live Signal would retain its executor indefinitely.
    if (auto* slot = std::exchange(cancellationSlot_, nullptr)) {
      slot->clear(Terminate);
    }
    if constexpr (std::is_same_v<T, void>) {
      // Inspect the result even for void: the cancellation path replaces
      // future_ with a ready future carrying SignalException. Skipping
      // value() here would silently swallow the cancellation and make
      // the co_await return normally instead of throwing.
      future_.value();
    } else {
      return std::move(future_.value());
    }
  }
};
}  // namespace coro::detail

template <typename T>
auto operator co_await(Future<T>&& future) {
  return coro::detail::FutureAwaiter<T>{std::move(future)};
}

template <typename T>
[[deprecated("Require an rvalue future.")]] auto operator co_await(T&& future)
  requires IsFuture<std::decay_t<T>>::value
{
  return std::move(operator co_await(std::move(future)));
}

}  // namespace async_simple

#endif
