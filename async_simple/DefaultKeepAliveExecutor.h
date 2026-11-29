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

#ifndef ASYNC_SIMPLE_DEFAULTKEEPALIVEEXECUTOR_H
#define ASYNC_SIMPLE_DEFAULTKEEPALIVEEXECUTOR_H

#ifndef ASYNC_SIMPLE_USE_MODULES
#include <atomic>
#include <cassert>
#include <cstddef>
#include <memory>
#include <type_traits>

#include "async_simple/Executor.h"
#endif  // ASYNC_SIMPLE_USE_MODULES

// Keep the local class definition available after import std in module builds.
#include "async_simple/detail/KeepAliveBaton.h"

// Copied from folly/DefaultKeepAliveExecutor.h. Necessary adaptations: the
// std-library Baton subset, bool schedule/context hooks, absent
// SequencedExecutor, and nonblocking/idempotent owner release for libuv's
// stop().
namespace async_simple {

/// An Executor accepts units of work with add(), which should be
/// threadsafe.
class DefaultKeepAliveExecutor : public virtual Executor {
 public:
  virtual ~DefaultKeepAliveExecutor() override {
    // Construction failure can reach the base with only its initial
    // reference. Normal owners must join before derived members are
    // destroyed.
    if (keepAlive_) {
      if (keepAliveCount() != 1) {
        std::terminate();
      }
      releaseKeepAlive();
    }
    assert(!keepAlive_);
    if (keepAliveCount() != 0) {
      std::terminate();
    }
  }

  template <typename ExecutorT>
  static auto getWeakRef(ExecutorT& executor) {
    static_assert(std::is_base_of<DefaultKeepAliveExecutor, ExecutorT>::value,
                  "getWeakRef only works for async_simple::DefaultKeepAliveExecutor "
                  "implementations.");
    // async_simple has no SequencedExecutor marker interface to preserve.
    using WeakRefExecutorType = Executor;
    return WeakRef<WeakRefExecutorType>::create(executor.controlBlock_, &executor);
  }

  Executor::KeepAlive<> weakRef() { return getWeakRef(*this); }

  class WeakRefExecutor : public virtual Executor {};

 protected:
  // libuv needs to request shutdown without blocking the loop thread. This
  // splits Folly's owner-token reset from its Baton wait, and is idempotent.
  void releaseKeepAlive() noexcept {
    if (!keepAliveReleased_.exchange(true, std::memory_order_acq_rel)) {
      keepAlive_.reset();
    }
  }

  size_t keepAliveCount() const noexcept {
    return static_cast<size_t>(controlBlock_->keepAliveCount_.load(std::memory_order_acquire));
  }

  void joinKeepAlive() {
    releaseKeepAlive();
    keepAliveReleaseBaton_.wait();
  }

  void joinAndResetKeepAlive() {
    joinKeepAlive();
    [[maybe_unused]] auto keepAliveCount = controlBlock_->keepAliveCount_.exchange(1, std::memory_order_relaxed);
    assert(keepAliveCount == 0);
    keepAliveReleaseBaton_.reset();
    keepAlive_ = makeKeepAlive(this);
    keepAliveReleased_.store(false, std::memory_order_release);
  }

 private:
  struct ControlBlock {
    std::atomic<ptrdiff_t> keepAliveCount_{1};
  };

  template <typename ExecutorT = Executor>
  class WeakRef : public virtual ExecutorT, public virtual WeakRefExecutor {
   public:
    static Executor::KeepAlive<ExecutorT> create(std::shared_ptr<ControlBlock> controlBlock, ExecutorT* executor) {
      return makeKeepAlive(new WeakRef(std::move(controlBlock), executor));
    }

    bool schedule(Func f) override {
      if (auto executor = lock()) {
        return executor->schedule(std::move(f));
      }
      // Folly's void add() drops expired work; report the same drop
      // through async_simple's bool-returning schedule contract.
      return false;
    }

    bool schedule(Func f, uint64_t priority) override {
      if (auto executor = lock()) {
        return executor->schedule(std::move(f), priority);
      }
      return false;
    }

    // These hooks have no counterparts on folly::Executor, but async_simple
    // Future continuations need them when the executor is a weak proxy.
    bool currentThreadInExecutor() const override {
      if (auto executor = lock()) {
        return executor->currentThreadInExecutor();
      }
      return false;
    }
    size_t currentContextId() const override {
      if (auto executor = lock()) {
        return executor->currentContextId();
      }
      return 0;
    }
    Context checkout() override {
      if (auto executor = lock()) {
        return executor->checkout();
      }
      return NULLCTX;
    }
    bool checkin(Func f, Context context, ScheduleOptions opts) override {
      if (auto executor = lock()) {
        return executor->checkin(std::move(f), context, opts);
      }
      return false;
    }

   private:
    WeakRef(std::shared_ptr<ControlBlock> controlBlock, ExecutorT* executor)
        : controlBlock_(std::move(controlBlock)), executor_(executor) {}

    bool keepAliveAcquire() noexcept override {
      [[maybe_unused]] auto keepAliveCount = keepAliveCount_.fetch_add(1, std::memory_order_relaxed);
      // We should never increment from 0
      assert(keepAliveCount > 0);
      return true;
    }

    void keepAliveRelease() noexcept override {
      auto keepAliveCount = keepAliveCount_.fetch_sub(1, std::memory_order_acq_rel);
      assert(keepAliveCount >= 1);

      if (keepAliveCount == 1) {
        delete this;
      }
    }

    Executor::KeepAlive<ExecutorT> lock() const {
      auto controlBlock = controlBlock_->keepAliveCount_.load(std::memory_order_relaxed);
      do {
        if (controlBlock == 0) {
          return {};
        }
      } while (!controlBlock_->keepAliveCount_.compare_exchange_weak(controlBlock, controlBlock + 1, std::memory_order_release,
                                                                     std::memory_order_relaxed));

      return makeKeepAlive<ExecutorT>(executor_);
    }

    std::atomic<size_t> keepAliveCount_{1};

    std::shared_ptr<ControlBlock> controlBlock_;
    ExecutorT* executor_;
  };

 protected:  // libuv serializes final release with closing its uv_async_t
  bool keepAliveAcquire() noexcept override {
    [[maybe_unused]] auto keepAliveCount = controlBlock_->keepAliveCount_.fetch_add(1, std::memory_order_relaxed);
    // We should never increment from 0
    assert(keepAliveCount > 0);
    return true;
  }

  void keepAliveRelease() noexcept override {
    auto keepAliveCount = controlBlock_->keepAliveCount_.fetch_sub(1, std::memory_order_acq_rel);
    assert(keepAliveCount >= 1);

    if (keepAliveCount == 1) {
      keepAliveReleaseBaton_.post();  // std::memory_order_release
    }
  }

 private:
  std::shared_ptr<ControlBlock> controlBlock_{std::make_shared<ControlBlock>()};
  detail::KeepAliveBaton keepAliveReleaseBaton_;
  KeepAlive<DefaultKeepAliveExecutor> keepAlive_{makeKeepAlive(this)};
  std::atomic<bool> keepAliveReleased_{false};  // split/idempotent owner release
};

template <typename ExecutorT>
auto getWeakRef(ExecutorT& executor) {
  static_assert(std::is_base_of<DefaultKeepAliveExecutor, ExecutorT>::value,
                "getWeakRef only works for "
                "async_simple::DefaultKeepAliveExecutor implementations.");
  return DefaultKeepAliveExecutor::getWeakRef(executor);
}

}  // namespace async_simple

#endif
