/*
 * Local standard-library adapter for the KeepAlive port.
 * Licensed under the Apache License, Version 2.0.
 */
#ifndef ASYNC_SIMPLE_DETAIL_KEEPALIVEBATON_H
#define ASYNC_SIMPLE_DETAIL_KEEPALIVEBATON_H

#ifndef ASYNC_SIMPLE_USE_MODULES
#include <condition_variable>
#include <memory>
#include <mutex>
#endif  // ASYNC_SIMPLE_USE_MODULES

namespace async_simple::detail {

// Minimal posted-event adapter for the post/wait/reset subset of folly::Baton.
// post() retains its own State before publishing posted. A waiting owner may
// destroy the Baton immediately after wait() returns: post() performs no later
// access to the Baton object, only to that locally retained State.
class KeepAliveBaton {
  struct State {
    std::mutex mutex;
    std::condition_variable changed;
    bool posted = false;
  };

 public:
  void post() noexcept {
    auto state = state_;
    {
      std::lock_guard lock(state->mutex);
      state->posted = true;
    }
    state->changed.notify_all();
  }

  void wait() {
    auto state = state_;
    std::unique_lock lock(state->mutex);
    state->changed.wait(lock, [&state] { return state->posted; });
  }

  // As with folly::Baton, the lifecycle owner serializes reset with reuse.
  void reset() {
    auto state = state_;
    std::lock_guard lock(state->mutex);
    state->posted = false;
  }

 private:
  std::shared_ptr<State> state_ = std::make_shared<State>();
};

}  // namespace async_simple::detail
#endif
