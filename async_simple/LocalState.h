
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
#ifndef ASYNC_SIMPLE_LOCALSTATE_H
#define ASYNC_SIMPLE_LOCALSTATE_H

#ifndef ASYNC_SIMPLE_USE_MODULES
#include <functional>
#include <utility>

#include "async_simple/Executor.h"
#include "async_simple/Try.h"

#endif  // ASYNC_SIMPLE_USE_MODULES

namespace async_simple {

// A component of Future/Promise. LocalState is owned by
// Future only. LocalState should be valid after
// Future and Promise disconnects.
//
// Users should never use LocalState directly.
template <typename T>
class LocalState {
 private:
  using Continuation = std::function<void(Try<T>&& value)>;

 public:
  LocalState() : _executor(nullptr) {}
  LocalState(T&& v) : _executor(nullptr), _try_value(std::forward<T>(v)) {}
  LocalState(Try<T>&& t) : _executor(nullptr), _try_value(std::move(t)) {}

  ~LocalState() {}

  LocalState(const LocalState&) = delete;
  LocalState& operator=(const LocalState&) = delete;

  LocalState(LocalState&& other) : _executor(nullptr), _try_value(std::move(other._try_value)) {
    _executor = std::move(other._executor);
    other._try_value = Try<T>{};
  }
  LocalState& operator=(LocalState&& other) {
    if (this != &other) {
      // Keep the previous binding alive while destroying its result.
      auto previousExecutor = std::move(_executor);
      try {
        _try_value = std::move(other._try_value);
      } catch (...) {
        _executor = std::move(previousExecutor);
        throw;
      }
      _executor = std::move(other._executor);
      other._try_value = Try<T>{};
    }
    return *this;
  }

 public:
  bool hasResult() const noexcept { return _try_value.available(); }

 public:
  Try<T>& getTry() noexcept { return _try_value; }
  const Try<T>& getTry() const noexcept { return _try_value; }

  void setExecutor(Executor::KeepAlive<> ex) { _executor = std::move(ex); }

  Executor* getExecutor() const { return _executor.get(); }
  Executor::KeepAlive<> getExecutorKeepAlive() const { return _executor.copy(); }

  bool currentThreadInExecutor() const {
    if (!_executor) {
      return false;
    }
    return _executor->currentThreadInExecutor();
  }

  template <typename F>
  void setContinuation(F&& f) {
    assert(_try_value.available());
    // The callback is allowed to destroy its owning Future/LocalState.
    auto executor = _executor.copy();
    auto value = std::move(_try_value);
    std::forward<F>(f)(std::move(value));
  }

 private:
  Executor::KeepAlive<> _executor;
  Try<T> _try_value;
};
}  // namespace async_simple

#endif
