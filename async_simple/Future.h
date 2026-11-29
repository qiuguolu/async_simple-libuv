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
#ifndef ASYNC_SIMPLE_FUTURE_H
#define ASYNC_SIMPLE_FUTURE_H

#ifndef ASYNC_SIMPLE_USE_MODULES
#include <condition_variable>
#include <mutex>
#include <optional>
#include <type_traits>

#include "async_simple/Executor.h"
#include "async_simple/FutureState.h"
#include "async_simple/LocalState.h"
#include "async_simple/Traits.h"

#endif  // ASYNC_SIMPLE_USE_MODULES

namespace async_simple {

template <typename T>
class Promise;

namespace detail {

// Adapted from folly/futures/Future-inl.h, CoreCallbackState.
// Copyright (c) Meta Platforms, Inc. and affiliates. Apache-2.0.
// Guarantees that the stored functor is destructed before the stored promise
// may be fulfilled. Assumes the stored functor to be noexcept-destructible.
// async_simple adaptation: optional stores the functor/Promise instead of
// Folly's union/stolen Core pointer; Promise::setValue is its setTry
// equivalent.
template <typename T, typename F>
class CoreCallbackState {
  using DF = std::decay_t<F>;

 public:
  CoreCallbackState(Promise<T>&& promise, F&& func)
      : func_(std::in_place, static_cast<F&&>(func)), promise_(std::in_place, std::move(promise)) {
    assert(before_barrier());
  }

  CoreCallbackState(CoreCallbackState&& that) : func_(std::move(that.func_)), promise_(std::move(that.promise_)) {
    that.func_.reset();
    that.promise_.reset();
  }
  CoreCallbackState& operator=(CoreCallbackState&&) = delete;

  ~CoreCallbackState() {
    if (before_barrier()) {
      stealPromise();
    }
  }

  template <typename... Args>
  auto invoke(Args&&... args) {
    assert(before_barrier());
    return static_cast<F&&>(*func_)(static_cast<Args&&>(args)...);
  }

  template <typename... Args>
  auto tryInvoke(Args&&... args) {
    return makeTryCall([&]() { return invoke(static_cast<Args&&>(args)...); });
  }

  void setTry(Try<T>&& value) { stealPromise().setValue(std::move(value)); }
  void setException(std::exception_ptr error) { setTry(Try<T>(std::move(error))); }

  Promise<T> stealPromise() noexcept {
    assert(before_barrier());
    func_.reset();
    auto promise = std::move(*promise_);
    promise_.reset();
    return promise;
  }

 private:
  bool before_barrier() const noexcept { return promise_.has_value(); }
  std::optional<DF> func_;
  std::optional<Promise<T>> promise_;
};

template <typename T, typename F>
auto makeCoreCallbackState(Promise<T>&& promise, F&& func) {
  return CoreCallbackState<T, F>(std::move(promise), static_cast<F&&>(func));
}

// Match Folly's function-reference overload: the stored object is a pointer,
// so its invocation type must not remain a function reference.
template <typename T, typename R, typename... Args>
auto makeCoreCallbackState(Promise<T>&& promise, R (&func)(Args...)) {
  return CoreCallbackState<T, R (*)(Args...)>(std::move(promise), &func);
}

}  // namespace detail

// The well-known Future/Promise pairs mimic a producer/consumer pair.
// The Future stands for the consumer-side.
//
// Future's implementation is thread-safe so that Future and Promise
// could be able to appear in different thread.
//
// To get the value of Future synchronously, user should use `get()`
// method. It would blocking the current thread by using condition variable.
//
// To get the value of Future asynchronously, user could use `thenValue(F)`
// or `thenTry(F)`. See the separate comments for details.
//
// User shouldn't access Future after Future called `get()`, `thenValue(F)`,
// or `thenTry(F)`.
//
// User should get a Future by calling `Promise::getFuture()` instead of
// constructing a Future directly. If the user want a ready future indeed,
// he should call makeReadyFuture().
template <typename T>
class Future {
 private:
  // If T is void, the inner_value_type is Unit. It will be used by
  // `FutureState` and `LocalState`. Because `Try<void>` cannot distinguish
  // between `Nothing` state and `Value` state.
  // It maybe remove Unit after next version, and then will change the
  // `Try<void>` to distinguish between `Nothing` state and `Value` state
  using inner_value_type = std::conditional_t<std::is_void_v<T>, Unit, T>;

 public:
  using value_type = T;

  Future(FutureState<inner_value_type>* fs) : _sharedState(fs) {
    if (_sharedState) {
      _sharedState->attachOne();
    }
  }
  Future(Try<inner_value_type>&& t) : _sharedState(nullptr), _localState(std::move(t)) {}

  ~Future() {
    if (_sharedState) {
      _sharedState->detachOne();
    }
  }

  Future(const Future&) = delete;
  Future& operator=(const Future&) = delete;

  Future(Future&& other) : _sharedState(other._sharedState), _localState(std::move(other._localState)) {
    other._sharedState = nullptr;
  }

  Future& operator=(Future&& other) {
    if (this != &other) {
      // Release overwritten state now, rather than parking its binding
      // in a moved-from Future until that unrelated object is destroyed.
      Future previous(std::move(*this));
      _sharedState = std::exchange(other._sharedState, nullptr);
      _localState = std::move(other._localState);
    }
    return *this;
  }

  auto coAwait(Executor*) && noexcept { return std::move(*this); }

 public:
  bool valid() const { return _sharedState != nullptr || _localState.hasResult(); }

  bool hasResult() const { return _localState.hasResult() || _sharedState->hasResult(); }

  std::add_rvalue_reference_t<T> value() && {
    if constexpr (std::is_void_v<T>) {
      return result().value();
    } else {
      return std::move(result().value());
    }
  }
  std::add_lvalue_reference_t<T> value() & { return result().value(); }
  const std::add_lvalue_reference_t<T> value() const& { return result().value(); }

  Try<T>&& result() &&
    requires(!std::is_void_v<T>)
  {
    return std::move(getTry(*this));
  }
  Try<T>& result() &
    requires(!std::is_void_v<T>)
  {
    return getTry(*this);
  }
  const Try<T>& result() const&
    requires(!std::is_void_v<T>)
  {
    return getTry(*this);
  }

  Try<void> result() &&
    requires(std::is_void_v<T>)
  {
    return getTry(*this);
  }
  Try<void> result() &
    requires(std::is_void_v<T>)
  {
    return getTry(*this);
  }
  Try<void> result() const&
    requires(std::is_void_v<T>)
  {
    return getTry(*this);
  }

  // get is only allowed on rvalue, aka, Future is not valid after get
  // invoked.
  //
  // Get value blocked thread when the future doesn't have a value.
  // If future in uthread context, use await(future) to get value without
  // thread blocked.
  T get() && {
    wait();
    return (std::move(*this)).value();
  }
  // Implementation for get() to wait synchronously.
  void wait() {
    logicAssert(valid(), "Future is broken");

    // wait in the same executor may cause deadlock
    const bool ready = hasResult();
    if (!ready) {
      assert(!currentThreadInExecutor());
    }

    // Folly's waitImpl first rebinds to InlineExecutor, including ready
    // Futures. nullptr is async_simple's inline binding: waiting consumes
    // the old scheduling relationship instead of pinning that executor.
    setExecutor(nullptr);
    if (ready) {
      return;
    }

    // The state is a shared state
    Promise<T> promise;
    auto future = promise.getFuture();
    std::mutex mtx;
    std::condition_variable cv;
    std::atomic<bool> done{false};
    _sharedState->setContinuation([&mtx, &cv, &done, p = std::move(promise)](Try<T>&& t) mutable {
      std::unique_lock<std::mutex> lock(mtx);
      p.setValue(std::move(t));
      done.store(true, std::memory_order_relaxed);
      cv.notify_one();
    });
    std::unique_lock<std::mutex> lock(mtx);
    cv.wait(lock, [&done]() { return done.load(std::memory_order_relaxed); });
    *this = std::move(future);
    assert(_sharedState->hasResult());
  }

  // Set the executor for the future. This only works for rvalue.
  // So the original future shouldn't be accessed after setting
  // an executor. The user should use the returned future instead.
  Future<T> via(Executor::KeepAlive<> executor) && {
    setExecutor(std::move(executor));
    Future<T> ret(std::move(*this));
    return ret;
  }

  // thenTry() is only allowed on rvalues, do not access a future after
  // thenTry() called. F is a callback function which takes Try<T>&& as
  // parameter.
  //
  template <typename F, typename R = TryCallableResult<T, F>>
  Future<typename R::ReturnsFuture::Inner> thenTry(F&& f) && {
    return thenImpl<F, R>(std::forward<F>(f));
  }

  // Similar to thenTry, but F takes a T&&. If exception throws, F will not be
  // called.
  template <typename F, typename R = ValueCallableResult<T, F>>
  Future<typename R::ReturnsFuture::Inner> thenValue(F&& f) && {
    using Callable = std::conditional_t<std::is_function_v<std::remove_reference_t<F>>, std::decay_t<F>, F>;
    auto lambda = [func = std::forward<F>(f)](Try<T>&& t) mutable {
      if constexpr (std::is_void_v<T>) {
        t.value();
        return static_cast<Callable&&>(func)();
      } else {
        return static_cast<Callable&&>(func)(std::move(t).value());
      };
    };
    using Func = decltype(lambda);
    return thenImpl<Func, TryCallableResult<T, Func>>(std::move(lambda));
  }

  template <typename F, typename R = std::conditional_t<std::is_invocable_v<F, T>, ValueCallableResult<T, F>, TryCallableResult<T, F>>>
  Future<typename R::ReturnsFuture::Inner> then(F&& f) && {
    if constexpr (std::is_invocable_v<F, T>) {
      return std::move(*this).thenValue(std::forward<F>(f));
    } else {
      return std::move(*this).thenTry(std::forward<F>(f));
    }
  }

 public:
  // This section is public because they may invoked by other type of Future.
  // They are not suppose to be public.
  // FIXME: mark the section as private.
  void setExecutor(Executor::KeepAlive<> ex) {
    if (_sharedState) {
      _sharedState->setExecutor(std::move(ex));
    } else {
      _localState.setExecutor(std::move(ex));
    }
  }

  Executor* getExecutor() const {
    if (_sharedState) {
      return _sharedState->getExecutor();
    } else {
      return _localState.getExecutor();
    }
  }

  Executor::KeepAlive<> getExecutorKeepAlive() const {
    return _sharedState ? _sharedState->getExecutorKeepAlive() : _localState.getExecutorKeepAlive();
  }

  template <typename F>
  void setContinuation(F&& func) {
    assert(valid());
    if (!_sharedState && _localState.getExecutor()) {
      promoteLocalState();
    }
    if (_sharedState) {
      _sharedState->setContinuation(std::forward<F>(func));
    } else {
      _localState.setContinuation(std::forward<F>(func));
    }
  }

  template <typename F>
  void setContinuationWithExecutor(F&& func) {
    assert(valid());
    if (!_sharedState && _localState.getExecutor()) {
      promoteLocalState();
    }
    if (_sharedState) {
      _sharedState->setContinuationWithExecutor(std::forward<F>(func));
    } else {
      // Detach inline storage before user code can destroy this Future.
      auto value = std::move(_localState.getTry());
      std::forward<F>(func)(Executor::KeepAlive<>{}, std::move(value));
    }
  }

  bool currentThreadInExecutor() const {
    assert(valid());
    if (_sharedState) {
      return _sharedState->currentThreadInExecutor();
    } else {
      return _localState.currentThreadInExecutor();
    }
  }

  bool TEST_hasLocalState() const { return _localState.hasResult(); }

 private:
  void promoteLocalState() {
    // A bound ready Future must use the same scheduling/error path as a
    // pending Future, including when its weak executor has expired.
    Promise<T> promise;
    auto shared = promise.getFuture();
    shared.setExecutor(_localState.getExecutorKeepAlive());
    promise.setValue(std::move(_localState.getTry()));
    *this = std::move(shared);
  }

  template <typename Clazz>
  static decltype(auto) getTry(Clazz& self) {
    logicAssert(self.valid(), "Future is broken");
    logicAssert(self._localState.hasResult() || self._sharedState->hasResult(), "Future is not ready");
    if (self._sharedState) {
      return self._sharedState->getTry();
    } else {
      return self._localState.getTry();
    }
  }

  // continuation returns a future
  template <typename F, typename R>
  Future<typename R::ReturnsFuture::Inner> thenImpl(F&& func) {
    logicAssert(valid(), "Future is broken");
    using T2 = typename R::ReturnsFuture::Inner;
    using Callable = std::conditional_t<std::is_function_v<std::remove_reference_t<F>>, std::decay_t<F>, F>;

    if (!_sharedState && _localState.getExecutor()) {
      promoteLocalState();
    }

    if (!_sharedState) {
      // Inline storage cannot be kept alive with a Core reference. Move
      // the result out before invoking a callback that may destroy us.
      auto executor = _localState.getExecutorKeepAlive();
      auto value = std::move(_localState.getTry());
      // Consume the caller's temporary functor too, so its captures do
      // not survive until the end of an entire chained full-expression.
      std::optional<std::decay_t<F>> function(std::in_place, std::forward<F>(func));
      if constexpr (R::ReturnsFuture::value) {
        try {
          auto newFuture = static_cast<Callable&&>(*function)(std::move(value));
          function.reset();
          if (!newFuture.getExecutor()) {
            newFuture.setExecutor(executor.copy());
          }
          return newFuture;
        } catch (...) {
          function.reset();
          Future<T2> failed{Try<T2>(std::current_exception())};
          failed.setExecutor(std::move(executor));
          return failed;
        }
      } else {
        auto result = makeTryCall(static_cast<Callable&&>(*function), std::move(value));
        function.reset();
        Future<T2> newFuture(std::move(result));
        newFuture.setExecutor(std::move(executor));
        return newFuture;
      }
    }

    Promise<T2> promise;
    auto newFuture = promise.getFuture();
    newFuture.setExecutor(_sharedState->getExecutorKeepAlive());
    _sharedState->setContinuationWithExecutor([state = detail::makeCoreCallbackState(std::move(promise), std::forward<F>(func))](
                                                  Executor::KeepAlive<>&& executor, Try<T>&& t) mutable {
      if (!R::isTry && t.hasError()) {
        state.setException(t.getException());
      } else {
        if constexpr (R::ReturnsFuture::value) {
          auto nested = state.tryInvoke(std::move(t));
          if (nested.hasError()) {
            state.setException(nested.getException());
          } else {
            auto statePromise = state.stealPromise();
            auto f2 = std::move(nested).value();
            // Unlike Folly's distinct Future/SemiFuture API,
            // async_simple accepts unbound returned Futures.
            if (!f2.getExecutor()) {
              f2.setExecutor(executor.copy());
            }
            f2.setContinuationWithExecutor(
                [pm = std::move(statePromise)](Executor::KeepAlive<>&&, Try<T2>&& t2) mutable { pm.setValue(std::move(t2)); });
          }
        } else {
          auto result = state.tryInvoke(std::move(t));
          state.setTry(std::move(result));
        }
      }
    });
    return newFuture;
  }

 private:
  FutureState<inner_value_type>* _sharedState;

  // Ready-Future does not have a Promise, an inline state is faster.
  LocalState<inner_value_type> _localState;

 private:
  template <typename Iter>
  friend Future<std::vector<Try<typename std::iterator_traits<Iter>::value_type::value_type>>> collectAll(Iter begin, Iter end);
};

// Make a ready Future
template <typename T>
Future<T> makeReadyFuture(T&& v) {
  return Future<T>(Try<T>(std::forward<T>(v)));
}
template <typename T>
Future<T> makeReadyFuture(Try<T>&& t) {
  return Future<T>(std::move(t));
}
template <typename T>
Future<T> makeReadyFuture(std::exception_ptr ex) {
  return Future<T>(Try<T>(ex));
}
inline Future<void> makeReadyFuture() { return Future<void>(Try<Unit>(Unit())); }

}  // namespace async_simple

#endif  // ASYNC_SIMPLE_FUTURE_H
