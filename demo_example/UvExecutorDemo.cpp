#include <array>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <exception>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>

#include "async_simple/Promise.h"
#include "async_simple/coro/FutureAwaiter.h"
#include "async_simple/coro/Sleep.h"
#include "async_simple/executors/UvExecutor.h"

using namespace std::chrono_literals;
using async_simple::executors::UvExecutor;

namespace {

void require(bool condition, const char* message) {
  if (!condition) {
    throw std::runtime_error(message);
  }
}

void checkUv(int status, const char* operation) {
  if (status < 0) {
    throw std::runtime_error(std::string(operation) + ": " + uv_strerror(status));
  }
}

template <typename T>
T await(std::future<T>& result) {
  if (result.wait_for(6s) != std::future_status::ready) {
    throw std::runtime_error("demo did not complete within 6 seconds");
  }
  return result.get();
}

// Also bounds failures in shutdown itself, where a normal future timeout alone
// would not protect against a blocked destructor/join.
class DeadlineGuard {
 public:
  DeadlineGuard()
      : thread_([this] {
          std::unique_lock lock(mutex_);
          if (!cv_.wait_for(lock, 15s, [this] { return done_; })) {
            std::cerr << "FAIL: overall demo timeout\n";
            std::_Exit(2);
          }
        }) {}
  ~DeadlineGuard() {
    {
      std::lock_guard lock(mutex_);
      done_ = true;
    }
    cv_.notify_one();
    thread_.join();
  }

 private:
  std::mutex mutex_;
  std::condition_variable cv_;
  bool done_ = false;
  std::thread thread_;
};

void demoFuture(UvExecutor& executor) {
  async_simple::Promise<int> producer;
  auto completed = std::make_shared<std::promise<int>>();
  auto result = completed->get_future();
  // via() itself now retains the executor through the pending Future and
  // chain.
  auto chain = producer.getFuture().via(&executor).thenValue([&executor](int value) {
    require(executor.currentThreadInExecutor(), "Future continuation left the loop thread");
    return value * 2;
  });
  auto observed = std::move(chain).thenTry([completed](async_simple::Try<int>&& value) {
    try {
      completed->set_value(value.value());
    } catch (...) {
      completed->set_exception(std::current_exception());
    }
  });
  std::thread worker([producer = std::move(producer)]() mutable { producer.setValue(21); });
  worker.join();
  require(await(result) == 42, "Future produced an incorrect value");
  std::cout << "PASS Promise/Future: external producer -> loop continuation\n";
}

async_simple::coro::Lazy<int> coroutineTask(UvExecutor& executor, async_simple::Future<int> input,
                                            std::shared_ptr<std::promise<void>> started) {
  require(executor.currentThreadInExecutor(), "Lazy started off-loop");
  started->set_value();
  int value = co_await std::move(input);
  require(executor.currentThreadInExecutor(), "Future resumed Lazy off-loop");
  co_await async_simple::coro::sleep(20ms);
  require(executor.currentThreadInExecutor(), "timer resumed Lazy off-loop");
  co_await async_simple::coro::Yield{};
  require(executor.currentThreadInExecutor(), "Yield resumed Lazy off-loop");
  co_return value + 1;
}

void demoCoroutine(UvExecutor& executor) {
  async_simple::Promise<int> producer;
  auto started = std::make_shared<std::promise<void>>();
  auto running = started->get_future();
  auto completed = std::make_shared<std::promise<int>>();
  auto result = completed->get_future();
  auto observed =
      executor.spawn(coroutineTask(executor, producer.getFuture(), started)).thenTry([completed](async_simple::Try<int>&& value) {
        try {
          completed->set_value(value.value());
        } catch (...) {
          completed->set_exception(std::current_exception());
        }
      });
  await(running);
  std::thread worker([producer = std::move(producer)]() mutable { producer.setValue(41); });
  worker.join();
  require(await(result) == 42, "Lazy produced an incorrect value");
  std::cout << "PASS coroutine: Future + libuv timer + Yield, all on loop\n";
}

// Demonstration-only session owner. Handles are embedded at stable addresses;
// self_ keeps them alive until every close callback AND request callback ran.
class Session : public std::enable_shared_from_this<Session> {
 public:
  explicit Session(UvExecutor& executor) : keepAlive_(async_simple::getKeepAliveToken(executor)) {}
  virtual ~Session() = default;
  std::future<void> result() { return completion_.get_future(); }
  virtual void start(uv_loop_t& loop) = 0;

 protected:
  void retain() { self_ = shared_from_this(); }
  void add(uv_handle_t* handle) {
    handle->data = this;
    handles_[handleCount_++] = handle;
    ++openHandles_;
  }
  void armTimeout(uv_loop_t& loop) {
    checkUv(uv_timer_init(&loop, &timeout_), "uv_timer_init");
    add(reinterpret_cast<uv_handle_t*>(&timeout_));
    checkUv(uv_timer_start(
                &timeout_,
                [](uv_timer_t* timer) {
      auto* self = static_cast<Session*>(timer->data);
      self->fail("network operation timed out");
                },
                3000, 0),
            "uv_timer_start");
  }
  void beginRequest() { ++requests_; }
  void endRequest() {
    --requests_;
    completeIfReady();
  }
  bool closing() const { return closing_; }
  void fail(const char* message) { finish(std::make_exception_ptr(std::runtime_error(message))); }
  void finish(std::exception_ptr error = {}) {
    if (closing_) {
      return;
    }
    closing_ = true;
    error_ = error;
    for (std::size_t i = 0; i < handleCount_; ++i) {
      uv_close(handles_[i], [](uv_handle_t* handle) {
        auto* self = static_cast<Session*>(handle->data);
        --self->openHandles_;
        self->completeIfReady();
      });
    }
    completeIfReady();
  }
  template <typename Function>
  void guarded(Function&& function) noexcept {
    try {
      function();
    } catch (...) {
      finish(std::current_exception());
    }
  }
  static void allocate(uv_handle_t*, std::size_t suggested, uv_buf_t* buffer) {
    buffer->base = static_cast<char*>(std::malloc(suggested));
    buffer->len = buffer->base ? suggested : 0;
  }
  template <typename Derived, typename Handle>
  static Derived* owner(Handle* handle) {
    return static_cast<Derived*>(static_cast<Session*>(handle->data));
  }

 private:
  void completeIfReady() {
    if (!closing_ || openHandles_ != 0 || requests_ != 0 || completed_) {
      return;
    }
    completed_ = true;
    auto retained = std::move(self_);
    if (error_) {
      completion_.set_exception(error_);
    } else {
      completion_.set_value();
    }
  }
  async_simple::Executor::KeepAlive<> keepAlive_;
  std::shared_ptr<Session> self_;
  std::promise<void> completion_;
  std::array<uv_handle_t*, 4> handles_{};
  std::size_t handleCount_ = 0;
  int openHandles_ = 0;
  int requests_ = 0;
  bool closing_ = false;
  bool completed_ = false;
  std::exception_ptr error_;
  uv_timer_t timeout_{};
};

class TcpEcho final : public Session {
 public:
  using Session::Session;
  void start(uv_loop_t& loop) override {
    retain();
    guarded([&] {
      armTimeout(loop);
      checkUv(uv_tcp_init(&loop, &listener_), "uv_tcp_init listener");
      add(reinterpret_cast<uv_handle_t*>(&listener_));
      sockaddr_in address{};
      checkUv(uv_ip4_addr("127.0.0.1", 0, &address), "uv_ip4_addr");
      checkUv(uv_tcp_bind(&listener_, reinterpret_cast<sockaddr*>(&address), 0), "uv_tcp_bind");
      checkUv(uv_listen(reinterpret_cast<uv_stream_t*>(&listener_), 8, accepted), "uv_listen");
      int length = sizeof(address);
      checkUv(uv_tcp_getsockname(&listener_, reinterpret_cast<sockaddr*>(&address), &length), "uv_tcp_getsockname");
      checkUv(uv_tcp_init(&loop, &client_), "uv_tcp_init client");
      add(reinterpret_cast<uv_handle_t*>(&client_));
      connect_.data = this;
      beginRequest();
      int status = uv_tcp_connect(&connect_, &client_, reinterpret_cast<sockaddr*>(&address), connected);
      if (status < 0) {
        endRequest();
        checkUv(status, "uv_tcp_connect");
      }
    });
  }

 private:
  static void accepted(uv_stream_t* listener, int status) {
    auto* self = owner<TcpEcho>(listener);
    if (self->closing()) {
      return;
    }
    self->guarded([&] {
      checkUv(status, "TCP accept notification");
      require(!self->accepted_, "unexpected extra TCP connection");
      self->accepted_ = true;
      checkUv(uv_tcp_init(listener->loop, &self->peer_), "uv_tcp_init peer");
      self->add(reinterpret_cast<uv_handle_t*>(&self->peer_));
      checkUv(uv_accept(listener, reinterpret_cast<uv_stream_t*>(&self->peer_)), "uv_accept");
      checkUv(uv_read_start(reinterpret_cast<uv_stream_t*>(&self->peer_), allocate, readServer), "TCP server read start");
    });
  }
  static void connected(uv_connect_t* request, int status) {
    auto* self = static_cast<TcpEcho*>(request->data);
    self->guarded([&] {
      if (!self->closing()) {
        checkUv(status, "TCP connect completion");
        checkUv(uv_read_start(reinterpret_cast<uv_stream_t*>(&self->client_), allocate, readClient), "TCP client read start");
        self->write(self->client_, self->outgoing_, self->clientWrite_);
      }
    });
    self->endRequest();
  }
  void write(uv_tcp_t& stream, std::string& bytes, uv_write_t& request) {
    request.data = this;
    uv_buf_t buffer = uv_buf_init(bytes.data(), static_cast<unsigned>(bytes.size()));
    beginRequest();
    int status = uv_write(&request, reinterpret_cast<uv_stream_t*>(&stream), &buffer, 1, [](uv_write_t* request, int status) {
      auto* self = static_cast<TcpEcho*>(request->data);
      if (!self->closing() && status < 0) {
        self->guarded([&] { checkUv(status, "TCP write completion"); });
      }
      self->endRequest();
    });
    if (status < 0) {
      endRequest();
      checkUv(status, "uv_write");
    }
  }
  static void readServer(uv_stream_t* stream, ssize_t count, const uv_buf_t* buffer) { read(stream, count, buffer, true); }
  static void readClient(uv_stream_t* stream, ssize_t count, const uv_buf_t* buffer) { read(stream, count, buffer, false); }
  static void read(uv_stream_t* stream, ssize_t count, const uv_buf_t* buffer, bool server) {
    auto* self = owner<TcpEcho>(stream);
    // Release the libuv allocation even if string append throws.
    std::unique_ptr<char, decltype(&std::free)> allocation(buffer->base, std::free);
    if (self->closing()) {
      return;
    }
    self->guarded([&] {
      if (count < 0) {
        checkUv(static_cast<int>(count), "TCP read");
      }
      if (count == 0) {
        return;
      }
      auto& received = server ? self->serverInput_ : self->clientInput_;
      received.append(buffer->base, static_cast<std::size_t>(count));
      require(received.size() <= self->outgoing_.size(), "TCP oversized echo");
      if (received.size() != self->outgoing_.size()) {
        return;
      }
      require(received == self->outgoing_, "TCP echo content mismatch");
      checkUv(uv_read_stop(stream), "uv_read_stop");
      if (server) {
        self->write(self->peer_, received, self->serverWrite_);
      } else {
        self->finish();
      }
    });
  }
  uv_tcp_t listener_{}, client_{}, peer_{};
  uv_connect_t connect_{};
  uv_write_t clientWrite_{}, serverWrite_{};
  bool accepted_ = false;
  std::string outgoing_ = "hello over a real libuv TCP socket";
  std::string serverInput_, clientInput_;
};

class UdpEcho final : public Session {
 public:
  using Session::Session;
  void start(uv_loop_t& loop) override {
    retain();
    guarded([&] {
      armTimeout(loop);
      checkUv(uv_udp_init(&loop, &server_), "uv_udp_init server");
      add(reinterpret_cast<uv_handle_t*>(&server_));
      checkUv(uv_udp_init(&loop, &client_), "uv_udp_init client");
      add(reinterpret_cast<uv_handle_t*>(&client_));
      sockaddr_in address{};
      checkUv(uv_ip4_addr("127.0.0.1", 0, &address), "uv_ip4_addr");
      checkUv(uv_udp_bind(&server_, reinterpret_cast<sockaddr*>(&address), 0), "uv_udp_bind server");
      checkUv(uv_udp_bind(&client_, reinterpret_cast<sockaddr*>(&address), 0), "uv_udp_bind client");
      checkUv(uv_udp_recv_start(&server_, allocate, receiveServer), "UDP server receive start");
      checkUv(uv_udp_recv_start(&client_, allocate, receiveClient), "UDP client receive start");
      int length = sizeof(serverAddress_);
      checkUv(uv_udp_getsockname(&server_, reinterpret_cast<sockaddr*>(&serverAddress_), &length), "uv_udp_getsockname");
      send(client_, outgoing_, serverAddress_, clientSend_);
    });
  }

 private:
  void send(uv_udp_t& socket, std::string& bytes, const sockaddr_in& destination, uv_udp_send_t& request) {
    request.data = this;
    uv_buf_t buffer = uv_buf_init(bytes.data(), static_cast<unsigned>(bytes.size()));
    beginRequest();
    int status = uv_udp_send(&request, &socket, &buffer, 1, reinterpret_cast<const sockaddr*>(&destination),
                             [](uv_udp_send_t* request, int status) {
                               auto* self = static_cast<UdpEcho*>(request->data);
                               if (!self->closing() && status < 0) {
                                 self->guarded([&] { checkUv(status, "UDP send completion"); });
                               }
                               self->endRequest();
                             });
    if (status < 0) {
      endRequest();
      checkUv(status, "uv_udp_send");
    }
  }
  static void receiveServer(uv_udp_t* socket, ssize_t count, const uv_buf_t* buffer, const sockaddr* sender, unsigned flags) {
    receive(socket, count, buffer, sender, flags, true);
  }
  static void receiveClient(uv_udp_t* socket, ssize_t count, const uv_buf_t* buffer, const sockaddr* sender, unsigned flags) {
    receive(socket, count, buffer, sender, flags, false);
  }
  static void receive(uv_udp_t* socket, ssize_t count, const uv_buf_t* buffer, const sockaddr* sender, unsigned flags, bool server) {
    auto* self = owner<UdpEcho>(socket);
    std::unique_ptr<char, decltype(&std::free)> allocation(buffer->base, std::free);
    if (self->closing()) {
      return;
    }
    self->guarded([&] {
      if (count < 0) {
        checkUv(static_cast<int>(count), "UDP receive");
      }
      if (!sender) {
        return;  // libuv may report no datagram with nread == 0.
      }
      require(!(flags & UV_UDP_PARTIAL), "UDP datagram was truncated");
      std::string received(buffer->base, static_cast<std::size_t>(count));
      require(received == self->outgoing_, "UDP echo content mismatch");
      checkUv(uv_udp_recv_stop(socket), "uv_udp_recv_stop");
      if (server) {
        require(sender->sa_family == AF_INET, "unexpected UDP address family");
        self->echo_ = std::move(received);
        self->clientAddress_ = *reinterpret_cast<const sockaddr_in*>(sender);
        self->send(self->server_, self->echo_, self->clientAddress_, self->serverSend_);
      } else {
        self->finish();
      }
    });
  }
  uv_udp_t server_{}, client_{};
  uv_udp_send_t clientSend_{}, serverSend_{};
  sockaddr_in serverAddress_{}, clientAddress_{};
  std::string outgoing_ = "hello over a real libuv UDP socket";
  std::string echo_;
};

template <typename NetworkSession>
void demoNetwork(UvExecutor& executor, const char* name) {
  auto session = std::make_shared<NetworkSession>(executor);
  auto result = session->result();
  require(executor.post([session, &executor] {
    // The raw loop is intentionally obtained only on its owning thread.
    auto* loop = executor.getLoop();
    session->start(*loop);
  }),
          "executor rejected network setup");
  await(result);
  std::cout << "PASS " << name << ": 127.0.0.1 ephemeral-port echo + handle cleanup\n";
}

}  // namespace

int main() {
  DeadlineGuard deadline;
  try {
    auto executorOwner = UvExecutor::create();
    require(static_cast<bool>(executorOwner), "failed to create UvExecutor");
    auto& executor = *executorOwner;
    demoFuture(executor);
    demoCoroutine(executor);
    demoNetwork<TcpEcho>(executor, "TCP");
    demoNetwork<UdpEcho>(executor, "UDP");
    executor.stop();
    executor.join();
    std::cout << "PASS shutdown: all callbacks drained and loop closed\n";
    return 0;
  } catch (const std::exception& error) {
    std::cerr << "FAIL: " << error.what() << '\n';
    return 1;
  }
}
