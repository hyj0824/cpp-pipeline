// queue_bench.cpp —— 队列成本基准（README 里那几张表的出处）
//
// 测的是最坏场景：生产者/消费者各占一个物理核，队列在"满/空"之间来回交接。
//   * utils 队列：无锁 SPSC + 有界自旋 + 退避超时阻塞
//   * 纯自旋参考：只自旋不阻塞，代表这台机器的理论上限
//   * 互斥量参考：最初版本的实现（互斥量 + 条件变量），用于对比
// 编译后建议用 taskset 限定到两个物理核（避开 SMT 兄弟核），例如：
//   taskset -c 2,4 ./queue_bench
#include <utils/pipeline/channel.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <mutex>
#include <optional>
#include <thread>
#include <vector>

using Clock = std::chrono::steady_clock;

namespace {

void cpu_relax() { __builtin_ia32_pause(); }

// utils 队列适配（统一 push/pop/close 接口）
template <class T, std::size_t N>
struct UtilsQueue {
  using value_type = T;
  utils::pipeline::Channel<T> channel{N};
  bool push(T value) { return channel.push(std::move(value)); }
  std::optional<T> pop() { return channel.pop(); }
  void close() { channel.close(); }
};

// 纯自旋 SPSC：只作为"上限参考"，不提供阻塞能力
template <class T, std::size_t N>
struct SpinOnlyQueue {
  using value_type = T;
  std::vector<T> buf_ = std::vector<T>(N);
  alignas(64) std::atomic<std::size_t> head_{0};
  alignas(64) std::atomic<std::size_t> tail_{0};
  alignas(64) std::atomic<bool> closed_{false};
  std::size_t head_cache_ = 0;

  bool push(T value) {
    const std::size_t t = tail_.load(std::memory_order_relaxed);
    if (t - head_cache_ == N) {
      do {
        head_cache_ = head_.load(std::memory_order_acquire);
      } while (t - head_cache_ == N);
    }
    buf_[t & (N - 1)] = std::move(value);
    tail_.store(t + 1, std::memory_order_release);
    return true;
  }
  std::optional<T> pop() {
    const std::size_t h = head_.load(std::memory_order_relaxed);
    while (h == tail_.load(std::memory_order_acquire)) {
      if (closed_.load(std::memory_order_relaxed)) return std::nullopt;
      cpu_relax();
    }
    std::optional<T> value = std::move(buf_[h & (N - 1)]);
    head_.store(h + 1, std::memory_order_release);
    return value;
  }
  void close() { closed_.store(true, std::memory_order_release); }
};

// 互斥量 + 条件变量参考实现（README 对比用）
template <class T, std::size_t N>
struct MutexQueue {
  using value_type = T;
  std::vector<std::optional<T>> buf_ = std::vector<std::optional<T>>(N);
  std::mutex m_;
  std::condition_variable not_full_;
  std::condition_variable not_empty_;
  std::size_t head_ = 0;
  std::size_t tail_ = 0;
  std::size_t size_ = 0;
  bool closed_ = false;

  bool push(T value) {
    std::unique_lock lock(m_);
    if (closed_) return false;
    if (size_ == N) {
      not_full_.wait(lock, [this] { return closed_ || size_ < N; });
      if (closed_) return false;
    }
    buf_[tail_].emplace(std::move(value));
    tail_ = (tail_ + 1) % N;
    ++size_;
    lock.unlock();
    not_empty_.notify_one();
    return true;
  }
  std::optional<T> pop() {
    std::unique_lock lock(m_);
    if (size_ == 0) {
      if (closed_) return std::nullopt;
      not_empty_.wait(lock, [this] { return closed_ || size_ > 0; });
      if (size_ == 0) return std::nullopt;
    }
    std::optional<T> value = std::move(buf_[head_]);
    buf_[head_].reset();
    head_ = (head_ + 1) % N;
    --size_;
    lock.unlock();
    not_full_.notify_one();
    return value;
  }
  void close() {
    {
      std::lock_guard lock(m_);
      closed_ = true;
    }
    not_full_.notify_all();
    not_empty_.notify_all();
  }
};

template <class Q>
void bench(const char* label, std::size_t messages, std::size_t per_message) {
  Q queue;
  std::atomic<bool> go{false};
  std::atomic<std::uint64_t> checksum{0};

  std::thread producer([&] {
    while (!go.load(std::memory_order_acquire)) cpu_relax();
    for (std::size_t i = 0; i < messages; ++i) {
      typename Q::value_type value(per_message);
      if (!queue.push(std::move(value))) break;
    }
    queue.close();
  });
  std::thread consumer([&] {
    while (!go.load(std::memory_order_acquire)) cpu_relax();
    std::uint64_t items = 0;
    while (auto value = queue.pop()) items += 1;
    checksum.store(items, std::memory_order_relaxed);
    queue.close();  // 保证 SpinOnlyQueue 的消费者也能退出
  });

  const auto t0 = Clock::now();
  go.store(true, std::memory_order_release);
  producer.join();
  consumer.join();
  const double ms = std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
  const double items = static_cast<double>(messages) * static_cast<double>(per_message);
  std::printf("%-40s %8.1f ms  %9.2f M msg/s  %8.2f ns/msg  %6.2f ns/item\n", label, ms,
              static_cast<double>(messages) / ms / 1000.0, ms * 1e6 / static_cast<double>(messages),
              ms * 1e6 / items);
}

}  // namespace

int main() {
  constexpr std::size_t kMessages = 1u << 20;
  std::printf("messages=%zu, 生产者/消费者各占一核（建议 taskset -c 2,4 运行）\n\n", kMessages);

  bench<UtilsQueue<int, 1024>>("utils Channel   cap=1024  int", kMessages, 1);
  bench<SpinOnlyQueue<int, 1024>>("reference spin   cap=1024  int", kMessages, 1);
  bench<MutexQueue<int, 1024>>("reference mutex  cap=1024  int", kMessages, 1);
  std::printf("\n");
  bench<UtilsQueue<int, 8>>("utils Channel   cap=8     int", kMessages, 1);
  bench<SpinOnlyQueue<int, 8>>("reference spin   cap=8     int", kMessages, 1);
  bench<MutexQueue<int, 8>>("reference mutex  cap=8     int", 1u << 15, 1);
  std::printf("\n");
  bench<UtilsQueue<std::vector<int>, 64>>("utils Channel   cap=64  vec(64)", kMessages, 64);
  bench<MutexQueue<std::vector<int>, 64>>("reference mutex  cap=64  vec(64)", kMessages, 64);
  return 0;
}
