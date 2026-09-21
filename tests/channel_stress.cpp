// channel_stress.cpp —— 队列正确性压力测试
//
// 无锁/并发代码必须靠测试兜底，重点覆盖：
//   1) FIFO 与完整性（无丢、无重、无乱序）
//   2) 阻塞语义：满阻塞 / close 后可排空再 EOS / abort 立即 EOS 且拒绝新数据
//   3) 容量上界：任何时刻占用不超过 capacity
//   4) 丢失唤醒折磨：极小容量 + 双方随机 sleep/yield，强制上千次走阻塞路径
//   5) 非平凡载荷：std::string / 只可移动类型（逐元素移动语义正确）
//
// 另配看门狗：若 2 秒内没有任何进展，直接判失败退出（用退出码表达“挂死”）。
#include <utils/pipeline/channel.hpp>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace pl = utils::pipeline;
using Clock = std::chrono::steady_clock;

namespace {

int g_failures = 0;
std::atomic<std::uint64_t> g_progress{0};
std::atomic<bool> g_done{false};

void check(bool condition, const std::string& what) {
  if (!condition) {
    ++g_failures;
    std::fprintf(stderr, "  [FAIL] %s\n", what.c_str());
  }
}

std::uint64_t now_us() {
  return static_cast<std::uint64_t>(
      std::chrono::duration_cast<std::chrono::microseconds>(Clock::now().time_since_epoch())
          .count());
}

// 廉价 xorshift，每个线程各持一份，避免共享状态
struct Rng {
  std::uint64_t state;
  explicit Rng(std::uint64_t seed) : state(seed * 0x9e3779b97f4a7c15ULL + 1) {}
  std::uint64_t next() {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    return state;
  }
  std::uint64_t operator()(std::uint64_t mod) { return next() % mod; }
};

// 看门狗：2 秒无进展即判“卡死”
void watchdog() {
  std::uint64_t last = 0;
  int stalled = 0;
  while (!g_done.load(std::memory_order_relaxed)) {
    std::this_thread::sleep_for(std::chrono::milliseconds(250));
    const std::uint64_t current = g_progress.load(std::memory_order_relaxed);
    stalled = (current == last) ? stalled + 1 : 0;
    last = current;
    if (stalled >= 8) {
      std::fprintf(stderr, "[FATAL] 2 秒无进展，疑似丢失唤醒/死锁 (progress=%llu)\n",
                   static_cast<unsigned long long>(current));
      std::_Exit(2);
    }
  }
}

// ---------------------------------------------------------------------------
// 1) SPSC：随机容量 + 随机让出，验证严格 FIFO
// ---------------------------------------------------------------------------
void test_spsc_fifo() {
  std::puts("[1] SPSC FIFO/完整性 (随机容量、随机 yield/sleep)");
  Rng rng(0xC0FFEE);
  for (int iter = 0; iter < 40; ++iter) {
    const std::size_t cap = 1 + rng(64);
    const std::uint64_t total = 5000 + rng(20000);
    const std::uint64_t seed = rng.next();

    pl::Channel<std::uint64_t> channel(cap);
    std::atomic<bool> push_failed{false};

    std::thread producer([&, seed] {
      Rng r(seed);
      for (std::uint64_t i = 0; i < total; ++i) {
        if (!channel.push(i)) {
          push_failed.store(true, std::memory_order_relaxed);
          break;
        }
        g_progress.fetch_add(1, std::memory_order_relaxed);
        if (r(64) == 0) std::this_thread::yield();
        if (r(512) == 0) std::this_thread::sleep_for(std::chrono::microseconds(20));
      }
      channel.close();
    });

    std::thread consumer([&, seed] {
      Rng r(seed ^ 0x5555);
      std::uint64_t expected = 0;
      bool ordered = true;
      bool over_capacity = false;
      while (auto value = channel.pop()) {
        if (*value != expected) ordered = false;
        ++expected;
        if (channel.size() > channel.capacity()) over_capacity = true;
        if (r(64) == 0) std::this_thread::yield();
        if (r(512) == 0) std::this_thread::sleep_for(std::chrono::microseconds(20));
      }
      check(ordered, "消费者看到的序列不严格递增 (乱序或丢数据)");
      check(expected == total, "消费数量与生产数量不一致: " + std::to_string(expected) + "/" +
                                   std::to_string(total));
      check(!over_capacity, "占用超过 capacity");
    });

    producer.join();
    consumer.join();
    check(!push_failed.load(), "消费者未关闭时 push 返回 false");
    check(channel.peak() <= channel.capacity(), "peak 超过 capacity");
    check(channel.size() == 0, "结束后队列非空");
  }
}

// ---------------------------------------------------------------------------
// 2) close / abort 语义
// ---------------------------------------------------------------------------
void test_close_abort() {
  std::puts("[2] close 排空 / abort 立即 EOS");
  {
    pl::Channel<int> channel(4);
    check(channel.push(7), "push 失败");
    channel.close();
    auto first = channel.pop();
    check(first.has_value() && *first == 7, "close 后应仍可取走已入队数据");
    check(!channel.pop().has_value(), "排空后应返回 EOS");
    check(!channel.push(8), "close 后 push 应返回 false");
  }
  {
    pl::Channel<int> channel(4);
    check(channel.push(1), "push 失败");
    check(channel.push(2), "push 失败");
    channel.abort();
    check(!channel.pop().has_value(), "abort 后应立即 EOS（不排空）");
    check(!channel.push(3), "abort 后 push 应返回 false");
  }
}

// ---------------------------------------------------------------------------
// 3) 背压：满队列必须真的阻塞生产者
// ---------------------------------------------------------------------------
void test_backpressure() {
  std::puts("[3] 满队列阻塞生产者");
  pl::Channel<int> channel(1);
  check(channel.push(0), "push 失败");
  std::thread slow_consumer([&] {
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    check(channel.pop().has_value(), "消费者取数失败");
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    channel.close();
  });
  const std::uint64_t t0 = now_us();
  const bool accepted = channel.push(1);
  const std::uint64_t waited_us = now_us() - t0;
  check(accepted, "阻塞后 push 应成功");
  check(waited_us >= 20'000, "push 未阻塞（耗时 " + std::to_string(waited_us) + " us）");
  slow_consumer.join();
}

// ---------------------------------------------------------------------------
// 4) 丢失唤醒折磨：容量 1..4 + 大量随机睡眠，强迫走阻塞/唤醒路径
// ---------------------------------------------------------------------------
void test_lost_wakeup_torture() {
  std::puts("[4] 丢失唤醒折磨 (容量 1..4，双方随机睡眠)");
  Rng rng(0xBADC0DE);
  for (int iter = 0; iter < 30; ++iter) {
    const std::size_t cap = 1 + rng(4);
    const std::uint64_t total = 300 + rng(500);
    const std::uint64_t seed = rng.next();

    pl::Channel<std::uint64_t> channel(cap);
    std::thread producer([&, seed] {
      Rng r(seed);
      for (std::uint64_t i = 0; i < total; ++i) {
        if (!channel.push(i)) break;
        g_progress.fetch_add(1, std::memory_order_relaxed);
        if (r(8) == 0) std::this_thread::yield();
        if (r(16) == 0) std::this_thread::sleep_for(std::chrono::microseconds(r(200)));
      }
      channel.close();
    });
    std::thread consumer([&, seed] {
      Rng r(seed ^ 0x1234);
      std::uint64_t expected = 0;
      while (auto value = channel.pop()) {
        if (*value != expected) check(false, "折磨测试出现乱序");
        ++expected;
        g_progress.fetch_add(1, std::memory_order_relaxed);
        if (r(8) == 0) std::this_thread::yield();
        if (r(16) == 0) std::this_thread::sleep_for(std::chrono::microseconds(r(200)));
      }
      check(expected == total, "折磨测试数量不符: " + std::to_string(expected) + "/" +
                                   std::to_string(total));
    });
    producer.join();
    consumer.join();
  }
}

// ---------------------------------------------------------------------------
// 5) 非平凡载荷：std::string 与只可移动类型
// ---------------------------------------------------------------------------
void test_payload_types() {
  std::puts("[6] 非平凡载荷 (std::string / unique_ptr)");
  {
    pl::Channel<std::string> channel(4);
    constexpr int kCount = 2000;
    std::thread producer([&] {
      for (int i = 0; i < kCount; ++i) channel.push("item-" + std::to_string(i));
      channel.close();
    });
    int received = 0;
    bool ok = true;
    while (auto value = channel.pop()) {
      if (*value != "item-" + std::to_string(received)) ok = false;
      ++received;
    }
    producer.join();
    check(ok && received == kCount, "string 载荷内容/数量不符");
  }
  {
    pl::Channel<std::unique_ptr<int>> channel(2);
    constexpr int kCount = 2000;
    std::thread producer([&] {
      for (int i = 0; i < kCount; ++i) channel.push(std::make_unique<int>(i));
      channel.close();
    });
    std::uint64_t sum = 0;
    int received = 0;
    while (auto value = channel.pop()) {
      sum += static_cast<std::uint64_t>(**value);
      ++received;
    }
    producer.join();
    check(received == kCount, "unique_ptr 载荷数量不符");
    check(sum == static_cast<std::uint64_t>(kCount - 1) * kCount / 2, "unique_ptr 载荷内容不符");
  }
}

// ---------------------------------------------------------------------------
// 7) 容量取整到 2 的幂后仍然安全
// ---------------------------------------------------------------------------
void test_odd_capacity() {
  std::puts("[7] 非 2 的幂容量");
  for (std::size_t requested : {1u, 3u, 5u, 100u, 1000u}) {
    pl::Channel<int> channel(requested);
    check(channel.capacity() >= requested, "取整后容量小于请求值");
    check((channel.capacity() & (channel.capacity() - 1)) == 0, "容量不是 2 的幂");
    const std::size_t total = requested + 50;
    std::thread producer([&] {
      for (std::size_t i = 0; i < total; ++i) channel.push(static_cast<int>(i));
      channel.close();
    });
    std::size_t received = 0;
    bool ordered = true;
    while (auto value = channel.pop()) {
      if (*value != static_cast<int>(received)) ordered = false;
      ++received;
    }
    producer.join();
    check(ordered && received == total, "非 2 的幂容量下数据不一致");
    check(channel.peak() <= channel.capacity(), "peak 超过取整后的容量");
  }
}

}  // namespace

int main() {
  std::puts("=== utils::pipeline channel stress ===");
  std::thread watchdog_thread(watchdog);

  test_close_abort();
  test_odd_capacity();
  test_payload_types();
  test_backpressure();
  test_spsc_fifo();
  test_lost_wakeup_torture();

  g_done.store(true, std::memory_order_relaxed);
  watchdog_thread.join();

  if (g_failures == 0) {
    std::puts("=== ALL PASS ===");
    return 0;
  }
  std::fprintf(stderr, "=== %d FAILURES ===\n", g_failures);
  return 1;
}
