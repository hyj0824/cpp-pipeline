// overflow_policies.cpp —— 四种溢出策略的语义回归
//
//   Block     : 不丢，阻塞生产者（背压）
//   Throw     : 不丢，溢出即抛 OverflowError
//   Drop      : 丢**新**的，不阻塞（生产者自己的决定）
//   Conflate  : 丢**旧**的，不阻塞；消费者只处理最新那条
//
// Conflate 的关键不变量（也曾经是 bug 所在）：
//   * 生产者绕过"已消费"复用槽位 ⇒ 消费者跳过作废项时**绝不能碰槽位**，
//     否则会析构掉生产者刚写进去的新值（实测表现为 sink 一条都收不到）；
//   * 作废值的析构归属：下一次复用该槽的生产者（optional::emplace 先析构旧值）
//     或通道析构 —— 无泄漏、无双重析构、无需 disposer。
#include <utils/pipeline.hpp>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <ranges>
#include <string>
#include <thread>
#include <vector>

namespace pl = utils::pipeline;

namespace {

int g_failures = 0;
void check(bool condition, const std::string& what) {
  if (!condition) {
    ++g_failures;
    std::fprintf(stderr, "  [FAIL] %s\n", what.c_str());
  }
}

constexpr int kItems = 5000;
constexpr auto kSlowItem = std::chrono::microseconds(100);  // 慢消费者，保证队列被顶满

// ---------------------------------------------------------------------------
// Block：不丢、背压
// ---------------------------------------------------------------------------
void test_block() {
  constexpr int kTotal = 200;
  std::vector<int> received;
  auto pipeline = pl::from_range(std::ranges::views::iota(0, kTotal), 4)
                  | pl::Map([](int x) { return x; }).cap(4).overflow(pl::Overflow::Block)
                  | pl::Sink([&received](int v) {
                      received.push_back(v);
                      std::this_thread::sleep_for(kSlowItem);
                    });
  const pl::Stats stats = pipeline.run();
  bool ordered = true;
  for (std::size_t i = 0; i < received.size(); ++i) {
    if (received[i] != static_cast<int>(i)) ordered = false;
  }
  std::printf("[Block]    收到 %zu/%d 条，有序=%s，dropped=%llu，overflow=%llu\n", received.size(),
              kTotal, ordered ? "是" : "否", (unsigned long long)stats.nodes[1].dropped,
              (unsigned long long)stats.nodes[1].overflow_events);
  check(received.size() == kTotal, "Block 不应丢数据");
  check(ordered, "Block 应保持顺序");
  check(stats.nodes[1].overflow_events == 0, "Block 不应触发溢出");
}

// ---------------------------------------------------------------------------
// Throw：溢出即错
// ---------------------------------------------------------------------------
void test_throw() {
  bool caught = false;
  auto pipeline = pl::from_range(std::ranges::views::iota(0, kItems), 4)
                  | pl::Map([](int x) { return x; }).cap(4).overflow(pl::Overflow::Throw)
                  | pl::Sink([](int) { std::this_thread::sleep_for(kSlowItem); });
  try {
    (void)pipeline.run();
  } catch (const pl::OverflowError& error) {
    caught = true;
    std::printf("[Throw]    捕获 OverflowError: %.56s…\n", error.what());
  } catch (const std::exception& error) {
    std::printf("[Throw]    非预期异常: %s\n", error.what());
  }
  check(caught, "Throw 策略应抛出 OverflowError");
}

// ---------------------------------------------------------------------------
// Drop：丢新的（消费者拿到的偏旧）
// ---------------------------------------------------------------------------
void test_drop() {
  std::atomic<int> received{0};
  std::atomic<int> last_received{-1};
  auto pipeline =
      pl::from_range(std::ranges::views::iota(0, kItems), 4)
      | pl::Map([](int x) { return x; }).cap(4).overflow(pl::Overflow::Drop)
      | pl::Sink([&](int v) {
          received.fetch_add(1, std::memory_order_relaxed);
          last_received.store(v, std::memory_order_relaxed);
          std::this_thread::sleep_for(kSlowItem);
        });
  const pl::Stats stats = pipeline.run();
  const std::uint64_t dropped = stats.nodes[1].dropped;
  const std::uint64_t events = stats.nodes[1].overflow_events;
  std::printf("[Drop]     收到 %d 条，dropped=%llu，overflow=%llu，末值=%d（丢新的 ⇒ 偏旧）\n",
              received.load(), (unsigned long long)dropped, (unsigned long long)events,
              last_received.load());
  check(received.load() + static_cast<int>(dropped) == kItems, "收到 + 丢弃 应等于总数");
  check(dropped == events, "Drop 每次触发丢一条：dropped 应等于 overflow_events");
  check(last_received.load() < kItems - 1, "丢新的：最后收到的应明显早于最后一条");
}

// ---------------------------------------------------------------------------
// Conflate：丢旧的（消费者只处理最新，且严格递增）
// ---------------------------------------------------------------------------
void test_conflate(int items, std::size_t cap, const char* label) {
  std::atomic<int> received{0};
  std::atomic<int> last_received{-1};
  std::atomic<bool> monotonic{true};
  std::atomic<int> max_gap{0};
  auto pipeline =
      pl::from_range(std::ranges::views::iota(0, items), cap)
      | pl::Map([](int x) { return x; }).cap(cap).overflow(pl::Overflow::Conflate)
      | pl::Sink([&](int v) {
          const int previous = last_received.load(std::memory_order_relaxed);
          if (v <= previous) monotonic.store(false, std::memory_order_relaxed);
          max_gap.store(v - previous, std::memory_order_relaxed);
          last_received.store(v, std::memory_order_relaxed);
          received.fetch_add(1, std::memory_order_relaxed);
          std::this_thread::sleep_for(kSlowItem);
        });
  const pl::Stats stats = pipeline.run();
  const std::uint64_t dropped = stats.nodes[1].dropped;
  std::printf("[Conflate] %s cap=%zu: 收到 %d 条，dropped=%llu，末值=%d（应为 %d），严格递增=%s\n",
              label, cap, received.load(), (unsigned long long)dropped, last_received.load(),
              items - 1, monotonic.load() ? "是" : "否");
  check(monotonic.load(), "Conflate 下消费者看到的序列必须严格递增（作废值不能被处理）");
  check(last_received.load() == items - 1, "Conflate 必须保证消费者最终拿到最新那条");
  check(received.load() + static_cast<int>(dropped) == items, "收到 + 丢弃 应等于总数");
  check(dropped > 0, "快源 + 慢消费者 + 小队列时应当发生丢弃");
}

}  // namespace

int main() {
  std::puts("=== utils::pipeline 溢出策略测试 ===");
  test_block();
  test_throw();
  test_drop();
  test_conflate(kItems, 4, "常规");
  test_conflate(20000, 2, "压力");  // 更快的源 + 更小的队列：claim 冲突最激烈
  test_conflate(20000, 64, "大队列");
  test_conflate(4000, 1, "cap=1 认领冲突");  // 生产者与消费者抢同一个槽位（认领冲突最激烈）
  if (g_failures == 0) {
    std::puts("=== ALL PASS ===");
    return 0;
  }
  std::fprintf(stderr, "=== %d FAILURES ===\n", g_failures);
  return 1;
}
