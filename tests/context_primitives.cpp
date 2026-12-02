// context_primitives.cpp —— 上下文原语（try_next / try_emit / peek / skip / available）
// 与"容量语义"的回归测试
//
// 两件事：
//  1) 容量语义：`try_push/try_emit` 失败必须**等价于队列真的满**（"未满却阻塞/拒绝"是内核 pipe
//     里存在的坑：它的槽是页、写入是字节区间并被塞进最后一个缓冲的剩余空间，ring_size=1 时
//     写不进去就只能阻塞。我们的一个槽就是一个完整元素，不存在塞/拆，所以那条注记不适用）。
//  2) 原语语义：非阻塞取数、看过不取、丢弃不搬值且自动计入 dropped。
#include <utils/pipeline.hpp>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <optional>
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

// 自定义节点：每收到一条，就"看队头 → 跳过堆积的旧数据 → 只处理最新的一条"
struct KeepLatest {
  using input_type = int;
  using output_type = int;
  static constexpr std::string_view node_name = "keep_latest";

  std::atomic<std::size_t>* skipped = nullptr;
  std::atomic<std::size_t>* peeked = nullptr;

  void run(pl::NodeContext<int, int>& ctx) {
    while (auto first = ctx.next()) {           // 阻塞取第一条
      int latest = *first;
      if (const int* head = ctx.peek()) {       // 看一眼队头（不消费，仅用于观测）
        if (*head >= latest) ++(*peeked);
      }
      std::size_t dropped_here = 0;
      if (const std::size_t queued = ctx.available(); queued > 0) {
        dropped_here += ctx.skip(queued - 1);   // 丢掉旧数据（库自动计入 dropped）
        if (auto newer = ctx.try_next()) {      // 取走最后一条 = 最新，并保留它
          latest = *newer;
          ctx.mark_dropped(1);                  // 先前那条被替换掉了，手动记一笔
          dropped_here += 1;
        }
      }
      *skipped += dropped_here;
      if (!ctx.emit(latest)) return;
    }
  }
};

// 源节点：满就丢（DropNewest），不阻塞
struct FastSource {
  using output_type = int;
  std::atomic<std::size_t>* dropped = nullptr;
  std::atomic<std::size_t>* accepted = nullptr;

  void run(pl::SourceContext<int>& ctx) {
    for (int i = 0; i < 100000; ++i) {
      if (ctx.try_emit(i)) {
        ++(*accepted);
        std::this_thread::yield();
      } else {
        ++(*dropped);
      }
    }
  }
};

// ---------------------------------------------------------------------------
// 1) 容量语义：失败 ⟺ 真满；非满时阻塞版 push 不许阻塞
// ---------------------------------------------------------------------------
void test_capacity_semantics() {
  std::puts("[1] 容量语义：拒绝/阻塞 ⟺ 真的满（含 cap=1）");
  for (std::size_t requested : {1u, 2u, 3u, 8u}) {
    pl::Channel<int> channel(requested);
    const std::size_t capacity = channel.capacity();  // 向上取整到 2 的幂后的真实容量
    int pushed = 0;
    while (channel.try_push(pushed)) ++pushed;
    check(static_cast<std::size_t>(pushed) == capacity, "cap=" + std::to_string(requested) +
                                                           ": 能推入的条数应等于容量");
    check(channel.size() == capacity, "失败时占用必须等于容量（否则就是“未满却拒绝”）");
    check(channel.try_pop().has_value(), "应当能弹出一条");
    check(channel.try_push(999), "弹出一条后应能再推");
    while (channel.try_pop().has_value()) {
    }
    const auto t0 = std::chrono::steady_clock::now();
    channel.push(7);  // 队列确为空 → 必须立刻返回
    const double us = std::chrono::duration<double, std::micro>(
                          std::chrono::steady_clock::now() - t0).count();
    check(us < 100.0, "非满时 push 不应阻塞（实测 " + std::to_string(us) + " us）");
  }
}

// ---------------------------------------------------------------------------
// 2) 原语语义：try_emit / try_next / peek / skip / available
// ---------------------------------------------------------------------------
void test_primitive_semantics() {
  std::puts("[2] 原语语义（try_emit/try_next/peek/skip/available）");
  std::atomic<int> handled{0};
  std::atomic<std::size_t> peeked_ok{0};
  std::atomic<std::size_t> skipped{0};

  auto pipeline = pl::from_range(std::ranges::views::iota(0, 1000), /*cap=*/64)
                  | pl::Map([](int x) { return x; }).cap(64)
                  | KeepLatest{&skipped, &peeked_ok}
                  | pl::Sink([&handled](int) { handled.fetch_add(1, std::memory_order_relaxed); });
  const pl::Stats stats = pipeline.run();

  std::printf("    输入 1000 条 → 处理 %d 条，skip 丢弃 %zu 条，peek 命中 %zu 次\n", handled.load(),
              skipped.load(), peeked_ok.load());
  const std::uint64_t dropped_sum = [&] {
    std::uint64_t total = 0;
    for (const auto& node : stats.nodes) total += node.dropped;
    return total;
  }();
  check(handled.load() > 0 && static_cast<std::size_t>(handled.load()) < 1000,
        "keep-latest 应当只处理一部分");
  check(static_cast<std::size_t>(handled.load()) + skipped.load() == 1000,
        "处理数 + skip 数应当等于输入总数（一条不多一条不少）");
  check(dropped_sum == skipped.load(),
        "库统计的 dropped 应与本测试手工累计一致（库 " + std::to_string(dropped_sum) + " vs 测试 " +
            std::to_string(skipped.load()) + "）");
}

// ---------------------------------------------------------------------------
// 3) try_emit：满就返回 false（源侧"丢最新"），不阻塞、且只在成功时计入 emitted
// ---------------------------------------------------------------------------
void test_try_emit() {
  std::puts("[3] try_emit：满则丢、不阻塞、只在成功时计入 emitted");
  std::atomic<std::size_t> dropped{0};
  std::atomic<std::size_t> accepted{0};

  std::atomic<int> consumed{0};
  auto pipeline = pl::make_pipeline(FastSource{&dropped, &accepted})
                  | pl::Map([](int x) {
                      std::this_thread::sleep_for(std::chrono::microseconds(2));
                      return x;
                    }).cap(4)
                  | pl::Sink([&consumed](int) { consumed.fetch_add(1, std::memory_order_relaxed); });
  const pl::Stats stats = pipeline.run();

  std::printf("    源接受 %zu 条、丢弃 %zu 条；下游消费 %d 条\n", accepted.load(), dropped.load(),
              consumed.load());
  check(dropped.load() > 0, "慢下游 + 小队列时应当出现丢弃");
  check(accepted.load() + dropped.load() == 100000, "接受 + 丢弃 = 生产总数");
  check(consumed.load() == static_cast<int>(accepted.load()), "下游消费数应等于入队成功的条数");
  check(stats.nodes.front().emitted == accepted.load(), "统计里的 emitted 只应计入入队成功的");
}

}  // namespace

int main() {
  std::puts("=== utils::pipeline 上下文原语 / 容量语义 测试 ===");
  test_capacity_semantics();
  test_primitive_semantics();
  test_try_emit();
  if (g_failures == 0) {
    std::puts("=== ALL PASS ===");
    return 0;
  }
  std::fprintf(stderr, "=== %d FAILURES ===\n", g_failures);
  return 1;
}
