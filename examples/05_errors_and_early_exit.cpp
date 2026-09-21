// 05_errors_and_early_exit.cpp —— 异常传播 / 提前收工 / 提前停止
//
// A) 任何节点抛异常：整条流水线安全停下（其余线程级联退出），异常在 run() 处按原始类型重抛
// B) 汇节点返回 false：提前收工，级联取消上游
// C) Head(n)：只放行前 n 条，源立刻被取消，不会白跑
// D) 流水线是单次执行的：重复 run() 会明确报错，而不是悄悄地什么都没做
//
// 关键点：取消是**级联**的 —— 下游关掉输入队列 -> 上游 push 拿到 false -> 上游返回 ->
// 再关掉自己的输入…… 因此"停在哪里"是可预期的，且额外生产量被队列容量封顶（O(容量)）。
#include <utils/pipeline.hpp>

#include <iostream>
#include <ranges>
#include <stdexcept>
#include <string>
#include <vector>

namespace pl = utils::pipeline;

namespace {

struct ParseError : std::runtime_error {
  explicit ParseError(const std::string& what) : std::runtime_error(what) {}
};

void report(const pl::Stats& stats, const std::string& title) {
  std::cout << "--- " << title << " ---\n";
  for (const auto& node : stats.nodes) {
    std::cout << "    " << node.name << ": in=" << node.processed << " out=" << node.emitted
              << (node.dropped > 0 ? (" dropped=" + std::to_string(node.dropped)) : "") << '\n';
  }
}

}  // namespace

int main() {
  // ---- A) 中间节点抛异常 ----
  {
    auto pipeline =
        pl::from_range(std::views::iota(0, 1'000'000),
                       16)  // 故意把队列做小：异常后上游最多再多生产 16+ 条
        | pl::Map([](int x) {
            if (x == 5'000) throw ParseError("坏记录 #5000");
            return x;
          }).name("parse")
        | pl::Sink([](int) {}).name("consume");

    pl::Stats stats;
    try {
      stats = pipeline.run();
      std::cout << "[A] 不应该执行到这里\n";
    } catch (const ParseError& e) {  // 原始异常类型被保留
      std::cout << "[A] 捕获到 ParseError（原始类型被保留）: " << e.what() << '\n';
      stats = pipeline.snapshot();   // 异常后所有线程已 join，统计依然可用
    } catch (...) {
      std::cout << "[A] 捕获到未知异常\n";
      stats = pipeline.snapshot();
    }
    report(stats, "A) parse 在第 5000 条抛异常后的状态");
    std::cout << "    源共生产 " << stats.produced << " 条（5000 + 有界超出），wall="
              << stats.wall_ms << " ms\n\n";
  }

  // ---- B) 汇节点返回 false：提前收工 ----
  {
    std::size_t seen = 0;
    auto pipeline = pl::from_range(std::views::iota(0, 1'000'000), 16) |
                    pl::Sink([&seen](int) { return ++seen < 10; }).name("stop_after_10");
    const pl::Stats stats = pipeline.run();
    report(stats, "B) Sink 第 10 条返回 false");
    std::cout << "    汇节点实际消费 " << stats.consumed << " 条，源生产 " << stats.produced
              << " 条（有界超出）\n\n";
  }

  // ---- C) Head(n) 提前停止 ----
  {
    std::vector<int> got;
    auto pipeline = pl::from_range(std::views::iota(0, 1'000'000), 16) | pl::Head(25) |
                    pl::Sink([&got](int value) { got.push_back(value); });
    const pl::Stats stats = pipeline.run();
    report(stats, "C) Head(25)");
    std::cout << "    收到 " << got.size() << " 条，最后一条 = " << got.back()
              << "（源生产 " << stats.produced << " 条后即被取消）\n\n";
  }

  // ---- D) 单次执行语义 ----
  {
    auto pipeline = pl::from_range(std::views::iota(0, 10)) | pl::Sink([](int) {});
    const pl::Stats first = pipeline.run();
    std::cout << "[D] 第一次 run(): consumed=" << first.consumed << '\n';
    try {
      (void)pipeline.run();  // 预期抛异常：同一条流水线只能跑一次
      std::cout << "[D] 不应该执行到这里\n";
    } catch (const std::logic_error& e) {
      std::cout << "[D] 重复 run() 被拒绝: " << e.what() << '\n';
    }
  }
  return 0;
}
