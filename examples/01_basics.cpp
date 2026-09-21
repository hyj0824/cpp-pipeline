// 01_basics.cpp —— 最小可用示例 + 串行 / 流水线 对比
//
// 同一个任务，用七种方式跑：iota(N) -> x*2 -> 丢掉 3 的倍数 -> 累加
//
//   1) 串行：单线程一个循环（"不用库"的写法，也是公平基线）
//   2) 流水线 逐元素：每个元素过一次队列
//   3) 流水线 + Batch(1024) 放**末尾**
//   4~7) 流水线 Batch(n) 放**最上游** + 批式算子
//
// 三条结论（跑一遍就能看到）：
//
//  A) 单元素工作量只有 ~1ns 时，流水线是"负优化"：线程间每次交接要付跨核 cache line
//     传递，而工作量本身只有 1ns。要么串行（或直接用 std::views），要么靠批处理摊销。
//
//  B) Batch 要放在**最上游**，让所有下游边都变成批处理（实测 6~7ms，比逐元素快约 1.5x，
//     各阶段 CPU 之和也直接减半）。放在**末尾**只合并了最后一条边，自己却多了一次 pop +
//     每元素 push_back + 每批一次分配，元素级交接次数一条没减 —— 实测与逐元素同一水平
//     （9~12ms），等于白加一个节点。
//
//  C) 队列一旦饱和（"汇端峰值"顶格 1024），墙钟就由跨核 cache line 时序主导：
//     同一份代码在轮转测量里能差 1.3~1.5 倍。微基准在该形态下不可信，
//     这张表本身就是证据。Batch 放最前后队列解耦（峰值个位数），抖动也随之变小。
#include <utils/pipeline.hpp>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <limits>
#include <optional>
#include <ranges>
#include <functional>
#include <sstream>
#include <string>
#include <vector>

namespace pl = utils::pipeline;
using Clock = std::chrono::steady_clock;

namespace {

constexpr int kCount = 1'000'000;

struct Result {
  std::uint64_t sum = 0;
  std::size_t count = 0;

  friend bool operator==(const Result& a, const Result& b) {
    return a.sum == b.sum && a.count == b.count;
  }
};

double ms_since(Clock::time_point t0) {
  return std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
}

// ---- 1) 串行基线：只做用户真正要做的三件事，不要替它加批处理脚手架 ----
Result run_serial(double& wall_ms) {
  Result result;
  const Clock::time_point t0 = Clock::now();
  for (int x : std::views::iota(0, kCount)) {
    const int value = x * 2;
    if (value % 3 != 0) {
      result.sum += static_cast<std::uint64_t>(value);
      result.count += 1;
    }
  }
  wall_ms = ms_since(t0);
  return result;
}

// ---- 2) 流水线：元素级算子 ----
Result run_elementwise(double& wall_ms, pl::Stats& stats) {
  Result result;
  auto pipeline = pl::from_range(std::views::iota(0, kCount))
                  | pl::Map([](int x) { return x * 2; })
                  | pl::Filter([](int value) { return value % 3 != 0; })
                  | pl::Sink([&result](int value) {
                      result.sum += static_cast<std::uint64_t>(value);
                      result.count += 1;
                    });
  const Clock::time_point t0 = Clock::now();
  stats = pipeline.run();
  wall_ms = ms_since(t0);
  return result;
}

// ---- 3) 流水线：Batch 放末尾（元素级算子 + 只合并最后一条边）----
Result run_batch_at_end(std::size_t batch, double& wall_ms, pl::Stats& stats) {
  Result result;
  auto pipeline = pl::from_range(std::views::iota(0, kCount))
                  | pl::Map([](int x) { return x * 2; })
                  | pl::Filter([](int value) { return value % 3 != 0; })
                  | pl::Batch(batch)
                  | pl::Sink([&result](const std::vector<int>& items) {
                      for (int value : items) {
                        result.sum += static_cast<std::uint64_t>(value);
                        result.count += 1;
                      }
                    });
  const Clock::time_point t0 = Clock::now();
  stats = pipeline.run();
  wall_ms = ms_since(t0);
  return result;
}

// ---- 4) 流水线：Batch 放最上游 + 批式算子（就地修改，不额外分配）----
//
// 批式算子的写法：入参出参都是 vector，返回 std::optional<std::vector<T>>
//   - 返回 vector  -> 发一整批（emit_traits 把 optional<vector> 视作"单个批次"，不摊平）
//   - 返回 nullopt -> 整批丢弃
Result run_batch_at_front(std::size_t batch, double& wall_ms, pl::Stats& stats) {
  Result result;
  auto pipeline =
      pl::from_range(std::views::iota(0, kCount))
      | pl::Batch(batch)  // ← 越早越好：下游所有边都变成批处理
      | pl::Map([](std::vector<int> items) -> std::optional<std::vector<int>> {
          for (int& value : items) value *= 2;  // 就地变换
          return items;
        })
      | pl::Map([](std::vector<int> items) -> std::optional<std::vector<int>> {
          items.erase(std::remove_if(items.begin(), items.end(),
                                     [](int value) { return value % 3 == 0; }),
                      items.end());
          if (items.empty()) return std::nullopt;  // 整批被过滤光
          return items;
        })
      | pl::Sink([&result](const std::vector<int>& items) {
          for (int value : items) {
            result.sum += static_cast<std::uint64_t>(value);
            result.count += 1;
          }
        });
  const Clock::time_point t0 = Clock::now();
  stats = pipeline.run();
  wall_ms = ms_since(t0);
  return result;
}

struct Row {
  std::string name;
  double wall_ms = 0.0;        // 最快一次
  double wall_worst_ms = 0.0;  // 最慢一次
  double cpu_ms = 0.0;         // 最快那次对应的各阶段 busy 之和
  std::size_t sink_queue_peak = 0;
};

// 终端里中文占 2 列，std::setw 按字符算，所以自己按显示宽度补齐
std::size_t display_width(const std::string& text) {
  std::size_t width = 0;
  for (unsigned char c : text) {
    if ((c & 0xC0) == 0x80) continue;
    width += (c >= 0x80) ? 2 : 1;
  }
  return width;
}

std::string pad(const std::string& text, std::size_t width) {
  const std::size_t actual = display_width(text);
  return text + std::string(actual < width ? width - actual : 0, ' ');
}

std::string pad_right(const std::string& text, std::size_t width) {
  const std::size_t actual = display_width(text);
  return std::string(actual < width ? width - actual : 0, ' ') + text;
}

void print_table(const std::vector<Row>& rows, std::size_t items, double serial_ms) {
  constexpr std::size_t kName = 28;
  const auto fixed = [](double value, int precision) {
    std::ostringstream os;
    os << std::fixed << std::setprecision(precision) << value;
    return os.str();
  };

  std::cout << pad("方案", kName) << pad_right("墙钟ms(最快~最慢)", 22) << pad_right("CPU ms", 9)
            << pad_right("M元素/s", 11) << pad_right("相对串行", 10) << pad_right("汇端峰值", 10)
            << pad_right("波动", 8) << '\n'
            << std::string(kName + 70, '-') << '\n';
  for (const Row& row : rows) {
    const double jitter = row.wall_ms > 0 ? row.wall_worst_ms / row.wall_ms : 1.0;
    const std::string wall = jitter > 1.05 ? (fixed(row.wall_ms, 1) + "~" + fixed(row.wall_worst_ms, 1))
                                          : fixed(row.wall_ms, 2);
    const double throughput = static_cast<double>(items) / (row.wall_ms / 1000.0) / 1e6;
    std::cout << pad(row.name, kName) << pad_right(wall, 22) << pad_right(fixed(row.cpu_ms, 1), 9)
              << pad_right(fixed(throughput, 0), 11)
              << pad_right(fixed(serial_ms / row.wall_ms, 2) + "x", 10)
              << pad_right(row.sink_queue_peak == 0 ? "-" : std::to_string(row.sink_queue_peak), 10)
              << pad_right(fixed(jitter, 2) + "x", 8) << '\n';
  }
}

}  // namespace

int main() {
  std::cout << "任务: iota(0," << kCount << ") -> x*2 -> 丢掉 3 的倍数 -> 累加\n"
            << "（所有方案轮转各跑 5 轮：这样机器频率/邻居负载的漂移对每行影响一致，\n"
            << "  最快~最慢 反映的是方案自身的抖动，而不是测量时段的运气）\n\n";

  struct Variant {
    std::string name;
    std::function<Result(double&, pl::Stats&)> run;
    Row row;
    Result result;
  };

  std::vector<Variant> variants;
  variants.push_back({"1) 串行（单线程循环）",
                      [](double& wall, pl::Stats& stats) {
                        (void)stats;
                        return run_serial(wall);
                      },
                      {}, {}});
  variants.push_back({"2) 流水线：逐元素算子",
                      [](double& wall, pl::Stats& stats) { return run_elementwise(wall, stats); },
                      {}, {}});
  variants.push_back({"3) 流水线：Batch(1024) 放末尾",
                      [](double& wall, pl::Stats& stats) {
                        return run_batch_at_end(1024, wall, stats);
                      },
                      {}, {}});
  for (std::size_t batch : {16u, 64u, 256u, 1024u}) {
    variants.push_back({std::to_string(batch == 16 ? 4 : batch == 64 ? 5 : batch == 256 ? 6 : 7) +
                            ") 流水线：Batch(" + std::to_string(batch) + ") 放最前",
                        [batch](double& wall, pl::Stats& stats) {
                          return run_batch_at_front(batch, wall, stats);
                        },
                        {}, {}});
  }

  // 轮转测量
  constexpr int kRounds = 5;
  double serial_ms = 0.0;
  for (int round = 0; round < kRounds; ++round) {
    for (Variant& variant : variants) {
      double wall = 0.0;
      pl::Stats stats;
      const Result result = variant.run(wall, stats);
      variant.result = result;
      if (&variant == &variants.front()) {
        serial_ms = (round == 0) ? wall : std::min(serial_ms, wall);
        continue;  // 串行不参与后面的一致性比较之外的处理
      }
      if (variant.row.wall_ms == 0.0 || wall < variant.row.wall_ms) {
        variant.row.wall_ms = wall;
        variant.row.cpu_ms = stats.total_busy_ms();
        variant.row.sink_queue_peak = stats.nodes.empty() ? 0 : stats.nodes.back().queue_peak;
      }
      variant.row.wall_worst_ms = std::max(variant.row.wall_worst_ms, wall);
    }
  }
  variants.front().row.wall_ms = serial_ms;
  variants.front().row.wall_worst_ms = std::max(variants.front().row.wall_worst_ms, serial_ms);
  variants.front().row.cpu_ms = serial_ms;  // 单线程：CPU 时间 = 墙钟时间

  std::vector<Row> rows;
  for (const Variant& variant : variants) {
    Row row = variant.row;   // 别忘了带上名字
    row.name = variant.name;
    rows.push_back(row);
  }
  print_table(rows, variants.front().result.count, serial_ms);

  std::cout << "\nCPU ms   = 各阶段 busy 之和（真正烧掉的计算时间；串行即墙钟）\n"
               "汇端峰值 = 汇节点输入队列的高水位：顶格 1024 = 上游全被下游拖死\n"
               "波动     = 最慢/最快，越接近 1 越可预测\n\n";

  bool ok = true;
  for (const Variant& variant : variants) ok = ok && (variant.result == variants.front().result);
  std::cout << "结果一致性: sum=" << variants.front().result.sum
            << " count=" << variants.front().result.count << (ok ? "  [OK]" : "  [MISMATCH]")
            << "\n\n";

  // 两次真实运行的完整统计做对照
  pl::Stats front_stats;
  pl::Stats elementwise_stats;
  double scratch_ms = 0.0;
  (void)run_batch_at_front(256, scratch_ms, front_stats);
  (void)run_elementwise(scratch_ms, elementwise_stats);

  std::cout << "对照 A：Batch(256) 放最前（队列解耦，时间稳定）\n" << front_stats;
  std::cout << "\n对照 B：逐元素（峰值全部顶格，时间不可预测）\n" << elementwise_stats;
  return ok ? 0 : 1;
}
