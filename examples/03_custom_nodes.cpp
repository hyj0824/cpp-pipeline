// 03_custom_nodes.cpp —— 自定义节点：源 / 中间 / 汇三种形态，两种写法，以及状态与生命周期
//
// 只要满足 core.hpp 里的概念，就能直接塞进 `|`，不需要继承任何基类、不需要注册：
//   源节点   : using output_type = T;                void run(SourceContext<T>&)
//   中间节点 : using input_type = I; output_type = O; void run(NodeContext<I, O>&)
//   汇节点   : using input_type = I;                 void run(SinkContext<I>&)
// 另外支持 operator() 与 lambda（见 custom<I, O> / custom(fn)）。
//
// 关键前提：每个节点独占一个线程 —— 所以节点内部状态（状态机、窗口、会话表……）
// 可以随便改，不需要任何锁；且状态迁移顺序 = 输入顺序，完全确定。
// 可选生命周期钩子：
//   setup(ctx)    线程起来后、处理第一条数据前（建连、预热、分配缓冲）
//   teardown(ctx) 输入 EOS 后、输出队列关闭前 —— 这里仍然可以 emit，用于冲刷尾部
#include <utils/pipeline.hpp>

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <deque>
#include <iomanip>
#include <iostream>
#include <limits>
#include <memory>
#include <numbers>
#include <string>
#include <vector>

namespace pl = utils::pipeline;

namespace {

// ---- 自定义源节点：正弦波发生器 ----
struct SineSource {
  using output_type = double;

  int samples;
  double frequency;

  void run(pl::SourceContext<double>& ctx) {
    for (int i = 0; i < samples; ++i) {
      const double t = static_cast<double>(i) / samples;
      const double value = std::sin(2.0 * std::numbers::pi * frequency * t);
      if (!ctx.emit(value)) return;  // 下游提前收工（例如 Head）
    }
  }
};

// ---- 自定义中间节点：滑动平均（有状态，单线程独占所以不需要锁）----
struct MovingAverage {
  using input_type = double;
  using output_type = double;

  static constexpr std::string_view node_name = "moving_average";  // 可选：让统计表更可读

  std::size_t window;
  std::deque<double> buffer;  // 节点私有状态
  double sum = 0.0;

  explicit MovingAverage(std::size_t n) : window(n) {}

  void run(pl::NodeContext<double, double>& ctx) {
    while (auto value = ctx.next()) {
      buffer.push_back(*value);
      sum += *value;
      if (buffer.size() > window) {
        sum -= buffer.front();
        buffer.pop_front();
      }
      if (buffer.size() == window) {
        if (!ctx.emit(sum / static_cast<double>(window))) return;
      } else {
        ctx.mark_dropped();  // 预热期，第一个窗口尚未填满
      }
    }
  }
};

// ---- 自定义汇节点：把结果汇总到外部共享对象 ----
struct Summary {
  double min = std::numeric_limits<double>::max();
  double max = std::numeric_limits<double>::lowest();
  double sum = 0.0;
  std::size_t count = 0;

  [[nodiscard]] double mean() const { return count == 0 ? 0.0 : sum / static_cast<double>(count); }
};

struct SummarySink {
  using input_type = double;

  std::shared_ptr<Summary> output;  // 与 main 共享，run() 之后直接读

  void run(pl::SinkContext<double>& ctx) {
    while (auto value = ctx.next()) {
      output->min = std::min(output->min, *value);
      output->max = std::max(output->max, *value);
      output->sum += *value;
      output->count += 1;
    }
  }
};

// ---- 有状态节点 + 生命周期钩子：定长窗口求均值，EOS 时冲刷最后一个不完整窗口 ----
struct WindowSum {
  using input_type = double;
  using output_type = double;

  static constexpr std::string_view node_name = "window_sum";

  std::size_t window;
  double sum = 0.0;
  std::size_t buffered = 0;
  std::shared_ptr<std::vector<std::string>> hooks;  // 共享给 main，run() 后可读

  explicit WindowSum(std::size_t n) : window(n) {}

  void setup(pl::NodeContext<double, double>& ctx) {
    if (hooks) {
      hooks->push_back("setup(window=" + std::to_string(window) + ") on " +
                       std::string(ctx.name()));
    }
  }

  void run(pl::NodeContext<double, double>& ctx) {
    while (auto value = ctx.next()) {
      sum += *value;
      if (++buffered == window) flush(ctx);
    }
  }

  void teardown(pl::NodeContext<double, double>& ctx) {
    if (buffered > 0) {
      if (hooks) hooks->push_back("teardown: 冲刷尾部 " + std::to_string(buffered) + " 个样本");
      flush(ctx);
    } else if (hooks) {
      hooks->push_back("teardown: 无残留状态");
    }
  }

 private:
  void flush(pl::NodeContext<double, double>& ctx) {
    const double mean = sum / static_cast<double>(buffered);
    sum = 0.0;
    buffered = 0;
    ctx.emit(mean);
  }
};

}  // namespace

int main() {
  // =========================================================================
  // 场景 1：三种自定义节点形态 + lambda 风格
  // =========================================================================
  std::cout << "=== 自定义节点（源 / 中间 / 汇 + lambda）===\n";
  constexpr int kSamples = 2'000;
  constexpr std::size_t kWindow = 16;

  auto summary = std::make_shared<Summary>();
  std::size_t observed = 0;  // Tap 旁路计数（流水线结束后才读，不存在竞争）

  auto pipeline = pl::make_pipeline(SineSource{kSamples, 5.0})
                  | pl::Tap([&observed](double) { ++observed; })  // 观察型节点，不改变数据
                  | MovingAverage{kWindow}                        // 结构体风格自定义节点
                  | pl::custom([](pl::NodeContext<double, double>& ctx) {  // lambda 风格
                      while (auto value = ctx.next()) {
                        if (!ctx.emit(std::round(*value * 1000.0) / 1000.0)) return;
                      }
                    })
                  | SummarySink{summary};

  const pl::Stats stats = pipeline.run();

  // 串行参考实现
  double ref_min = std::numeric_limits<double>::max();
  double ref_max = std::numeric_limits<double>::lowest();
  double ref_sum = 0.0;
  std::size_t ref_count = 0;
  std::deque<double> reference_window;
  for (int i = 0; i < kSamples; ++i) {
    const double t = static_cast<double>(i) / kSamples;
    reference_window.push_back(std::sin(2.0 * std::numbers::pi * 5.0 * t));
    if (reference_window.size() > kWindow) reference_window.pop_front();
    if (reference_window.size() == kWindow) {
      double mean = 0.0;
      for (double value : reference_window) mean += value;
      mean = std::round(mean / static_cast<double>(kWindow) * 1000.0) / 1000.0;
      ref_min = std::min(ref_min, mean);
      ref_max = std::max(ref_max, mean);
      ref_sum += mean;
      ref_count += 1;
    }
  }

  std::cout << stats << '\n';
  std::cout << "tap observed " << observed << " samples\n";
  std::cout << std::fixed << std::setprecision(6)
            << "pipeline: count=" << summary->count << " min=" << summary->min
            << " max=" << summary->max << " mean=" << summary->mean() << '\n'
            << "serial  : count=" << ref_count << " min=" << ref_min << " max=" << ref_max
            << " mean=" << (ref_sum / static_cast<double>(ref_count)) << '\n';

  const bool ok = summary->count == ref_count && std::abs(summary->min - ref_min) < 1e-9 &&
                  std::abs(summary->max - ref_max) < 1e-9;
  std::cout << (ok ? "[OK] 自定义节点结果与串行实现一致\n" : "[MISMATCH]\n");

  // =========================================================================
  // 场景 2：有状态节点 + setup/teardown（EOS 冲刷最后一个不完整窗口）
  // =========================================================================
  std::cout << "\n=== 有状态节点 + 生命周期钩子 ===\n";
  constexpr int kTailSamples = 1'003;   // 1003 = 143*7 + 2，留 2 个样本给 teardown 冲刷
  constexpr std::size_t kTailWindow = 7;

  auto hooks = std::make_shared<std::vector<std::string>>();
  std::vector<double> windows;

  WindowSum window_sum{kTailWindow};
  window_sum.hooks = hooks;

  auto windowed = pl::from_range(std::views::iota(0, kTailSamples))
                  | pl::Map([](int x) { return static_cast<double>(x); })
                  | std::move(window_sum)
                  | pl::Sink([&windows](double mean) { windows.push_back(mean); });
  const pl::Stats windowed_stats = windowed.run();

  for (const std::string& line : *hooks) std::cout << "  [hook] " << line << '\n';
  std::cout << "  产出 " << windows.size() << " 个窗口（含 teardown 冲刷的尾部窗口）\n"
            << windowed_stats;

  const std::size_t full_windows = kTailSamples / kTailWindow;  // 143
  bool windowed_ok = windows.size() == full_windows + 1;
  for (std::size_t i = 0; i < full_windows && windowed_ok; ++i) {
    double expected_sum = 0.0;
    for (std::size_t k = 0; k < kTailWindow; ++k) {
      expected_sum += static_cast<double>(i * kTailWindow + k);
    }
    if (std::abs(windows[i] - expected_sum / static_cast<double>(kTailWindow)) > 1e-12) {
      windowed_ok = false;
    }
  }
  if (windowed_ok) windowed_ok = std::abs(windows.back() - 1001.5) < 1e-12;  // (1001+1002)/2
  std::cout << (windowed_ok ? "[OK] 窗口均值 + 尾部冲刷与预期一致\n"
                            : "[MISMATCH] 有状态节点结果不符\n");
  return (ok && windowed_ok) ? 0 : 1;
}
