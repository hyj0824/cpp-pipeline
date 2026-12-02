// SPDX-License-Identifier: MIT
//
// vs_taskflow.cpp —— 「严格串行（端到端保序）流水线」的横向对照基准
//
// 参加对比的实现（默认都是 4 个计算阶段 + 1 个"产生"环节，共 5 个并行单元）：
//
//   serial        单线程全串行循环（基准线，1 线程）
//                 —— 算加速比；也用它的 checksum 校验所有引擎确实做了同样的计算
//   ours          utils::pipeline：from_range | 3×Map | Sink(第 4 级计算 + 消费)
//                 5 个节点线程、节点间无锁 SPSC 有界队列、端到端保序
//   ours_batch    utils::pipeline + 源之后 Batch(n)（README 推荐的低开销用法）
//   taskflow      Taskflow v4 ScalablePipeline，全部 PipeType::SERIAL
//                 （Taskflow 里 SERIAL pipe 同样是"逐级按 token 顺序执行"，
//                   所以它也是保序的 —— 这才是与本库语义等价的配置）
//   tbb           oneTBB parallel_pipeline，全部 filter_mode::serial_in_order
//
// 公平性要点：
//   * 所有引擎调用同一个 work()，迭代次数由同一份校准得出 ⇒ checksum 必须相同；
//     不一致会明确报出来（说明某个引擎少算/多算了）。
//   * "产生"环节也占一个并行单元：本库是一根源线程，TF/TBB 是第 0 级。
//   * 每轮里各引擎轮流跑（round-robin），把频率/热漂移均摊到所有引擎。
//   * Taskflow / TBB 的"在飞 token 数"可调（--tf-lines / --tbb-tokens），
//     默认给它们各自最有利的配置，sweep 的结果见 benchmarks/vs-taskflow.md。
//
// 关于"加速比"的一个坑（本基准用多核校准来量化它）：
//   单线程跑时 CPU 可以冲到最高频率，多个核同时忙时全核频率会明显下降。
//   所以"相对单线程串行的加速比"会系统性低估所有流水线实现（包括 Taskflow）。
//   程序启动时会分别做 1 线程 / N 线程的 work() 校准，把两边的 ns/iter 都打印出来。
//
// 用法：
//   taskset -c 0,2,4,6,8,10,12,14 ./vs_taskflow [--runs N] [--detail] [--only name]
//                                                  [--scale F] [--tf-lines N]
//                                                  [--tf-workers N] [--tbb-tokens N] [--sweep]
//
#include <utils/pipeline.hpp>

#include <taskflow/algorithm/pipeline.hpp>
#include <taskflow/taskflow.hpp>

#if defined(UTILS_BENCH_HAVE_TBB)
#include <tbb/global_control.h>
#include <tbb/parallel_pipeline.h>
#endif

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <vector>

namespace pl = utils::pipeline;
using Clock = std::chrono::steady_clock;

namespace {

#if defined(_MSC_VER)
#define BENCH_NOINLINE __declspec(noinline)
#else
#define BENCH_NOINLINE __attribute__((noinline))
#endif

constexpr std::size_t kStages = 4;             // 计算阶段数（不含"产生"）
constexpr std::size_t kUnits = kStages + 1;    // 并行单元数：产生 + 4 级（最后一级含消费）

struct Item {
  std::uint64_t seq = 0;  // 原始下标，用来检查端到端顺序
  std::uint64_t val = 0;  // 载荷，各级计算只改这个字段
};

// 所有引擎共用的工作函数：同样 iters ⇒ 同样的计算量。
BENCH_NOINLINE std::uint64_t work(std::uint64_t x, std::uint64_t iters) noexcept {
  for (std::uint64_t i = 0; i < iters; ++i) {
    x = x * 0x9E3779B97F4A7C15ull + 0xBF58476D1CE4E5B9ull;
    x ^= x >> 31;
  }
  return x;
}

double ms_between(Clock::time_point a, Clock::time_point b) {
  return std::chrono::duration<double, std::milli>(b - a).count();
}

// 汇侧：检查顺序是否严格递增 + 累加 checksum（顺便防止计算被优化掉）
struct Sink {
  std::uint64_t expect = 0;
  std::uint64_t checksum = 0;
  std::uint64_t violations = 0;  // "到达顺序 != seq 递增" 的次数
  std::uint64_t consumed = 0;

  void operator()(const Item& it) noexcept {
    if (it.seq != expect) ++violations;
    expect = it.seq + 1;
    checksum += it.val;
    ++consumed;
  }
};

struct Outcome {
  double wall_ms = 0.0;
  std::uint64_t checksum = 0;
  std::uint64_t violations = 0;
  std::uint64_t consumed = 0;
};

// ---------------------------------------------------------------------------
// 场景
// ---------------------------------------------------------------------------
struct Scenario {
  const char* name;
  std::size_t items;
  std::array<double, kStages> stage_ns;  // 每级的计算量（纳秒）
};

const std::array<Scenario, 5> kScenarios{{
    // 纯交接开销：计算量为 0，测的就是"机制本身"的每元素成本
    {"overhead", 400'000, {0.0, 0.0, 0.0, 0.0}},
    // 微计算：流水线的经典负优化区（README 里那张表说的就是这个区间）
    {"fine", 1'000'000, {100.0, 100.0, 100.0, 100.0}},
    // 中等：每级 2µs ≈ 数据搬运 + 少量处理
    {"medium", 20'000, {2000.0, 2000.0, 2000.0, 2000.0}},
    // 粗计算：每级 20µs，流水线理想区
    {"coarse", 2'000, {20000.0, 20000.0, 20000.0, 20000.0}},
    // 不均衡：瓶颈在第 1 级（20µs），其余 1µs —— 看背压是否被正确摊掉
    {"unbalanced", 2'000, {20000.0, 1000.0, 1000.0, 1000.0}},
}};

// 批大小：既要摊薄交接，又要给流水线留出足够的并发单位（≥ 32 批）
std::size_t batch_for(std::size_t items) {
  return std::min<std::size_t>(1024, std::max<std::size_t>(64, items / 32));
}

// ---------------------------------------------------------------------------
// 校准：单线程 / 多线程各测一次 work() 的 ns/iter
// ---------------------------------------------------------------------------
constexpr std::uint64_t kCalibIters = 3'000'000;

double calibrate_single() {
  volatile std::uint64_t guard = 0;
  std::uint64_t x = 0x1234567;
  x = work(x, 200'000);  // 预热
  const auto t0 = Clock::now();
  x = work(x, kCalibIters);
  const auto t1 = Clock::now();
  guard = x;
  (void)guard;
  return ms_between(t0, t1) * 1e6 / static_cast<double>(kCalibIters);
}

// 同时跑 threads 个线程，各自测自己的 ns/iter，返回 {中位数, 最大值}
double calibrate_parallel(std::size_t threads, double* median_out) {
  std::vector<double> rates(threads, 0.0);
  std::vector<std::thread> pool;
  std::atomic<int> ready{0};
  std::atomic<bool> go{false};
  pool.reserve(threads);
  for (std::size_t i = 0; i < threads; ++i) {
    pool.emplace_back([&, i] {
      volatile std::uint64_t guard = 0;
      std::uint64_t x = 0x9e3779b9 + i;
      x = work(x, 100'000);  // 预热
      ready.fetch_add(1);
      while (!go.load(std::memory_order_acquire)) {
      }
      const auto t0 = Clock::now();
      x = work(x, kCalibIters);
      const auto t1 = Clock::now();
      guard = x;
      (void)guard;
      rates[i] = ms_between(t0, t1) * 1e6 / static_cast<double>(kCalibIters);
    });
  }
  while (ready.load() != static_cast<int>(threads)) {
  }
  go.store(true, std::memory_order_release);
  for (auto& t : pool) t.join();
  std::vector<double> sorted = rates;
  std::sort(sorted.begin(), sorted.end());
  *median_out = sorted[sorted.size() / 2];
  return sorted.back();
}

std::array<std::uint64_t, kStages> iters_for(const Scenario& sc, double ns_per_iter) {
  std::array<std::uint64_t, kStages> it{};
  for (std::size_t s = 0; s < kStages; ++s) {
    it[s] = (sc.stage_ns[s] <= 0.0)
                ? 0
                : std::max<std::uint64_t>(
                      1, static_cast<std::uint64_t>(std::llround(sc.stage_ns[s] / ns_per_iter)));
  }
  return it;
}

// ---------------------------------------------------------------------------
// 引擎 1：单线程串行（基准线）
// ---------------------------------------------------------------------------
Outcome run_serial(const std::vector<Item>& items, const std::array<std::uint64_t, kStages>& it) {
  Sink sink;
  const auto t0 = Clock::now();
  for (const Item& src : items) {
    Item x = src;
    for (std::size_t s = 0; s < kStages; ++s) x.val = work(x.val, it[s]);
    sink(x);
  }
  const auto t1 = Clock::now();
  return {ms_between(t0, t1), sink.checksum, sink.violations, sink.consumed};
}

// ---------------------------------------------------------------------------
// 引擎 2/3：utils::pipeline（batch == 0 时逐元素；否则源之后先打包）
// ---------------------------------------------------------------------------
Outcome run_ours(const std::vector<Item>& items, const std::array<std::uint64_t, kStages>& it,
                 std::size_t batch) {
  Sink sink;
  const auto t0 = Clock::now();
  if (batch == 0) {
    auto pipeline = pl::from_range(items) |
                    pl::Map([&](Item x) { x.val = work(x.val, it[0]); return x; }) |
                    pl::Map([&](Item x) { x.val = work(x.val, it[1]); return x; }) |
                    pl::Map([&](Item x) { x.val = work(x.val, it[2]); return x; }) |
                    pl::Sink([&](Item x) {
                      x.val = work(x.val, it[3]);
                      sink(x);
                    });
    (void)pipeline.run();
  } else {
    // 批处理版：每级拿到一批，批内自己循环 —— 源之后的交接被摊薄到 1/n
    auto stage = [&](std::size_t s) {
      return pl::custom([&, s](pl::NodeContext<std::vector<Item>, std::vector<Item>>& ctx) {
        while (auto chunk = ctx.next()) {
          for (Item& x : *chunk) x.val = work(x.val, it[s]);
          if (!ctx.emit(std::move(*chunk))) return;
        }
      });
    };
    auto pipeline = pl::from_range(items) | pl::Batch(batch) | stage(0) | stage(1) | stage(2) |
                    pl::Sink([&](std::vector<Item> chunk) {
                      for (Item& x : chunk) {
                        x.val = work(x.val, it[3]);
                        sink(x);
                      }
                    });
    (void)pipeline.run();
  }
  const auto t1 = Clock::now();
  return {ms_between(t0, t1), sink.checksum, sink.violations, sink.consumed};
}

// ---------------------------------------------------------------------------
// 引擎 4：Taskflow v4 ScalablePipeline，全 SERIAL pipe
//
// lines = 同时在飞的最大 token 数。每级 SERIAL 保证"按 token 顺序、逐条执行"，
// 所以端到端保序（harness 会实测 violations 验证）。
// ---------------------------------------------------------------------------
Outcome run_taskflow(const std::vector<Item>& items, const std::array<std::uint64_t, kStages>& it,
                     tf::Executor& executor, std::size_t lines) {
  Sink sink;
  // 每条 line 一个缓冲：槽 0 由"产生"级写，之后逐级传递
  std::vector<std::array<Item, kStages + 1>> buffer(lines);

  std::vector<tf::Pipe<std::function<void(tf::Pipeflow&)>>> pipes;
  pipes.reserve(kUnits);

  // 第 0 级：产生（token 顺序 = 元素顺序）
  pipes.emplace_back(tf::PipeType::SERIAL, [&](tf::Pipeflow& pf) {
    if (pf.token() >= items.size()) {
      pf.stop();
      return;
    }
    buffer[pf.line()][0] = items[pf.token()];
  });

  // 第 1..kStages 级：计算；最后一级顺带消费
  for (std::size_t s = 0; s < kStages; ++s) {
    pipes.emplace_back(tf::PipeType::SERIAL, [&, s](tf::Pipeflow& pf) {
      Item x = buffer[pf.line()][s];
      x.val = work(x.val, it[s]);
      if (s + 1 == kStages) {
        sink(x);
      } else {
        buffer[pf.line()][s + 1] = x;
      }
    });
  }

  tf::Taskflow taskflow;
  tf::ScalablePipeline<decltype(pipes)::iterator> pipeline(lines, pipes.begin(), pipes.end());
  taskflow.composed_of(pipeline).name("pipeline");

  const auto t0 = Clock::now();
  executor.run(taskflow).wait();
  const auto t1 = Clock::now();
  return {ms_between(t0, t1), sink.checksum, sink.violations, sink.consumed};
}

// ---------------------------------------------------------------------------
// 引擎 5：oneTBB parallel_pipeline，全 serial_in_order 滤波级
// （线程数由 main 里的 global_control 限成 kUnits）
// ---------------------------------------------------------------------------
Outcome run_tbb(const std::vector<Item>& items, const std::array<std::uint64_t, kStages>& it,
                std::size_t tokens) {
  Sink sink;
#if defined(UTILS_BENCH_HAVE_TBB)
  std::size_t next = 0;
  const auto t0 = Clock::now();
  tbb::parallel_pipeline(
      tokens,
      tbb::make_filter<void, Item>(tbb::filter_mode::serial_in_order,
                                   [&](tbb::flow_control& fc) -> Item {
                                     if (next >= items.size()) {
                                       fc.stop();
                                       return Item{};
                                     }
                                     return items[next++];
                                   }) &
          tbb::make_filter<Item, Item>(tbb::filter_mode::serial_in_order,
                                       [&](Item x) {
                                         x.val = work(x.val, it[0]);
                                         return x;
                                       }) &
          tbb::make_filter<Item, Item>(tbb::filter_mode::serial_in_order,
                                       [&](Item x) {
                                         x.val = work(x.val, it[1]);
                                         return x;
                                       }) &
          tbb::make_filter<Item, Item>(tbb::filter_mode::serial_in_order,
                                       [&](Item x) {
                                         x.val = work(x.val, it[2]);
                                         return x;
                                       }) &
          tbb::make_filter<Item, void>(tbb::filter_mode::serial_in_order, [&](Item x) {
            x.val = work(x.val, it[3]);
            sink(x);
          }));
  const auto t1 = Clock::now();
  return {ms_between(t0, t1), sink.checksum, sink.violations, sink.consumed};
#else
  (void)items;
  (void)it;
  (void)tokens;
  return {};
#endif
}

// ---------------------------------------------------------------------------
// 驱动
// ---------------------------------------------------------------------------
struct Options {
  int runs = 5;
  bool detail = false;
  bool sweep = false;
  std::string only;
  double items_scale = 1.0;
  std::size_t tf_lines = 40;   // Taskflow 最优配置（扫参见 vs-taskflow.md）
  std::size_t tf_workers = kUnits;
  std::size_t tbb_tokens = 40;  // 同理，TBB 的在飞 token 数
};

struct Engine {
  std::string name;
  std::function<Outcome()> run;
};

std::vector<Item> make_items(std::size_t n) {
  std::vector<Item> items(n);
  for (std::size_t i = 0; i < n; ++i) items[i] = Item{static_cast<std::uint64_t>(i), i + 1};
  return items;
}

struct Row {
  std::string engine;
  double median_ms = 0.0;
  double min_ms = 0.0;
  Outcome out;
};

double median_of(std::vector<double> v) {
  if (v.empty()) return 0.0;
  std::sort(v.begin(), v.end());
  return v[v.size() / 2];
}

std::vector<Engine> build_engines(const std::vector<Item>& items,
                                  const std::array<std::uint64_t, kStages>& it, std::size_t batch,
                                  tf::Executor& tf_exec, const Options& opt) {
  std::vector<Engine> engines;
  engines.push_back({"serial", [&] { return run_serial(items, it); }});
  engines.push_back({"ours", [&] { return run_ours(items, it, 0); }});
  engines.push_back({"ours_batch(" + std::to_string(batch) + ")",
                     [&, batch] { return run_ours(items, it, batch); }});
  engines.push_back({"taskflow(L=" + std::to_string(opt.tf_lines) + ")",
                     [&, lines = opt.tf_lines] { return run_taskflow(items, it, tf_exec, lines); }});
  engines.push_back({"tbb(tok=" + std::to_string(opt.tbb_tokens) + ")",
                     [&, tokens = opt.tbb_tokens] { return run_tbb(items, it, tokens); }});
  if (opt.sweep) {
    // "在飞 token 数"的敏感性：给成熟方案一个找出最优配置的机会
    for (std::size_t lines : {std::size_t{5}, std::size_t{20}, std::size_t{40}}) {
      if (lines == opt.tf_lines) continue;
      engines.push_back({"taskflow(L=" + std::to_string(lines) + ")",
                         [&, lines] { return run_taskflow(items, it, tf_exec, lines); }});
    }
    for (std::size_t tokens : {std::size_t{10}, std::size_t{20}, std::size_t{40}}) {
      if (tokens == opt.tbb_tokens) continue;
      engines.push_back({"tbb(tok=" + std::to_string(tokens) + ")",
                         [&, tokens] { return run_tbb(items, it, tokens); }});
    }
    for (std::size_t b : {std::size_t{64}, std::size_t{256}}) {
      if (b == batch) continue;
      engines.push_back({"ours_batch(" + std::to_string(b) + ")",
                         [&, b] { return run_ours(items, it, b); }});
    }
  }
  return engines;
}

std::vector<Row> run_scenario(const Scenario& sc, const std::array<std::uint64_t, kStages>& it,
                              const Options& opt, tf::Executor& tf_exec) {
  const std::size_t n = static_cast<std::size_t>(
      std::llround(static_cast<double>(sc.items) * opt.items_scale));
  const std::vector<Item> items = make_items(n);
  const std::size_t batch = batch_for(n);
  std::vector<Engine> engines = build_engines(items, it, batch, tf_exec, opt);

  std::vector<std::vector<double>> walls(engines.size());
  std::vector<Outcome> last(engines.size());

  for (auto& e : engines) (void)e.run();  // 预热
  for (int r = 0; r < opt.runs; ++r) {
    for (std::size_t i = 0; i < engines.size(); ++i) {
      Outcome o = engines[i].run();
      walls[i].push_back(o.wall_ms);
      last[i] = o;
    }
  }

  std::vector<Row> rows;
  rows.reserve(engines.size());
  for (std::size_t i = 0; i < engines.size(); ++i) {
    rows.push_back(Row{engines[i].name, median_of(walls[i]),
                       *std::min_element(walls[i].begin(), walls[i].end()), last[i]});
  }
  return rows;
}

void print_scenario_header(const Scenario& sc, const std::array<std::uint64_t, kStages>& it,
                           std::size_t n) {
  const double total = sc.stage_ns[0] + sc.stage_ns[1] + sc.stage_ns[2] + sc.stage_ns[3];
  const double bottleneck = *std::max_element(sc.stage_ns.begin(), sc.stage_ns.end());
  std::printf("\n=== %s: %zu items, 4 stages x [", sc.name, n);
  for (std::size_t s = 0; s < kStages; ++s) {
    std::printf("%s%.0fns", s == 0 ? "" : ", ", sc.stage_ns[s]);
  }
  std::printf("] ===\n");
  std::printf("    迭代数 [");
  for (std::size_t s = 0; s < kStages; ++s) {
    std::printf("%s%llu", s == 0 ? "" : ", ", static_cast<unsigned long long>(it[s]));
  }
  std::printf("]  串行口径 %.0f ns/item  流水线上界 %.2fx\n", total,
              total / std::max(bottleneck, 1e-9));
}

void print_rows(const std::vector<Row>& rows, std::size_t n_items, double speedup_bound) {
  const double serial_median =
      (!rows.empty() && rows[0].engine == "serial") ? rows[0].median_ms : 0.0;
  std::printf("    %-20s %10s %10s %11s %9s %8s %10s\n", "engine", "median", "min", "ns/item",
              "speedup", "violat.", "consumed");
  std::printf("    %s\n", std::string(86, '-').c_str());
  for (const Row& r : rows) {
    const double ns_per_item =
        (n_items != 0) ? r.median_ms * 1e6 / static_cast<double>(n_items) : 0.0;
    const double speedup =
        (r.median_ms > 0.0 && serial_median > 0.0) ? serial_median / r.median_ms : 0.0;
    std::printf("    %-20s %9.2fms %9.2fms %10.1f %8.2fx %9llu %10llu\n", r.engine.c_str(),
                r.median_ms, r.min_ms, ns_per_item, speedup,
                static_cast<unsigned long long>(r.out.violations),
                static_cast<unsigned long long>(r.out.consumed));
  }
  if (serial_median > 0.0 && speedup_bound > 0.0) {
    // 参照点：阶段完全重叠、且瓶颈级保持单线程速度时的墙钟
    //   = 串行 / (Σ各级 / 最慢一级)
    // 实际会比它高一些，因为多核同时忙时全核频率低于单线程（见开头校准行）。
    std::printf("    参照: 理想墙钟 = serial/%.2f = %.1f ms（多核降频会让实际可达值更高）\n",
                speedup_bound, serial_median / speedup_bound);
  }
}

}  // namespace

int main(int argc, char** argv) {
  Options opt;
  for (int i = 1; i < argc; ++i) {
    const std::string a = argv[i];
    if (a == "--runs" && i + 1 < argc) {
      opt.runs = std::atoi(argv[++i]);
    } else if (a == "--detail") {
      opt.detail = true;
    } else if (a == "--sweep") {
      opt.sweep = true;
    } else if (a == "--only" && i + 1 < argc) {
      opt.only = argv[++i];
    } else if (a == "--scale" && i + 1 < argc) {
      opt.items_scale = std::atof(argv[++i]);
    } else if (a == "--tf-lines" && i + 1 < argc) {
      opt.tf_lines = static_cast<std::size_t>(std::atoi(argv[++i]));
    } else if (a == "--tf-workers" && i + 1 < argc) {
      opt.tf_workers = static_cast<std::size_t>(std::atoi(argv[++i]));
    } else if (a == "--tbb-tokens" && i + 1 < argc) {
      opt.tbb_tokens = static_cast<std::size_t>(std::atoi(argv[++i]));
    } else {
      std::printf("usage: %s [--runs N] [--only scenario] [--scale F] [--detail] [--sweep]\n"
                  "          [--tf-lines N] [--tf-workers N] [--tbb-tokens N]\n",
                  argv[0]);
      return 1;
    }
  }

  const double ns_single = calibrate_single();
  double ns_parallel_median = 0.0;
  const double ns_parallel = calibrate_parallel(opt.tf_workers, &ns_parallel_median);

  std::printf("utils::pipeline vs Taskflow/TBB —— 严格串行（保序）流水线对照\n");
  std::printf("build: %s, UTILS_PIPELINE_NO_STATS=%s, TBB=%s, runs=%d, tf_lines=%zu, tf_workers=%zu\n",
#if defined(__GNUC__) && !defined(__clang__)
              "g++",
#elif defined(__clang__)
              "clang++",
#else
              "other",
#endif
#if defined(UTILS_PIPELINE_NO_STATS)
              "ON（本库统计埋点关闭）",
#else
              "off",
#endif
#if defined(UTILS_BENCH_HAVE_TBB)
              "yes",
#else
              "no",
#endif
              opt.runs, opt.tf_lines, opt.tf_workers);
  std::printf("work() 校准: 1 线程 %.3f ns/iter, %zu 线程 中位 %.3f / 最慢 %.3f ns/iter（%.2fx —— 全核降频）\n",
              ns_single, opt.tf_workers, ns_parallel_median, ns_parallel,
              ns_parallel / ns_single);

  tf::Executor tf_exec(opt.tf_workers);

#if defined(UTILS_BENCH_HAVE_TBB)
  // 让 TBB 用与其它引擎相同的线程数（否则它会按机器核数开线程）
  tbb::global_control tbb_gc(tbb::global_control::max_allowed_parallelism, kUnits);
#endif

  for (const Scenario& sc : kScenarios) {
    if (!opt.only.empty() && opt.only != sc.name) continue;
    const auto it = iters_for(sc, ns_single);
    const std::size_t n = static_cast<std::size_t>(
        std::llround(static_cast<double>(sc.items) * opt.items_scale));
    print_scenario_header(sc, it, n);
    const std::vector<Row> rows = run_scenario(sc, it, opt, tf_exec);
    const double total_ns = sc.stage_ns[0] + sc.stage_ns[1] + sc.stage_ns[2] + sc.stage_ns[3];
    const double bottleneck_ns = *std::max_element(sc.stage_ns.begin(), sc.stage_ns.end());
    print_rows(rows, n, bottleneck_ns > 0.0 ? total_ns / bottleneck_ns : 0.0);

    // checksum 一致性：所有引擎必须做了同样多的计算
    std::uint64_t ref = rows.empty() ? 0 : rows[0].out.checksum;
    for (const Row& r : rows) {
      if (r.out.checksum != ref && r.out.consumed != 0) {
        std::printf("    !! checksum 不一致: %s (%llu) != %llu —— 该引擎没做同样的计算\n",
                    r.engine.c_str(), static_cast<unsigned long long>(r.out.checksum),
                    static_cast<unsigned long long>(ref));
      }
    }

    if (opt.detail && std::string(sc.name) == "coarse") {
      std::printf("\n    --- ours(coarse) 节点统计（这是 Taskflow/TBB 没有的逐级可观测性）---\n");
      const std::vector<Item> items = make_items(n);
      auto pipeline = pl::from_range(items) |
                      pl::Map([&](Item x) { x.val = work(x.val, it[0]); return x; }) |
                      pl::Map([&](Item x) { x.val = work(x.val, it[1]); return x; }) |
                      pl::Map([&](Item x) { x.val = work(x.val, it[2]); return x; }) |
                      pl::Sink([&](Item x) { x.val = work(x.val, it[3]); });
      const pl::Stats stats = pipeline.run();
      std::printf("%s", stats.to_string().c_str());
    }
  }

  // 每实例线程启动成本：本库每次 run() 都要起 kUnits 根线程（Taskflow/TBB 复用线程池）
  {
    const std::vector<Item> one = make_items(1);
    const std::array<std::uint64_t, kStages> zero{};
    double best = 1e18;
    for (int r = 0; r < 5; ++r) best = std::min(best, run_ours(one, zero, 0).wall_ms);
    std::printf("\n参考: ours 在 1 个元素时的墙钟 = %.3f ms（≈ 线程创建+回收的固定成本）\n", best);
  }
  return 0;
}
