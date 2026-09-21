// 02_pipeline_speedup.cpp —— 流水线并行的收益模型：wall ≈ max(各阶段耗时) 而不是 Σ
//
// 模型：n 个元素、k 个等耗时阶段（单元素耗时 t）
//   串行   = n * k * t
//   流水线 = n * t          （阶段重叠，理想情况）
// 单元素处理只有几十纳秒时这个模型不成立 —— 队列开销（约百纳秒量级）会成为瓶颈，
// 那种场景请用 Batch(N) 摊薄，见 01_basics 与 README 的“性能特性”。
#include <utils/pipeline.hpp>

#include <chrono>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <ranges>
#include <string>

namespace pl = utils::pipeline;
using Clock = std::chrono::steady_clock;

namespace {

// 有依赖链的哈希混淆：单次调用是延迟受限的，防止 CPU 把多个元素重叠执行，
// 这样串行基线与流水线才是公平对比。
inline std::uint64_t burn(std::uint64_t seed, int rounds) {
  for (int i = 0; i < rounds; ++i) {
    seed ^= seed >> 33;
    seed *= 0xff51afd7ed558ccdULL;
    seed ^= seed >> 29;
    seed += 0x9e3779b97f4a7c15ULL;
  }
  return seed;
}

double ms_since(Clock::time_point t0) {
  return std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
}

// 校准：把每个阶段的单元素耗时调到约 target_us
int calibrate_rounds(double target_us) {
  constexpr int kProbe = 2'000;
  auto t0 = Clock::now();
  const std::uint64_t sink = burn(12345, kProbe);
  const double probe_us = ms_since(t0) * 1000.0;
  const double rounds = target_us / (probe_us / kProbe);
  std::cout << "calibration: " << std::setprecision(3) << (probe_us / kProbe) << " us/round -> "
            << static_cast<long>(rounds) << " rounds (~" << target_us << " us/item)"
            << "  [seed=" << sink << "]\n";
  return static_cast<int>(rounds);
}

}  // namespace

int main() {
  constexpr int kCount = 1'200;
  constexpr int kStages = 3;
  const int rounds = calibrate_rounds(150.0);

  // ---- 1) 串行基线：k 个阶段轮流在同一个线程里做完 ----
  auto t0 = Clock::now();
  std::uint64_t serial_sum = 0;
  for (int i = 0; i < kCount; ++i) {
    std::uint64_t value = static_cast<std::uint64_t>(i);
    for (int stage = 0; stage < kStages; ++stage) value = burn(value, rounds);
    serial_sum += value;
  }
  const double serial_ms = ms_since(t0);

  // ---- 2) 同样的工作拆成流水线：每个阶段一个线程 ----
  std::uint64_t pipeline_sum = 0;
  auto pipeline = pl::from_range(std::views::iota(0, kCount))
                  | pl::Map([rounds](int i) { return burn(static_cast<std::uint64_t>(i), rounds); })
                  | pl::Map([rounds](std::uint64_t v) { return burn(v, rounds); })
                  | pl::Map([rounds](std::uint64_t v) { return burn(v, rounds); })
                  | pl::Sink([&pipeline_sum](std::uint64_t v) { pipeline_sum += v; });

  const pl::Stats stats = pipeline.run();

  std::cout << '\n' << stats << '\n';
  std::cout << std::fixed << std::setprecision(2);
  std::cout << "serial   = " << serial_ms << " ms   (" << kStages << " stages x " << kCount
            << " items)\n";
  std::cout << "pipeline = " << stats.wall_ms << " ms   (overlap=" << stats.overlap() << "x)\n";
  std::cout << "speedup  = " << serial_ms / stats.wall_ms << "x\n\n";
  std::cout << "模型校验：Σ 各阶段 busy = " << stats.total_busy_ms()
            << " ms ≈ serial；墙钟 ≈ max(busy) + 填充/排空\n";
  if (const pl::NodeSnapshot* b = stats.bottleneck(); b != nullptr) {
    std::cout << "瓶颈阶段 " << b->name << " busy=" << b->busy_ms << " ms"
              << "  →  理论上限 speedup ≈ " << serial_ms / b->busy_ms << "x\n";
  }
  std::cout << (pipeline_sum == serial_sum ? "checksum OK\n" : "checksum MISMATCH\n");
  return pipeline_sum == serial_sum ? 0 : 1;
}
