// SPDX-License-Identifier: MIT
//
// 节点级统计：运行中可无锁读取（原子计数器），run() 结束后汇总成表。
// 埋点可以用 UTILS_PIPELINE_NO_STATS 整体关掉（见下）。
//
#pragma once

#include <atomic>
#include <cstdint>

#include "utils/pipeline/config.hpp"
#include <iomanip>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>

namespace utils::pipeline {

// 每个节点一份，独占 cache line，避免相邻节点互相“伪共享”。
struct alignas(64) NodeStats {
  std::string name;  // 构造时写一次，之后只读

  std::atomic<std::uint64_t> processed{0};  // 从上游取走的元素数
  std::atomic<std::uint64_t> emitted{0};    // 向下游投递的元素数
  std::atomic<std::uint64_t> dropped{0};    // 被丢弃的元素数（过滤 + skip + 溢出）
  std::atomic<std::uint64_t> overflow_events{0};  // 队列满被溢出策略触发的次数
  // 线程存活时长（含各种等待），收尾时写入一次；配合 started_ns 支持运行中观测
  std::atomic<std::uint64_t> active_ns{0};
  std::atomic<std::uint64_t> started_ns{0};  // 0 = 未启动或已结束
  std::atomic<std::uint64_t> blocked_ns{0};  // 因下游队列满而阻塞的时间 = 背压时间
  std::atomic<std::uint64_t> starved_ns{0};  // 因上游队列空而等待的时间 = 饥饿时间

  // busy = active - blocked - starved，即真正花在用户逻辑上的时间

  // 单写者优化：这些计数器只会被**本节点自己的线程**写（读方是监控线程），
  // 因此用 load+store 代替 fetch_add（RMW）：x86 上省掉 lock 前缀，热路径便宜数倍，
  // 且单写者下不会丢更新。每个元素每节点本来要付 2 次 RMW，实测这是最大的单项开销。
  void bump_processed(std::uint64_t n = 1) noexcept {
    if constexpr (!kStatsEnabled) {
      (void)n;
      return;
    }
    processed.store(processed.load(std::memory_order_relaxed) + n, std::memory_order_relaxed);
  }
  void bump_emitted(std::uint64_t n = 1) noexcept {
    if constexpr (!kStatsEnabled) {
      (void)n;
      return;
    }
    emitted.store(emitted.load(std::memory_order_relaxed) + n, std::memory_order_relaxed);
  }
  void bump_overflow(std::uint64_t n = 1) noexcept {
    overflow_events.store(overflow_events.load(std::memory_order_relaxed) + n,
                          std::memory_order_relaxed);
  }
  void bump_dropped(std::uint64_t n = 1) noexcept {
    if constexpr (!kStatsEnabled) {
      (void)n;
      return;
    }
    dropped.store(dropped.load(std::memory_order_relaxed) + n, std::memory_order_relaxed);
  }
};

// 一次快照（普通值，可跨线程安全传递/打印）。
struct NodeSnapshot {
  std::string name;
  std::uint64_t processed = 0;
  std::uint64_t emitted = 0;
  std::uint64_t dropped = 0;
  std::uint64_t overflow_events = 0;
  double busy_ms = 0.0;  // 用户代码耗时（已剔除等待队列的时间）
  double blocked_ms = 0.0;
  double starved_ms = 0.0;
  std::size_t queue_size = 0;
  std::size_t queue_capacity = 0;
  std::size_t queue_peak = 0;

  [[nodiscard]] double busy_seconds() const noexcept { return busy_ms / 1000.0; }
};

class Stats {
 public:
  std::vector<NodeSnapshot> nodes;  // 按流水线顺序排列
  double wall_ms = 0.0;             // 整条流水线从启动到全部线程退出的墙钟时间
  // 看门狗心跳救回来的次数：>0 说明发生过"门控漏发 notify"（极小概率），
  // 是"等待策略是否健康"的自检指标（见 README「等待策略」）
  std::uint64_t stall_recoveries = 0;
  bool stalled = false;  // 看门狗已判定卡死（此时 PipelineState 已 abort，wait() 将抛 StallError）
  std::uint64_t produced = 0;       // 源节点产出的元素数（稳定的“吞吐单位”）
  std::uint64_t consumed = 0;       // 末端节点消费的单位数（Batch 之后单位是批）

  [[nodiscard]] double wall_seconds() const noexcept { return wall_ms / 1000.0; }

  [[nodiscard]] double throughput_in() const noexcept {
    const double s = wall_seconds();
    return s > 0.0 ? static_cast<double>(produced) / s : 0.0;
  }

  [[nodiscard]] double throughput_out() const noexcept {
    const double s = wall_seconds();
    return s > 0.0 ? static_cast<double>(consumed) / s : 0.0;
  }

  [[nodiscard]] double total_busy_ms() const noexcept {
    double sum = 0.0;
    for (const auto& n : nodes) sum += n.busy_ms;
    return sum;
  }

  // 流水线重叠度（pipeline parallelism）：Σ 各节点忙时间 / 墙钟时间。
  // = 平均同时有几个阶段在工作；> 1 说明各阶段确实重叠了。
  // 同时它也是相对“完全串行执行”的加速比上界。
  [[nodiscard]] double overlap() const noexcept {
    const double s = wall_seconds();
    return s > 0.0 ? (total_busy_ms() / 1000.0) / s : 0.0;
  }

  [[nodiscard]] const NodeSnapshot* bottleneck() const noexcept {
    const NodeSnapshot* worst = nullptr;
    for (const auto& n : nodes) {
      if (worst == nullptr || n.busy_ms > worst->busy_ms) worst = &n;
    }
    return worst;
  }

  [[nodiscard]] std::string to_string() const {
    std::ostringstream os;
    os << std::fixed << std::setprecision(2);
    const int w_name = 16, w_num = 12;

    os << std::left << std::setw(w_name) << "node" << std::right << std::setw(w_num) << "in"
       << std::setw(w_num) << "out" << std::setw(w_num) << "dropped" << std::setw(w_num) << "busy_ms"
       << std::setw(w_num) << "blocked_ms" << std::setw(w_num) << "starved_ms" << std::setw(w_num)
       << "queue" << std::setw(w_num) << "peak" << '\n';
    os << std::string(w_name + 8 * w_num, '-') << '\n';

    for (const auto& n : nodes) {
      std::ostringstream q;
      q << n.queue_size << '/' << n.queue_capacity;
      os << std::left << std::setw(w_name) << n.name << std::right << std::setw(w_num)
         << n.processed << std::setw(w_num) << n.emitted << std::setw(w_num) << n.dropped
         << std::setw(w_num) << n.busy_ms << std::setw(w_num) << n.blocked_ms << std::setw(w_num)
         << n.starved_ms << std::setw(w_num) << q.str() << std::setw(w_num) << n.queue_peak << '\n';
    }

    os << std::string(w_name + 8 * w_num, '-') << '\n';
    if (stall_recoveries > 0) {
      os << "看门狗心跳救回 " << stall_recoveries << " 次（门控漏发 notify，已自愈）\n";
    }
    if constexpr (!kStatsEnabled) {
      os << "注意: 统计埋点已关闭（UTILS_PIPELINE_NO_STATS），各节点数值均为 0，只有墙钟时间有效\n";
    }
    os << "wall=" << wall_ms << " ms"
       << "  produced=" << produced << " (" << throughput_in() << "/s)"
       << "  consumed=" << consumed << " (" << throughput_out() << "/s)"
       << "  overlap=" << overlap() << "x";
    if (const NodeSnapshot* b = bottleneck(); b != nullptr && b->busy_ms > 0.0) {
      os << "  bottleneck=" << b->name;
    }
    os << '\n';
    return os.str();
  }
};

inline std::ostream& operator<<(std::ostream& os, const Stats& s) { return os << s.to_string(); }

}  // namespace utils::pipeline
