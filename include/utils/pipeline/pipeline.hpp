// SPDX-License-Identifier: MIT
//
// 组装层：Stage<T> / operator| / Pipeline
//
//   auto stats = (make_pipeline(from_range(v))
//                 | Map(f)
//                 | Filter(pred)
//                 | Batch(1024)
//                 | Sink(consume)).run();
//
// 组装期只做类型推导与建图，run() 才启动线程。
// 拓扑严格串联：node0 -> queue -> node1 -> queue -> ... -> sink，
// 于是每条队列恰有一个生产者和一个消费者，端到端顺序天然保持。
//
#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <concepts>
#include <cstddef>
#include <exception>
#include <memory>
#include <ranges>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "utils/pipeline/core.hpp"
#include "utils/pipeline/nodes.hpp"

namespace utils::pipeline {

class Pipeline;

// 非终端阶段：知道自己的输出类型 Out，持有从源到当前节点的整条链。
template <class Out>
class Stage {
 public:
  using output_type = Out;

  Stage(std::shared_ptr<PipelineState> state, std::shared_ptr<Channel<Out>> out,
        std::vector<std::shared_ptr<NodeBase>> nodes)
      : state_(std::move(state)), out_(std::move(out)), nodes_(std::move(nodes)) {}

  // 供库内部使用
  std::shared_ptr<PipelineState> state_;
  std::shared_ptr<Channel<Out>> out_;
  std::vector<std::shared_ptr<NodeBase>> nodes_;
};

// ---------------------------------------------------------------------------
// Pipeline：一条已经接好汇节点的流水线，可 start()/wait()/run()
// ---------------------------------------------------------------------------
class Pipeline {
 public:
  Pipeline(std::shared_ptr<PipelineState> state, std::vector<std::shared_ptr<NodeBase>> nodes)
      : state_(std::move(state)), nodes_(std::move(nodes)) {}

  Pipeline(Pipeline&&) noexcept = default;
  Pipeline& operator=(Pipeline&&) noexcept = default;
  Pipeline(const Pipeline&) = delete;
  Pipeline& operator=(const Pipeline&) = delete;

  // 析构即 join：即使忘了 wait() 也不会漏线程。
  ~Pipeline() { join_all(); }

  // 启动所有节点线程（每个节点一个），立即返回。
  void start() {
    if (started_) throw std::logic_error("Pipeline: 同一条流水线只能启动一次");
    started_ = true;
    t0_ = Clock::now();
    try {
      for (auto& node : nodes_) node->start();
      watchdog_ = std::jthread([this] { watchdog_loop(); });
    } catch (...) {
      // 线程创建失败等：让已经跑起来的节点尽快退出，避免析构时死等
      state_->fail(std::current_exception());
      join_all();
      throw;
    }
  }

  // 等待流水线自然结束；若某节点抛过异常，在这里重新抛出。
  void wait() {
    join_all();
    if (started_ && !joined_) {
      t1_ = Clock::now();
      joined_ = true;
    }
    state_->rethrow_if_failed();
  }

  // 最常用的一步到位：启动 -> 等待 -> 异常传播 -> 返回统计。
  [[nodiscard]] Stats run() {
    start();
    wait();
    return snapshot();
  }

  // 运行中也能调用，用于在线观测。
  [[nodiscard]] Stats snapshot() const {
    Stats stats;
    stats.nodes.reserve(nodes_.size());
    for (const auto& node : nodes_) stats.nodes.push_back(node->snapshot());
    if (started_) {
      const Clock::time_point end = joined_ ? t1_ : Clock::now();
      stats.wall_ms = std::chrono::duration<double, std::milli>(end - t0_).count();
    }
    if (!stats.nodes.empty()) {
      stats.produced = stats.nodes.front().emitted;
      stats.consumed = stats.nodes.back().processed;
    }
    stats.stall_recoveries = stall_recoveries_.load(std::memory_order_relaxed);
    stats.stalled = stalled_flag_.load(std::memory_order_relaxed);
    return stats;
  }

  [[nodiscard]] std::size_t node_count() const noexcept { return nodes_.size(); }

  // 看门狗阈值（毫秒）：0 = 自适应（默认，见上面的说明），>0 = 固定阈值。
  Pipeline& stall_limit(std::chrono::milliseconds limit) & noexcept {
    stall_limit_ms_ = limit.count();
    return *this;
  }
  // 关掉看门狗（不再心跳、也不再判定卡死）
  Pipeline& watchdog(bool enabled) & noexcept {
    watchdog_enabled_ = enabled;
    return *this;
  }
  // 心跳救回的次数：>0 说明发生过"门控漏发 notify"并被自愈
  [[nodiscard]] std::uint64_t stall_recoveries() const noexcept {
    return stall_recoveries_.load(std::memory_order_relaxed);
  }
  // 看门狗是否已经判定卡死（判定后 PipelineState 已 abort；卡在用户代码里的节点
  // 无法被抢占，所以 wait() 还要等它自己返回，但不会永久挂死）
  [[nodiscard]] bool stalled() const noexcept { return stalled_flag_.load(std::memory_order_relaxed); }

  // 所有节点线程是否都已退出（不需要先 wait，可在监控循环里轮询）
  [[nodiscard]] bool finished() const noexcept {
    if (!started_) return false;
    for (const auto& node : nodes_) {
      if (!node->finished()) return false;
    }
    return true;
  }

 private:
  void join_all() noexcept {
    for (auto& node : nodes_) node->join();
    if (watchdog_.joinable()) watchdog_.join();
  }

  // --------------------------------------------------------------------
  // 看门狗（P0′）：无超时等待的唯一风险是"门控漏发 notify"（极小概率）
  // 以及节点自身卡住（驱动挂死、用户代码死循环）。这里做两件事：
  //   ① 无进展超过阈值 → heartbeat()：翻转所有队列的心跳位，睡着的等待者
  //      全部醒来重查谓词。漏唤醒因此自愈，且**没有**任何"每次等待的超时"。
  //   ② 心跳后仍无进展，且某个节点的 busy 在这段时间里持续增长（它在烧 CPU
  //      却没有产出）→ 判定真卡死，带诊断 abort（StallError）。
  //      如果所有节点都在等待，则视为"合法空闲"（例如等外部相机数据）或用户
  //      自身的逻辑死锁 —— 不 abort，只继续观察。
  // 阈值自适应：max(kMinStallMs, kStallMultiplier × 最慢阶段的单元素 busy)，
  // 也可用 stall_limit(ms) 固定、watchdog(false) 关闭。
  // 注意：UTILS_PIPELINE_NO_STATS 下 busy 恒为 0 ⇒ 只剩 ①（心跳兜底），不会 abort。
  // --------------------------------------------------------------------
  static constexpr std::int64_t kMinStallMs = 200;
  static constexpr double kStallMultiplier = 20.0;

  [[nodiscard]] std::vector<NodeSnapshot> node_snapshots() const {
    std::vector<NodeSnapshot> snaps;
    snaps.reserve(nodes_.size());
    for (const auto& node : nodes_) snaps.push_back(node->snapshot());
    return snaps;
  }

  [[nodiscard]] std::uint64_t total_progress() const noexcept {
    std::uint64_t total = 0;
    for (const auto& node : nodes_) total += node->progress();
    return total;
  }

  [[nodiscard]] bool nodes_finished() const noexcept {
    for (const auto& node : nodes_) {
      if (!node->finished()) return false;
    }
    return true;
  }

  [[nodiscard]] std::int64_t current_stall_limit_ms() const {
    if (stall_limit_ms_ > 0) return stall_limit_ms_;
    double worst_per_item_ms = 0.0;
    for (const auto& node : nodes_) {
      const NodeSnapshot snap = node->snapshot();
      if (snap.processed > 0) {
        worst_per_item_ms =
            std::max(worst_per_item_ms, snap.busy_ms / static_cast<double>(snap.processed));
      }
    }
    return static_cast<std::int64_t>(
        std::max<double>(kMinStallMs, kStallMultiplier * worst_per_item_ms));
  }

  // 卡死判据：**有活可干却不干** —— 输入队列里还有数据，但这一整个窗口里 processed 没有推进。
  // 这才是"下游/驱动不返回、用户代码死循环"的特征；若所有节点都在等待（队列都空），
  // 那是"等外部输入"的合法空闲，无法与用户自身的逻辑死锁区分，此时只心跳、不 abort。
  [[nodiscard]] static std::uint64_t activity_of(const NodeSnapshot& snap) noexcept {
    return snap.processed + snap.emitted;  // 源节点只有 emitted 会涨，因此两者都要看
  }

  [[nodiscard]] std::size_t find_stalled_node(const std::vector<NodeSnapshot>& snaps,
                                              const std::vector<std::uint64_t>& baseline) const {
    // 从下游往上游找：最后一个"有活可干却不干"的节点才是元凶（它上游的节点会被它顶住，
    // 同样表现为"有队列数据但不推进"）。源节点没有输入队列，它报的是自己的输出队列，
    // 所以必须从下游开始找。
    for (std::size_t i = snaps.size(); i-- > 0;) {
      if (snaps[i].queue_size > 0 && activity_of(snaps[i]) == baseline[i]) return i;
    }
    return snaps.size();
  }

  [[nodiscard]] std::string build_stall_report(std::size_t stalled,
                                               const std::vector<NodeSnapshot>& snaps,
                                               std::int64_t limit_ms) const {
    std::ostringstream os;
    if (stalled < snaps.size()) {
      os << "utils::pipeline 看门狗判定卡死：节点 \"" << nodes_[stalled]->name() << "\" 有 "
         << snaps[stalled].queue_size << " 条数据等着处理，但 " << limit_ms
         << " ms 内一条都没消费（busy=" << snaps[stalled].busy_ms << "ms）。\n"
         << "常见原因：该节点内部的下游调用没有返回（GPU、IO、锁），或用户代码死循环。\n";
    } else {
      os << "utils::pipeline 看门狗判定卡死：自驱动流水线连续 " << limit_ms
         << " ms 毫无进展（且没有任何节点处于「有活可干」状态）。\n"
         << "常见原因：源节点自身卡住（例如生成器里阻塞在读文件/网络上）。\n";
    }
    os << "各节点状态：\n";
    for (const auto& snap : snaps) {
      os << "  " << snap.name << ": in=" << snap.processed << " out=" << snap.emitted
         << " dropped=" << snap.dropped << " busy=" << snap.busy_ms
         << "ms blocked=" << snap.blocked_ms << "ms starved=" << snap.starved_ms
         << "ms queue=" << snap.queue_size << '/' << snap.queue_capacity << "\n";
    }
    return os.str();
  }

  void watchdog_loop() {
    if (!watchdog_enabled_) return;
    std::uint64_t last_total = total_progress();
    std::uint64_t last_change_ns = detail::now_ns();
    std::uint64_t recovery_deadline_ns = 0;
    std::vector<std::uint64_t> baseline = activity_of_snaps(node_snapshots());
    bool heartbeated = false;

    while (!nodes_finished()) {
      if (state_->failed()) return;  // 已经失败/中止：不再管
      const std::int64_t limit = current_stall_limit_ms();
      const auto period = std::chrono::milliseconds(
          std::max<std::int64_t>(2, std::min<std::int64_t>(limit / 4, 50)));
      std::this_thread::sleep_for(period);

      const std::uint64_t total = total_progress();
      const std::uint64_t now = detail::now_ns();
      if (total != last_total) {  // 有进展：复位观察窗口
        if (recovery_deadline_ns != 0) {  // 心跳之后恢复了 → 记一次"漏唤醒被救回"
          stall_recoveries_.fetch_add(1, std::memory_order_relaxed);
          recovery_deadline_ns = 0;
        }
        last_total = total;
        last_change_ns = now;
        baseline = activity_of_snaps(node_snapshots());
        heartbeated = false;
        continue;
      }
      if (recovery_deadline_ns != 0 && now > recovery_deadline_ns) {
        recovery_deadline_ns = 0;  // 心跳没救回来：不是漏唤醒
      }
      const std::uint64_t idle_ms = (now - last_change_ns) / 1'000'000ULL;
      if (idle_ms < static_cast<std::uint64_t>(limit)) continue;

      if (!heartbeated) {  // ① 心跳兜底（值一定变化 → 睡着的全部醒来重查谓词）
        state_->heartbeat();
        heartbeated = true;
        recovery_deadline_ns = now + static_cast<std::uint64_t>(limit) * 1'000'000ULL;
        last_change_ns = now;
        continue;
      }

      // ② 心跳无效：判断是否"有活可干却不干"
      const std::vector<NodeSnapshot> snaps = node_snapshots();
      const std::size_t stalled = find_stalled_node(snaps, baseline);
      last_change_ns = now;
      baseline = activity_of_snaps(snaps);
      // 有"有活不干"的节点 ⇒ 卡死；没有 ⇒ 全部在等输入：
      //   * 外部投喂 ⇒ 合法空闲，只心跳、不 abort
      //   * 自驱动   ⇒ 不可能全体无事可做，判定卡死（通常是源自身卡住）
      if (stalled < snaps.size() || !state_->external_input()) {
        stalled_flag_.store(true, std::memory_order_relaxed);
        state_->fail(std::make_exception_ptr(StallError(build_stall_report(stalled, snaps, limit))));
        return;
      }
    }
  }

  [[nodiscard]] static std::vector<std::uint64_t> activity_of_snaps(
      const std::vector<NodeSnapshot>& snaps) {
    std::vector<std::uint64_t> activity;
    activity.reserve(snaps.size());
    for (const auto& snap : snaps) activity.push_back(activity_of(snap));
    return activity;
  }

  std::shared_ptr<PipelineState> state_;
  std::vector<std::shared_ptr<NodeBase>> nodes_;
  Clock::time_point t0_{};
  Clock::time_point t1_{};
  bool started_ = false;
  bool joined_ = false;
  bool watchdog_enabled_ = true;
  std::int64_t stall_limit_ms_ = 0;  // 0 = 自适应
  std::atomic<std::uint64_t> stall_recoveries_{0};
  std::atomic<bool> stalled_flag_{false};
  std::jthread watchdog_;
};

// ---------------------------------------------------------------------------
// operator| ：把阶段接起来
// ---------------------------------------------------------------------------
namespace detail {

// 适配器（Map/Filter/... ）：自带 output_t<In>
template <class A, class In>
concept StageAdaptor = requires { typename A::template output_t<In>; };

// 汇适配器（Sink）：自带 sink_input_t<In>
template <class A, class In>
concept SinkAdaptor = requires { typename A::template sink_input_t<In>; };

}  // namespace detail

// 适配器 -> 中间节点
template <class In, class A>
  requires detail::StageAdaptor<A, In>
[[nodiscard]] auto operator|(Stage<In> stage, A adaptor) {
  using Out = typename A::template output_t<In>;
  const std::size_t capacity = detail::capacity_of(adaptor);
  auto out = stage.state_->template make_channel<Out>(capacity, detail::overflow_of(adaptor));
  auto node = adaptor.template build<In>(stage.out_, out, *stage.state_);

  auto nodes = std::move(stage.nodes_);
  nodes.push_back(std::move(node));
  return Stage<Out>{std::move(stage.state_), std::move(out), std::move(nodes)};
}

// 适配器 -> 汇节点（链终结）
template <class In, class A>
  requires detail::SinkAdaptor<A, In>
[[nodiscard]] Pipeline operator|(Stage<In> stage, A adaptor) {
  auto node = adaptor.template build<In>(stage.out_, *stage.state_);
  auto nodes = std::move(stage.nodes_);
  nodes.push_back(std::move(node));
  return Pipeline{std::move(stage.state_), std::move(nodes)};
}

// 自定义节点（带 input_type/output_type）-> 中间节点
template <class In, class N>
  requires TransformNode<N, In>
[[nodiscard]] auto operator|(Stage<In> stage, N node) {
  using Out = std::remove_cvref_t<typename N::output_type>;
  const std::size_t capacity = detail::capacity_of(node);
  const std::string label = detail::node_name_of<N>("node");
  auto out = stage.state_->template make_channel<Out>(capacity, detail::overflow_of(node));
  auto runner = std::make_shared<detail::TransformRunner<N, In, Out>>(
      std::move(node), stage.out_, out, stage.state_, label);

  auto nodes = std::move(stage.nodes_);
  nodes.push_back(std::move(runner));
  return Stage<Out>{std::move(stage.state_), std::move(out), std::move(nodes)};
}

// 自定义节点 -> 汇节点
template <class In, class N>
  requires SinkNode<N, In>
[[nodiscard]] Pipeline operator|(Stage<In> stage, N node) {
  const std::string label = detail::node_name_of<N>("sink");
  auto runner = std::make_shared<detail::SinkRunner<N, In>>(std::move(node), stage.out_,
                                                            stage.state_, label);
  auto nodes = std::move(stage.nodes_);
  nodes.push_back(std::move(runner));
  return Pipeline{std::move(stage.state_), std::move(nodes)};
}

// ---------------------------------------------------------------------------
// 造源
// ---------------------------------------------------------------------------
template <class S>
  requires SourceNode<S>
[[nodiscard]] Stage<std::remove_cvref_t<typename S::output_type>> make_pipeline(S source) {
  using T = std::remove_cvref_t<typename S::output_type>;
  const std::size_t capacity = detail::capacity_of(source);
  const Overflow policy = detail::overflow_of(source);
  const std::string label = detail::name_of(source, "source");

  auto state = std::make_shared<PipelineState>();
  auto out = state->template make_channel<T>(capacity, policy);
  auto runner = std::make_shared<detail::SourceRunner<S, T>>(std::move(source), out, state, label);
  return Stage<T>{std::move(state), std::move(out),
                  std::vector<std::shared_ptr<NodeBase>>{std::move(runner)}};
}

// range -> 源。左值容器按 view 引用（同 std::views 语义），右值容器接管所有权
//（依赖 libstdc++ 的 P2415R2 owning_view：GCC ≥ 12 才行；GCC 11 上右值会编译失败）。
// capacity 指定「源到下一级」这条队列的深度（背压档位；越小内存越省、越早传递压力）。
template <std::ranges::viewable_range R>
[[nodiscard]] auto from_range(R&& range, std::size_t capacity = default_capacity) {
  FromRange<std::ranges::views::all_t<R>> source{std::views::all(std::forward<R>(range))};
  source.cap(capacity);
  return make_pipeline(std::move(source));
}

// 回调 -> 源，回调返回 std::optional<T>，nullopt 表示结束。
template <class F>
[[nodiscard]] auto from_generator(F function, std::size_t capacity = default_capacity) {
  Generator<F> source{std::move(function)};
  source.cap(capacity);
  return make_pipeline(std::move(source));
}

// 外部投喂式源：返回 { 流水线首段, 投喂句柄 }。
// 投喂队列是 SPSC：send() 必须来自**单个** feeder 线程。
//   auto [head, feed] = make_channel_source<int>(256);
//   auto pipeline = std::move(head) | Map(f) | Sink(g);
//   pipeline.start();
//   feed.send(1); ...; feed.close();   // 析构也会自动 EOS
//   pipeline.wait();
// policy 作用于**投喂队列**（相机入口常用 Overflow::Conflate：永不阻塞、只留最新）；
// 源到下游那条边始终是默认的 Block。
template <class T>
[[nodiscard]] std::pair<Stage<T>, ChannelSender<T>> make_channel_source(
    std::size_t capacity = default_capacity, Overflow policy = Overflow::Block) {
  auto state = std::make_shared<PipelineState>();
  state->mark_external_input();  // 看门狗据此把"等外部数据"视为合法空闲
  auto feed = state->template make_channel<T>(capacity, policy);  // 上游投喂队列（SPSC）
  auto out = state->template make_channel<T>(capacity);   // 本源到下游的队列（SPSC）
  auto runner = std::make_shared<detail::SourceRunner<FromChannel<T>, T>>(
      FromChannel<T>{feed}, out, state, "channel_source");
  Stage<T> stage{std::move(state), std::move(out),
                 std::vector<std::shared_ptr<NodeBase>>{std::move(runner)}};
  return {std::move(stage), ChannelSender<T>{std::move(feed)}};
}

}  // namespace utils::pipeline
