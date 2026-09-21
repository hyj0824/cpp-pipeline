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

#include <chrono>
#include <concepts>
#include <cstddef>
#include <exception>
#include <memory>
#include <ranges>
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
    return stats;
  }

  [[nodiscard]] std::size_t node_count() const noexcept { return nodes_.size(); }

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
  }

  std::shared_ptr<PipelineState> state_;
  std::vector<std::shared_ptr<NodeBase>> nodes_;
  Clock::time_point t0_{};
  Clock::time_point t1_{};
  bool started_ = false;
  bool joined_ = false;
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
  auto out = stage.state_->template make_channel<Out>(capacity);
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
  auto out = stage.state_->template make_channel<Out>(capacity);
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
  const std::string label = detail::name_of(source, "source");

  auto state = std::make_shared<PipelineState>();
  auto out = state->template make_channel<T>(capacity);
  auto runner = std::make_shared<detail::SourceRunner<S, T>>(std::move(source), out, state, label);
  return Stage<T>{std::move(state), std::move(out),
                  std::vector<std::shared_ptr<NodeBase>>{std::move(runner)}};
}

// range -> 源。左值容器按 view 引用（同 std::views 语义），右值容器接管所有权。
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
template <class T>
[[nodiscard]] std::pair<Stage<T>, ChannelSender<T>> make_channel_source(
    std::size_t capacity = default_capacity) {
  auto state = std::make_shared<PipelineState>();
  auto feed = state->template make_channel<T>(capacity);  // 上游投喂队列（SPSC）
  auto out = state->template make_channel<T>(capacity);   // 本源到下游的队列（SPSC）
  auto runner = std::make_shared<detail::SourceRunner<FromChannel<T>, T>>(
      FromChannel<T>{feed}, out, state, "channel_source");
  Stage<T> stage{std::move(state), std::move(out),
                 std::vector<std::shared_ptr<NodeBase>>{std::move(runner)}};
  return {std::move(stage), ChannelSender<T>{std::move(feed)}};
}

}  // namespace utils::pipeline
