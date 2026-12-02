// SPDX-License-Identifier: MIT
//
// 流水线运行时骨架：
//   PipelineState —— 全局状态（队列登记表 + 异常传播）
//   各种 Context  —— 节点与外界交互的唯一入口（emit / next）
//   Node 概念     —— 自定义节点的扩展点
//   Runner        —— 每个节点一个线程，负责生命周期 + 异常兜底
//
#pragma once

#include <atomic>
#include <chrono>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include "utils/pipeline/channel.hpp"
#include "utils/pipeline/stats.hpp"

namespace utils::pipeline {

// 默认队列深度。背压的“档位”：越小越省内存、越早传递压力，越大越能吸收抖动。
inline constexpr std::size_t default_capacity = 1024;

// ---------------------------------------------------------------------------
// PipelineState：一条流水线共享的状态
// ---------------------------------------------------------------------------
class PipelineState : public std::enable_shared_from_this<PipelineState> {
 public:
  PipelineState() = default;
  PipelineState(const PipelineState&) = delete;
  PipelineState& operator=(const PipelineState&) = delete;

  // 流水线内部队列：严格串联 ⇒ 单进单出，用无锁 SPSC
  template <class T>
  std::shared_ptr<Channel<T>> make_channel(std::size_t capacity,
                                           Overflow policy = Overflow::Block) {
    auto channel = std::make_shared<Channel<T>>(capacity, policy);
    std::lock_guard lock(m_);
    channels_.push_back(channel);
    return channel;
  }

  // 任一节点抛异常 → 记住第一个异常，并中止所有队列，让所有线程尽快退出。
  void fail(std::exception_ptr error) noexcept {
    std::vector<std::shared_ptr<ChannelBase>> victims;
    {
      std::lock_guard lock(m_);
      if (error_) return;
      error_ = error;
      failed_.store(true, std::memory_order_relaxed);
      victims = channels_;
    }
    for (auto& channel : victims) channel->abort();
  }

  [[nodiscard]] bool failed() const noexcept { return failed_.load(std::memory_order_relaxed); }

  // 看门狗用：翻转所有队列的心跳位，把睡着的等待者全部叫醒。
  // 无超时等待的正确性不依赖 notify，但门控是启发式的、极小概率会漏发；
  // 心跳是那种情况的兜底（值一定变化 → 等待者醒来重查谓词）。
  void heartbeat() noexcept {
    std::vector<std::shared_ptr<ChannelBase>> channels;
    {
      std::lock_guard lock(m_);
      channels = channels_;
    }
    for (auto& channel : channels) channel->heartbeat();
  }

  void rethrow_if_failed() const {
    if (error_) std::rethrow_exception(error_);
  }

  [[nodiscard]] std::shared_ptr<PipelineState> shared() noexcept { return shared_from_this(); }

  // 这条流水线的输入是否来自外部投喂（make_channel_source）。看门狗据此区分
  // "等外部数据"的合法空闲与"自驱动流水线却毫无进展"的异常。
  void mark_external_input() noexcept { external_input_.store(true, std::memory_order_relaxed); }
  [[nodiscard]] bool external_input() const noexcept {
    return external_input_.load(std::memory_order_relaxed);
  }

 private:
  std::mutex m_;
  std::vector<std::shared_ptr<ChannelBase>> channels_;
  std::exception_ptr error_;
  std::atomic<bool> failed_{false};
  std::atomic<bool> external_input_{false};
};

// 看门狗判定"卡死"时抛出的异常：带诊断信息（哪个节点在空转、各队列水位等）
class StallError : public std::runtime_error {
 public:
  explicit StallError(std::string detail) : std::runtime_error(std::move(detail)) {}
};

// ---------------------------------------------------------------------------
// Context：节点只能通过它读写数据
// ---------------------------------------------------------------------------
template <class Out>
class ProducerCtx {
 public:
  ProducerCtx(std::shared_ptr<Channel<Out>> out, NodeStats& stats, PipelineState& state,
              std::string_view name)
      : out_(std::move(out)), stats_(&stats), state_(&state), name_(name) {}

  // 向下游投递一个元素；返回 false 表示下游已关闭（应尽快退出）。
  bool emit(Out value) {
    if (out_->push(std::move(value))) {
      stats_->bump_emitted();
      return true;
    }
    // push 返回 false 只有两种：下游关闭（停机）或 Overflow::Drop 丢了这一条
    // （丢弃计数由通道按策略直接记入本节点统计，这里不重复计）
    return !(out_->closed() || out_->aborted());
  }

  // 非阻塞投递：队列满（或下游已关闭）就返回 false，由调用方决定丢弃/重试。
  // 典型用法：`if (!ctx.try_emit(frame)) ctx.stats().bump_dropped();` —— 源侧"丢最新"。
  // 注意：只有真正入队成功才计入 emitted（与 emit 的 "关闭时也计数" 不同，
  // 因为 try_emit 的失败在正常运行时是常态，计进 emitted 会误导）。
  bool try_emit(Out value) {
    if (!out_->try_push(std::move(value))) return false;
    stats_->bump_emitted();
    return true;
  }

  [[nodiscard]] bool cancelled() const noexcept { return out_->closed() || state_->failed(); }
  void mark_dropped(std::uint64_t n = 1) noexcept { stats_->bump_dropped(n); }
  [[nodiscard]] NodeStats& stats() noexcept { return *stats_; }
  [[nodiscard]] std::string_view name() const noexcept { return name_; }

 protected:
  std::shared_ptr<Channel<Out>> out_;
  NodeStats* stats_;
  PipelineState* state_;
  std::string_view name_;
};

template <class In>
class ConsumerCtx {
 public:
  ConsumerCtx(std::shared_ptr<Channel<In>> in, NodeStats& stats, PipelineState& state,
              std::string_view name)
      : in_(std::move(in)), stats_(&stats), state_(&state), name_(name) {}

  // 从上游取一个元素；nullopt 表示上游结束（EOS）。
  std::optional<In> next() {
    std::optional<In> value = in_->pop();
    if (value.has_value()) stats_->bump_processed();
    return value;
  }

  // 非阻塞取数：队列暂时空（或已结束）就返回 nullopt，不等待。
  // 典型用法：ctx.next() 阻塞取第一条，再 try_next() 抽干到最新（配合 skip 更省）。
  std::optional<In> try_next() {
    std::optional<In> value = in_->try_pop();
    if (value.has_value()) stats_->bump_processed();
    return value;
  }

  // 看队头但**不取走**（零拷贝）：用来"先看再决定"。引用在下一次 next()/try_next()/skip() 后失效。
  [[nodiscard]] const In* peek() { return in_->peek(); }

  // 丢弃前 n 条（不看内容、不移动值），自动计入 dropped；返回实际丢弃条数。
  std::size_t skip(std::size_t n) {
    const std::size_t done = in_->skip(n);
    if (done > 0) stats_->bump_dropped(done);
    return done;
  }

  // 队列里当前积压多少条（配合 skip 写"只保留最新"很方便）
  [[nodiscard]] std::size_t available() const noexcept { return in_->size(); }

  [[nodiscard]] bool cancelled() const noexcept { return in_->closed() || state_->failed(); }
  [[nodiscard]] NodeStats& stats() noexcept { return *stats_; }
  [[nodiscard]] std::string_view name() const noexcept { return name_; }

 protected:
  std::shared_ptr<Channel<In>> in_;
  NodeStats* stats_;
  PipelineState* state_;
  std::string_view name_;
};

// 源节点上下文：只能 emit。
template <class Out>
class SourceContext : public ProducerCtx<Out> {
 public:
  using ProducerCtx<Out>::ProducerCtx;
};

// 汇节点上下文：只能 next。
template <class In>
class SinkContext : public ConsumerCtx<In> {
 public:
  using ConsumerCtx<In>::ConsumerCtx;

  // 主动结束：立刻取消上游（它们会在下一次 emit 时拿到 false 并级联退出）。
  void stop() noexcept { this->in_->close(); }
};

// 中间节点上下文：既能 next 也能 emit。
template <class In, class Out>
class NodeContext : public ProducerCtx<Out>, public ConsumerCtx<In> {
 public:
  NodeContext(std::shared_ptr<Channel<In>> in, std::shared_ptr<Channel<Out>> out, NodeStats& stats,
              PipelineState& state, std::string_view name)
      : ProducerCtx<Out>(out, stats, state, name), ConsumerCtx<In>(in, stats, state, name) {}

  using ProducerCtx<Out>::emit;
  using ProducerCtx<Out>::mark_dropped;
  using ConsumerCtx<In>::next;
  [[nodiscard]] NodeStats& stats() noexcept { return *ConsumerCtx<In>::stats_; }
  [[nodiscard]] std::string_view name() const noexcept { return ConsumerCtx<In>::name_; }
  [[nodiscard]] bool cancelled() const noexcept {
    return ProducerCtx<Out>::cancelled() || ConsumerCtx<In>::cancelled();
  }
};

// ---------------------------------------------------------------------------
// emit 结果分类：让 Map/Parallel 自动支持「值 / optional / 容器」三种返回
// ---------------------------------------------------------------------------
enum class EmitKind { single, optional, multi };

template <class R>
struct emit_traits {
  using value_type = R;
  static constexpr EmitKind kind = EmitKind::single;
};
template <class T>
struct emit_traits<std::optional<T>> {
  using value_type = T;
  static constexpr EmitKind kind = EmitKind::optional;
};
template <class T, class Alloc>
struct emit_traits<std::vector<T, Alloc>> {
  using value_type = T;
  static constexpr EmitKind kind = EmitKind::multi;
};

template <class R>
concept Emittable = requires { typename emit_traits<R>::value_type; };

// 调用一次转换函数并把结果按 emit_traits 投递出去。
template <class F, class In, class Ctx>
void apply_emit(F& fn, In value, Ctx& ctx) {
  using R = std::remove_cvref_t<std::invoke_result_t<F&, In>>;
  static_assert(Emittable<R>, "转换函数返回值需为 T / std::optional<T> / std::vector<T>");

  if constexpr (emit_traits<R>::kind == EmitKind::multi) {
    R produced = fn(std::move(value));
    for (auto& item : produced) {
      if (!ctx.emit(std::move(item))) return;
    }
  } else if constexpr (emit_traits<R>::kind == EmitKind::optional) {
    if (R produced = fn(std::move(value)); produced.has_value()) {
      ctx.emit(std::move(*produced));
    } else {
      ctx.mark_dropped();
    }
  } else {
    ctx.emit(fn(std::move(value)));
  }
}

// ---------------------------------------------------------------------------
// Node 概念（自定义节点的扩展点）
// ---------------------------------------------------------------------------
namespace detail {
template <class Impl, class Ctx>
concept ContextInvocable = requires(Impl& impl, Ctx& ctx) { impl.run(ctx); } ||
                           requires(Impl& impl, Ctx& ctx) { impl(ctx); };

template <class Impl, class Ctx>
void invoke_ctx(Impl& impl, Ctx& ctx) {
  if constexpr (requires { impl.run(ctx); }) {
    impl.run(ctx);
  } else {
    impl(ctx);
  }
}
}  // namespace detail

// 任何节点都可以额外提供可选的生命周期钩子（有状态节点的标准写法）：
//   void setup(Ctx&)     线程起来后、处理第一条数据前调用
//   void teardown(Ctx&)  输入结束后调用（此时输出队列还没关，仍可 emit 冲刷尾部）
//
// 源节点：using output_type = T; void run(SourceContext<T>&)
template <class N>
concept SourceNode = requires {
  typename N::output_type;
  requires detail::ContextInvocable<N, SourceContext<std::remove_cvref_t<typename N::output_type>>>;
};

// 中间节点：using input_type = I; using output_type = O; void run(NodeContext<I, O>&)
template <class N, class In>
concept TransformNode = requires {
  typename N::input_type;
  typename N::output_type;
  requires std::same_as<std::remove_cvref_t<typename N::input_type>, In>;
  requires detail::ContextInvocable<N, NodeContext<In, std::remove_cvref_t<typename N::output_type>>>;
};

// 汇节点：using input_type = I; void run(SinkContext<I>&)
template <class N, class In>
concept SinkNode = requires {
  typename N::input_type;
  requires std::same_as<std::remove_cvref_t<typename N::input_type>, In>;
  requires detail::ContextInvocable<N, SinkContext<In>>;
};

// ---------------------------------------------------------------------------
// NodeBase / Runner：把节点实现包装成「一个线程 + 统计 + 异常兜底」
// ---------------------------------------------------------------------------
class NodeBase {
 public:
  NodeBase() = default;
  NodeBase(const NodeBase&) = delete;
  NodeBase& operator=(const NodeBase&) = delete;
  virtual ~NodeBase() = default;

  virtual void start() = 0;
  virtual void join() = 0;
  virtual void rename(std::string name) = 0;
  [[nodiscard]] virtual std::string_view name() const noexcept = 0;
  [[nodiscard]] virtual NodeSnapshot snapshot() const = 0;
  // 线程是否已经退出（不需要先 join，供在线监控用）
  [[nodiscard]] virtual bool finished() const noexcept = 0;
  // 看门狗用：该节点的"进展总量"（输入/输出队列两端索引之和）。
  // 取自队列自身的索引字，零额外成本，且不依赖统计埋点是否开启。
  [[nodiscard]] virtual std::uint64_t progress() const noexcept = 0;
};

namespace detail {

inline NodeSnapshot make_snapshot(const NodeStats& stats, const ChannelBase* queue) {
  NodeSnapshot snap;
  snap.name = stats.name;
  snap.processed = stats.processed.load(std::memory_order_relaxed);
  snap.emitted = stats.emitted.load(std::memory_order_relaxed);
  snap.dropped = stats.dropped.load(std::memory_order_relaxed);
  snap.overflow_events = stats.overflow_events.load(std::memory_order_relaxed);

  const std::uint64_t started = stats.started_ns.load(std::memory_order_relaxed);
  const std::uint64_t active =
      started != 0 ? now_ns() - started : stats.active_ns.load(std::memory_order_relaxed);
  const std::uint64_t blocked = stats.blocked_ns.load(std::memory_order_relaxed);
  const std::uint64_t starved = stats.starved_ns.load(std::memory_order_relaxed);
  const std::uint64_t waiting = blocked + starved;

  snap.busy_ms = static_cast<double>(active > waiting ? active - waiting : 0) / 1e6;
  snap.blocked_ms = static_cast<double>(blocked) / 1e6;
  snap.starved_ms = static_cast<double>(starved) / 1e6;
  if (queue != nullptr) {
    snap.queue_size = queue->size();
    snap.queue_capacity = queue->capacity();
    snap.queue_peak = queue->peak();
  }
  return snap;
}

// 在每个节点线程开头/结尾各记一笔，用来算出线程存活时间。
inline void mark_thread_start(NodeStats& stats) noexcept {
  if constexpr (!kStatsEnabled) {
    (void)stats;
    return;
  }
  stats.started_ns.store(now_ns(), std::memory_order_relaxed);
}
inline void mark_thread_stop(NodeStats& stats) noexcept {
  if constexpr (!kStatsEnabled) {
    (void)stats;
    return;
  }
  const std::uint64_t started = stats.started_ns.load(std::memory_order_relaxed);
  stats.active_ns.store(started != 0 ? now_ns() - started : 0, std::memory_order_relaxed);
  stats.started_ns.store(0, std::memory_order_relaxed);
}

// 节点线程统一跑在这个骨架里：跑用户逻辑 -> 兜住异常 -> 关闭两侧队列。
template <class Impl, class In, class Out>
class TransformRunner final : public NodeBase {
 public:
  TransformRunner(Impl impl, std::shared_ptr<Channel<In>> in, std::shared_ptr<Channel<Out>> out,
                  std::shared_ptr<PipelineState> state, std::string name)
      : impl_(std::move(impl)), in_(std::move(in)), out_(std::move(out)), state_(std::move(state)) {
    stats_.name = std::move(name);
    in_->set_pop_wait_counter(&stats_.starved_ns);
    out_->set_push_wait_counter(&stats_.blocked_ns);
    out_->set_overflow_counters(&stats_.dropped, &stats_.overflow_events);
  }

  void start() override {
    thread_ = std::jthread([this] { body(); });
  }
  void join() override {
    if (thread_.joinable()) thread_.join();
  }
  [[nodiscard]] bool finished() const noexcept override {
    return thread_state_.load(std::memory_order_acquire) == 2;
  }
  [[nodiscard]] std::uint64_t progress() const noexcept override {
    return (in_ != nullptr ? in_->progress() : 0) + (out_ != nullptr ? out_->progress() : 0);
  }
  void rename(std::string name) override { stats_.name = std::move(name); }
  [[nodiscard]] std::string_view name() const noexcept override { return stats_.name; }
  [[nodiscard]] NodeSnapshot snapshot() const override { return make_snapshot(stats_, in_.get()); }

 private:
  void body() noexcept {
    thread_state_.store(1, std::memory_order_release);
    mark_thread_start(stats_);
    NodeContext<In, Out> ctx(in_, out_, stats_, *state_, stats_.name);
    try {
      // 可选生命周期钩子（有状态节点的标准写法）：
      //   setup(ctx)    线程起来后、处理第一条数据前
      //   teardown(ctx) 输入 EOS 后、关闭输出队列前 —— 这里仍然可以 emit，
      //                 用于冲刷最后一段窗口/会话汇总
      if constexpr (requires { impl_.setup(ctx); }) impl_.setup(ctx);
      invoke_ctx(impl_, ctx);
      if constexpr (requires { impl_.teardown(ctx); }) impl_.teardown(ctx);
    } catch (...) {
      state_->fail(std::current_exception());
    }
    in_->close();   // 提前退出（如 Head）时向上游级联取消；正常结束是个 no-op
    out_->close();  // 向下游广播 EOS
    mark_thread_stop(stats_);
    thread_state_.store(2, std::memory_order_release);
  }

  Impl impl_;
  std::shared_ptr<Channel<In>> in_;
  std::shared_ptr<Channel<Out>> out_;
  std::shared_ptr<PipelineState> state_;
  NodeStats stats_;
  std::jthread thread_;
  std::atomic<int> thread_state_{0};  // 0=未启动 1=运行中 2=已结束
};

template <class Impl, class Out>
class SourceRunner final : public NodeBase {
 public:
  SourceRunner(Impl impl, std::shared_ptr<Channel<Out>> out, std::shared_ptr<PipelineState> state,
               std::string name)
      : impl_(std::move(impl)), out_(std::move(out)), state_(std::move(state)) {
    stats_.name = std::move(name);
    out_->set_push_wait_counter(&stats_.blocked_ns);
    out_->set_overflow_counters(&stats_.dropped, &stats_.overflow_events);
  }

  void start() override { thread_ = std::jthread([this] { body(); }); }
  void join() override {
    if (thread_.joinable()) thread_.join();
  }
  [[nodiscard]] bool finished() const noexcept override {
    return thread_state_.load(std::memory_order_acquire) == 2;
  }
  [[nodiscard]] std::uint64_t progress() const noexcept override {
    return out_->progress();
  }
  void rename(std::string name) override { stats_.name = std::move(name); }
  [[nodiscard]] std::string_view name() const noexcept override { return stats_.name; }
  [[nodiscard]] NodeSnapshot snapshot() const override { return make_snapshot(stats_, out_.get()); }

 private:
  void body() noexcept {
    thread_state_.store(1, std::memory_order_release);
    mark_thread_start(stats_);
    SourceContext<Out> ctx(out_, stats_, *state_, stats_.name);
    try {
      if constexpr (requires { impl_.setup(ctx); }) impl_.setup(ctx);       // 比如打开文件/建连
      invoke_ctx(impl_, ctx);
      if constexpr (requires { impl_.teardown(ctx); }) impl_.teardown(ctx);  // 比如收尾/关连接
    } catch (...) {
      state_->fail(std::current_exception());
    }
    out_->close();
    mark_thread_stop(stats_);
    thread_state_.store(2, std::memory_order_release);
  }

  Impl impl_;
  std::shared_ptr<Channel<Out>> out_;
  std::shared_ptr<PipelineState> state_;
  NodeStats stats_;
  std::jthread thread_;
  std::atomic<int> thread_state_{0};  // 0=未启动 1=运行中 2=已结束
};

template <class Impl, class In>
class SinkRunner final : public NodeBase {
 public:
  SinkRunner(Impl impl, std::shared_ptr<Channel<In>> in, std::shared_ptr<PipelineState> state,
             std::string name)
      : impl_(std::move(impl)), in_(std::move(in)), state_(std::move(state)) {
    stats_.name = std::move(name);
    in_->set_pop_wait_counter(&stats_.starved_ns);
  }

  void start() override { thread_ = std::jthread([this] { body(); }); }
  void join() override {
    if (thread_.joinable()) thread_.join();
  }
  [[nodiscard]] bool finished() const noexcept override {
    return thread_state_.load(std::memory_order_acquire) == 2;
  }
  [[nodiscard]] std::uint64_t progress() const noexcept override {
    return in_->progress();
  }
  void rename(std::string name) override { stats_.name = std::move(name); }
  [[nodiscard]] std::string_view name() const noexcept override { return stats_.name; }
  [[nodiscard]] NodeSnapshot snapshot() const override { return make_snapshot(stats_, in_.get()); }

 private:
  void body() noexcept {
    thread_state_.store(1, std::memory_order_release);
    mark_thread_start(stats_);
    SinkContext<In> ctx(in_, stats_, *state_, stats_.name);
    try {
      if constexpr (requires { impl_.setup(ctx); }) impl_.setup(ctx);
      invoke_ctx(impl_, ctx);
      if constexpr (requires { impl_.teardown(ctx); }) impl_.teardown(ctx);
    } catch (...) {
      state_->fail(std::current_exception());
    }
    in_->close();  // 提前 stop 时级联取消上游
    mark_thread_stop(stats_);
    thread_state_.store(2, std::memory_order_release);
  }

  Impl impl_;
  std::shared_ptr<Channel<In>> in_;
  std::shared_ptr<PipelineState> state_;
  NodeStats stats_;
  std::jthread thread_;
  std::atomic<int> thread_state_{0};  // 0=未启动 1=运行中 2=已结束
};

}  // namespace detail
}  // namespace utils::pipeline
