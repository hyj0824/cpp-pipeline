// SPDX-License-Identifier: MIT
//
// 内建节点：Source / Map / Filter / Tap / Batch / Flatten / Head / Sink
//
// 每个内建阶段都可以看作「节点工厂」：
//   * 中间/汇节点：template <class In> build(...) -> std::shared_ptr<NodeBase>
//   * 源节点    ：implement run(SourceContext<T>&)
// 自定义节点只要满足 core.hpp 里的 SourceNode / TransformNode / SinkNode 概念，
// 就能直接塞进 `|` 链里，无需任何注册或继承。
//
#pragma once

#include <concepts>
#include <cstddef>
#include <memory>
#include <optional>
#include <ranges>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

#include "utils/pipeline/core.hpp"

namespace utils::pipeline {

// ---------------------------------------------------------------------------
// 选项混入：.name("...") 给节点起名，.cap(N) 设置该节点「输出队列」的容量
//
// 容量归谁管：每个节点负责自己输出队列的深度。
//   from_range(...).cap(64)          -> 源到 Map 之间的队列深度 64
//   | Map(f).cap(16)                 -> Map 到下一级之间的队列深度 16
// 汇节点没有输出队列，因此只有 .name()。
// ---------------------------------------------------------------------------
template <class Derived>
struct WithName {
  std::string name_;

  Derived& name(std::string value) & {
    name_ = std::move(value);
    return *static_cast<Derived*>(this);
  }
  Derived&& name(std::string value) && {
    name_ = std::move(value);
    return std::move(*static_cast<Derived*>(this));
  }

  [[nodiscard]] std::string name_or(std::string_view fallback) const {
    return name_.empty() ? std::string(fallback) : name_;
  }
};

template <class Derived>
struct WithOpts : WithName<Derived> {
  std::size_t capacity_ = default_capacity;

  Derived& cap(std::size_t value) & {
    capacity_ = value == 0 ? 1 : value;
    return *static_cast<Derived*>(this);
  }
  Derived&& cap(std::size_t value) && {
    capacity_ = value == 0 ? 1 : value;
    return std::move(*static_cast<Derived*>(this));
  }

  [[nodiscard]] std::size_t capacity() const noexcept { return capacity_; }

  // 队列满了怎么办（见 channel.hpp 的 Overflow）：Block(默认) / Throw / Drop / Conflate
  Overflow overflow_policy_ = Overflow::Block;

  Derived& overflow(Overflow policy) & {
    overflow_policy_ = policy;
    return *static_cast<Derived*>(this);
  }
  Derived&& overflow(Overflow policy) && {
    overflow_policy_ = policy;
    return std::move(*static_cast<Derived*>(this));
  }
  [[nodiscard]] Overflow overflow() const noexcept { return overflow_policy_; }
};

namespace detail {

// 条件函数两种写法都支持：pred(const In&) 优先，其次 pred(In&)
template <class P, class In>
bool call_pred(P& pred, In& value) {
  if constexpr (std::is_invocable_v<P&, const In&>) {
    return static_cast<bool>(pred(std::as_const(value)));
  } else {
    static_assert(std::is_invocable_v<P&, In&>, "谓词必须能接受 const In& 或 In&");
    return static_cast<bool>(pred(value));
  }
}

template <class F, class In>
void call_observe(F& fn, In& value) {
  if constexpr (std::is_invocable_v<F&, const In&>) {
    fn(std::as_const(value));
  } else {
    static_assert(std::is_invocable_v<F&, In&>, "观察函数必须能接受 const In& 或 In&");
    fn(value);
  }
}

template <class In, class Out, class Body>
std::shared_ptr<NodeBase> make_transform_node(Body body, std::shared_ptr<Channel<In>> in,
                                              std::shared_ptr<Channel<Out>> out,
                                              PipelineState& state, std::string name) {
  return std::make_shared<TransformRunner<Body, In, Out>>(
      std::move(body), std::move(in), std::move(out), state.shared(), std::move(name));
}

template <class In, class Body>
std::shared_ptr<NodeBase> make_sink_node(Body body, std::shared_ptr<Channel<In>> in,
                                         PipelineState& state, std::string name) {
  return std::make_shared<SinkRunner<Body, In>>(std::move(body), std::move(in), state.shared(),
                                                std::move(name));
}

// 兼容「自定义节点没有 .capacity()/.name_or()」的情况
template <class A>
std::size_t capacity_of(const A& adaptor) {
  if constexpr (requires { adaptor.capacity(); }) {
    return adaptor.capacity();
  } else {
    return default_capacity;
  }
}

template <class A>
Overflow overflow_of(const A& adaptor) {
  if constexpr (requires { adaptor.overflow(); }) {
    return adaptor.overflow();
  } else {
    return Overflow::Block;  // 裸自定义节点/源：默认阻塞背压
  }
}

template <class A>
std::string name_of(const A& adaptor, std::string_view fallback) {
  if constexpr (requires { adaptor.name_or(fallback); }) {
    return adaptor.name_or(fallback);
  } else {
    return std::string(fallback);
  }
}

// 自定义节点可以让统计表更可读：
//   static constexpr std::string_view node_name = "moving_average";
template <class N>
std::string node_name_of(std::string_view fallback) {
  if constexpr (requires { std::string_view(N::node_name); }) {
    return std::string(N::node_name);
  } else {
    return std::string(fallback);
  }
}

}  // namespace detail

// ---------------------------------------------------------------------------
// Map：In -> Out
//   返回 T                 -> 一一映射
//   返回 std::optional<T>  -> 可选过滤（nullopt 丢弃，计入 dropped）
//   返回 std::vector<T>    -> 一变多（flat-map），仍保持顺序
// ---------------------------------------------------------------------------
template <class F>
struct Map : WithOpts<Map<F>> {
  F fn;

  explicit Map(F function) : fn(std::move(function)) {}

  template <class In>
  using result_t = std::remove_cvref_t<std::invoke_result_t<F&, In>>;
  template <class In>
  using output_t = typename emit_traits<result_t<In>>::value_type;

  template <class In>
  std::shared_ptr<NodeBase> build(std::shared_ptr<Channel<In>> in,
                                  std::shared_ptr<Channel<output_t<In>>> out, PipelineState& state) {
    using Out = output_t<In>;
    static_assert(Emittable<result_t<In>>,
                  "Map 的返回值必须是 T / std::optional<T> / std::vector<T>");
    auto body = [fn = std::move(fn)](NodeContext<In, Out>& ctx) mutable {
      while (auto item = ctx.next()) {
        apply_emit(fn, std::move(*item), ctx);
      }
    };
    return detail::make_transform_node<In, Out>(std::move(body), std::move(in), std::move(out),
                                                state, this->name_or("map"));
  }
};

template <class P>
struct Filter : WithOpts<Filter<P>> {
  P pred;

  explicit Filter(P predicate) : pred(std::move(predicate)) {}

  template <class In>
  using output_t = In;

  template <class In>
  std::shared_ptr<NodeBase> build(std::shared_ptr<Channel<In>> in,
                                  std::shared_ptr<Channel<output_t<In>>> out, PipelineState& state) {
    auto body = [pred = std::move(pred)](NodeContext<In, In>& ctx) mutable {
      while (auto item = ctx.next()) {
        if (detail::call_pred(pred, *item)) {
          ctx.emit(std::move(*item));
        } else {
          ctx.mark_dropped();
        }
      }
    };
    return detail::make_transform_node<In, In>(std::move(body), std::move(in), std::move(out), state,
                                               this->name_or("filter"));
  }
};

// ---------------------------------------------------------------------------
// Tap：只观察，不改变数据（打印进度、埋点、旁路统计）
// ---------------------------------------------------------------------------
template <class F>
struct Tap : WithOpts<Tap<F>> {
  F fn;

  explicit Tap(F function) : fn(std::move(function)) {}

  template <class In>
  using output_t = In;

  template <class In>
  std::shared_ptr<NodeBase> build(std::shared_ptr<Channel<In>> in,
                                  std::shared_ptr<Channel<output_t<In>>> out, PipelineState& state) {
    auto body = [fn = std::move(fn)](NodeContext<In, In>& ctx) mutable {
      while (auto item = ctx.next()) {
        detail::call_observe(fn, *item);
        if (!ctx.emit(std::move(*item))) return;
      }
    };
    return detail::make_transform_node<In, In>(std::move(body), std::move(in), std::move(out), state,
                                               this->name_or("tap"));
  }
};

// ---------------------------------------------------------------------------
// Batch：攒够 n 个元素打包成 vector 再下发（摊薄单元素调度开销）
// 结束时会把不足一批的尾巴发出去。
// ---------------------------------------------------------------------------
struct Batch : WithOpts<Batch> {
  std::size_t size;

  explicit Batch(std::size_t n) : size(n == 0 ? 1 : n) {}

  template <class In>
  using output_t = std::vector<In>;

  template <class In>
  std::shared_ptr<NodeBase> build(std::shared_ptr<Channel<In>> in,
                                  std::shared_ptr<Channel<output_t<In>>> out, PipelineState& state) {
    auto body = [n = size](NodeContext<In, std::vector<In>>& ctx) {
      std::vector<In> buffer;
      buffer.reserve(n);
      while (auto item = ctx.next()) {
        buffer.push_back(std::move(*item));
        if (buffer.size() == n) {
          if (!ctx.emit(std::exchange(buffer, std::vector<In>{}))) return;
          buffer.reserve(n);
        }
      }
      if (!buffer.empty()) ctx.emit(std::move(buffer));
    };
    std::string label = "batch(" + std::to_string(size) + ")";
    return detail::make_transform_node<In, std::vector<In>>(std::move(body), std::move(in),
                                                            std::move(out), state,
                                                            this->name_or(label));
  }
};

// ---------------------------------------------------------------------------
// Flatten：Batch 的逆操作，把一批摊平回单个元素（保持顺序）
// ---------------------------------------------------------------------------
struct Flatten : WithOpts<Flatten> {
  Flatten() = default;

  template <class In>
    requires std::ranges::range<In>
  using output_t = std::ranges::range_value_t<In>;

  template <class In>
    requires std::ranges::range<In>
  std::shared_ptr<NodeBase> build(std::shared_ptr<Channel<In>> in,
                                  std::shared_ptr<Channel<output_t<In>>> out, PipelineState& state) {
    using Out = output_t<In>;
    auto body = [](NodeContext<In, Out>& ctx) {
      while (auto batch = ctx.next()) {
        for (auto& item : *batch) {
          if (!ctx.emit(std::move(item))) return;
        }
      }
    };
    return detail::make_transform_node<In, Out>(std::move(body), std::move(in), std::move(out), state,
                                                this->name_or("flatten"));
  }
};

// ---------------------------------------------------------------------------
// Head：只放行前 n 个元素，随后返回 -> 关闭上游队列 -> 整条链级联退出
// ---------------------------------------------------------------------------
struct Head : WithOpts<Head> {
  std::size_t count;

  explicit Head(std::size_t n) : count(n) {}

  template <class In>
  using output_t = In;

  template <class In>
  std::shared_ptr<NodeBase> build(std::shared_ptr<Channel<In>> in,
                                  std::shared_ptr<Channel<output_t<In>>> out, PipelineState& state) {
    auto body = [n = count](NodeContext<In, In>& ctx) {
      for (std::size_t taken = 0; taken < n; ++taken) {
        auto item = ctx.next();
        if (!item.has_value()) return;
        if (!ctx.emit(std::move(*item))) return;
      }
      // 直接返回：Runner 会关闭本节点输入队列，上游 emit 拿到 false 后级联退出
    };
    std::string label = "head(" + std::to_string(count) + ")";
    return detail::make_transform_node<In, In>(std::move(body), std::move(in), std::move(out), state,
                                               this->name_or(label));
  }
};

// ---------------------------------------------------------------------------
// Sink：终端节点。fn 返回 void 则一直消费，返回 bool 则 false 表示提前停止。
// ---------------------------------------------------------------------------
template <class F>
struct Sink : WithName<Sink<F>> {
  F fn;

  explicit Sink(F function) : fn(std::move(function)) {}

  template <class In>
  using sink_input_t = In;

  template <class In>
  std::shared_ptr<NodeBase> build(std::shared_ptr<Channel<In>> in, PipelineState& state) {
    auto body = [fn = std::move(fn)](SinkContext<In>& ctx) mutable {
      while (auto item = ctx.next()) {
        if constexpr (std::same_as<std::invoke_result_t<F&, In>, bool>) {
          if (!fn(std::move(*item))) {
            ctx.stop();  // 提前收工：取消上游
            return;
          }
        } else {
          fn(std::move(*item));
        }
      }
    };
    return detail::make_sink_node<In>(std::move(body), std::move(in), state,
                                      this->name_or("sink"));
  }
};

namespace detail {

// ---------------------------------------------------------------------------
// CustomNode：lambda 风格的中间节点，直接拿到 NodeContext，适合需要自己控制循环、
// 自行计数、自行判断取消的场景（结构体风格的自定义节点不需要它）。
//
//   | custom<long, long>([](NodeContext<long, long>& ctx) { ... });   // 显式
//   | custom([](NodeContext<long, long>& ctx) { ... });               // 由参数类型推导
// ---------------------------------------------------------------------------
template <class In, class Out, class F>
struct CustomNode : WithOpts<CustomNode<In, Out, F>> {
  static_assert(detail::ContextInvocable<F, NodeContext<In, Out>>,
                "custom(fn): fn 需要接受 NodeContext<In, Out>&");

  F fn;

  explicit CustomNode(F function) : fn(std::move(function)) {}

  template <class ActualIn>
  using output_t = Out;

  template <class ActualIn>
  std::shared_ptr<NodeBase> build(std::shared_ptr<Channel<ActualIn>> in,
                                  std::shared_ptr<Channel<Out>> out, PipelineState& state) {
    static_assert(std::same_as<ActualIn, In>, "custom<In, Out> 的 In 与上游输出类型不一致");
    auto body = [fn = std::move(fn)](NodeContext<In, Out>& ctx) mutable { fn(ctx); };
    return detail::make_transform_node<In, Out>(std::move(body), std::move(in), std::move(out), state,
                                                this->name_or("custom"));
  }
};

// 从 callable 的第一个参数推断 NodeContext<I, O>&
template <class T>
struct ctx_signature {
  using input = void;
  using output = void;
  static constexpr bool valid = false;
};
template <class I, class O>
struct ctx_signature<NodeContext<I, O>&> {
  using input = I;
  using output = O;
  static constexpr bool valid = true;
};

template <class M>
struct first_arg {
  using type = void;
};
template <class R, class C, class Arg, class... Rest>
struct first_arg<R (C::*)(Arg, Rest...) const> {
  using type = Arg;
};
template <class R, class C, class Arg, class... Rest>
struct first_arg<R (C::*)(Arg, Rest...)> {
  using type = Arg;
};
template <class R, class C, class Arg, class... Rest>
struct first_arg<R (C::*)(Arg, Rest...) const noexcept> {
  using type = Arg;
};
template <class R, class C, class Arg, class... Rest>
struct first_arg<R (C::*)(Arg, Rest...) noexcept> {
  using type = Arg;
};

template <class F, class = void>
struct callable_ctx {
  using type = void;
};
template <class F>
struct callable_ctx<F, std::void_t<decltype(&F::operator())>> {
  using type = typename first_arg<decltype(&F::operator())>::type;
};

}  // namespace detail

// lambda 风格自定义节点（中间位置）
template <class In, class Out, class F>
[[nodiscard]] auto custom(F function) {
  return detail::CustomNode<In, Out, F>{std::move(function)};
}

// 由 lambda 参数类型（NodeContext<In, Out>&）自动推导 In/Out
template <class F>
[[nodiscard]] auto custom(F function) {
  using Signature = detail::ctx_signature<typename detail::callable_ctx<F>::type>;
  static_assert(Signature::valid,
                "custom(fn): 无法从参数推断上下文，请把 fn 参数写成 NodeContext<In, Out>&，"
                "或显式指定 custom<In, Out>(fn)");
  return detail::CustomNode<typename Signature::input, typename Signature::output, F>{
      std::move(function)};
}

// ---------------------------------------------------------------------------
// 源节点
// ---------------------------------------------------------------------------

// 从一个 range 拉数据。注意：传左值容器时内部持有的是 view（同 std::views 语义），
// 容器必须在流水线跑完前存活；传右值容器则连所有权一起接管。
template <std::ranges::range R>
struct FromRange : WithOpts<FromRange<R>> {
  using output_type = std::ranges::range_value_t<R>;

  R range;

  explicit FromRange(R source) : range(std::move(source)) {}

  void run(SourceContext<output_type>& ctx) {
    for (auto&& item : range) {
      if (!ctx.emit(static_cast<output_type>(std::forward<decltype(item)>(item)))) return;
    }
  }
};

// 由回调反复产出元素，返回 nullopt 表示结束。
template <class F>
struct Generator : WithOpts<Generator<F>> {
  using result_t = std::remove_cvref_t<std::invoke_result_t<F&>>;
  using output_type = typename emit_traits<result_t>::value_type;

  static_assert(emit_traits<result_t>::kind == EmitKind::optional,
                "Generator 的回调必须返回 std::optional<T>（nullopt 表示流结束）");

  F fn;

  explicit Generator(F function) : fn(std::move(function)) {}

  void run(SourceContext<output_type>& ctx) {
    while (true) {
      result_t next = fn();
      if (!next.has_value()) return;
      if (!ctx.emit(std::move(*next))) return;  // 下游关闭（例如 Head 提前收工）
    }
  }
};

// 由外部线程喂数据的源：配合 make_channel_source<T>() 使用，适合真正的流式场景。
// 投喂端必须是**单线程**（SPSC 要求）；多线程 ingest 请先在外部加锁串行化。
template <class T>
struct FromChannel {
  std::shared_ptr<Channel<T>> channel;

  using output_type = T;

  explicit FromChannel(std::shared_ptr<Channel<T>> source) : channel(std::move(source)) {}

  void run(SourceContext<T>& ctx) {
    // 等外部投喂的时间记为 starved（否则会被算进 busy，让统计看起来“本节点很忙”）
    channel->set_pop_wait_counter(&ctx.stats().starved_ns);
    // 投喂边如果配了 Overflow::Conflate/Drop，丢弃同样记到本节点
    channel->set_overflow_counters(&ctx.stats().dropped, &ctx.stats().overflow_events);
    while (auto item = channel->pop()) {
      if (!ctx.emit(std::move(*item))) return;
    }
  }
};

// 外部投喂端（句柄可拷贝，析构即发 EOS）。
// 线程契约：send() 只能由单个线程调用（可以在不同线程间转交，但不可并发调用）；
// 违反它会造成数据竞争而不是报错 —— 多 ingest 线程请先在外部串行化。
template <class T>
class ChannelSender {
 public:
  explicit ChannelSender(std::shared_ptr<Channel<T>> channel) : channel_(std::move(channel)) {}

  ChannelSender(const ChannelSender&) = default;
  ChannelSender& operator=(const ChannelSender&) = default;
  ChannelSender(ChannelSender&&) = default;
  ChannelSender& operator=(ChannelSender&&) = default;

  // 析构即发 EOS（已被移动走的句柄是空的，什么都不做）
  ~ChannelSender() { close(); }

  // 队列满时阻塞 —— 外部生产者同样会被背压拖住，这正是期望的行为。
  // 返回 false 表示流水线已收工（或句柄已被移动），生产者应当停手。
  bool send(T value) const { return channel_ != nullptr && channel_->push(std::move(value)); }
  void close() const noexcept {
    if (channel_ != nullptr) channel_->close();
  }
  [[nodiscard]] std::size_t pending() const noexcept {
    return channel_ == nullptr ? 0 : channel_->size();
  }
  [[nodiscard]] bool valid() const noexcept { return channel_ != nullptr; }

 private:
  std::shared_ptr<Channel<T>> channel_;
};

}  // namespace utils::pipeline
