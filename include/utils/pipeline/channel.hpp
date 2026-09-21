// SPDX-License-Identifier: MIT
//
// utils::pipeline 的队列（节点之间的“传送带”）
//
// 只有一种实现：无锁 SPSC 环形队列。这来自一条硬约束 ——
// 流水线严格串联，且外部投喂也只允许单个 feeder 线程，因此每条队列恰好一个生产者、
// 一个消费者。需要多生产者时请在流水线**外面**先串行化（一把锁 + 单 feeder 线程），
// 这样“顺序确定 + 无锁快路径”两个性质才能同时成立。
//
// 线程契约：push 只允许单线程调用；pop 只允许单线程调用；
//           close()/abort()/size()/peak()/closed() 任意线程安全（只碰原子量）。
//
// 公共语义：
//   * push()  队列满时阻塞                  —— 这就是背压：下游不消费，上游自然减速
//   * pop()   队列空时阻塞，返回 nullopt 表示上游已关闭且已排空（EOS）
//   * close() 优雅关闭：生产者立刻收到 false，消费者仍可取走剩余数据
//   * abort() 强制中止：唤醒所有等待者，消费者立刻返回 EOS（不排空，异常路径用）
//
// SPSC 为什么够用：流水线是严格串联的（节点 A -> 队列 -> 节点 B），
// 于是每条队列恰好一个生产者线程、一个消费者线程，端到端严格保序。
// 需要扇出/多生产者时，请先在流水线外串行化（一把锁 + 单 feeder 线程）。
//
// SPSC 的等待策略（性能关键，见 README 的实测表）：
//   1) 有界自旋（pause）—— 覆盖绝大多数 ns 级的交接
//   2) 让出 CPU 若干次  —— 覆盖两个节点被调度到同一核的超订场景
//   3) 条件变量 + 指数退避超时 —— 真空闲时才睡，且**不依赖唤醒协议的正确性**：
//      丢失唤醒最坏只是多等一个退避周期（上限 64us），永远不会挂死。
//      等待标志只用于让常见情况立刻被唤醒（fast path 只多一次 relaxed load）。
//
#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <utility>
#include <vector>

#include "utils/pipeline/config.hpp"

namespace utils::pipeline {

using Clock = std::chrono::steady_clock;

namespace detail {

inline std::uint64_t now_ns() noexcept {
  return static_cast<std::uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch())
          .count());
}

// 作用域计时器，用于统计节点“忙”了多久。
class Stopwatch {
 public:
  Stopwatch() noexcept : t0_(Clock::now()) {}
  void reset() noexcept { t0_ = Clock::now(); }
  [[nodiscard]] std::uint64_t elapsed_ns() const noexcept {
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - t0_).count());
  }

 private:
  Clock::time_point t0_;
};

inline void cpu_relax() noexcept {
#if defined(__x86_64__) || defined(__i386__)
  __builtin_ia32_pause();
#elif defined(__aarch64__)
  asm volatile("yield" ::: "memory");
#else
  std::atomic_signal_fence(std::memory_order_seq_cst);
#endif
}

constexpr std::size_t round_up_pow2(std::size_t n) noexcept {
  std::size_t p = 1;
  while (p < n) p <<= 1;
  return p;
}

// 指数退避：返回本次该等的时长，并把下次翻倍（上限 max_us）。
inline std::chrono::microseconds next_backoff(unsigned& us, unsigned max_us) noexcept {
  const auto wait = std::chrono::microseconds(us);
  us = (us * 2 > max_us) ? max_us : us * 2;
  return wait;
}

// 等待计时护腕：把“被队列挡住”的时间累加到节点统计（含自旋 + 阻塞）。
class WaitTimer {
 public:
  // 统计关闭时连 clock 调用都省掉（now_ns 是 clock_gettime，约 20ns）
  explicit WaitTimer(std::atomic<std::uint64_t>* counter) noexcept
      : counter_(kStatsEnabled ? counter : nullptr),
        start_ns_(counter_ != nullptr ? now_ns() : 0) {}
  ~WaitTimer() {
    if (counter_ != nullptr) {
      // 计数器同样只有一个写者（本节点线程）
      counter_->store(counter_->load(std::memory_order_relaxed) + (now_ns() - start_ns_),
                      std::memory_order_relaxed);
    }
  }
  WaitTimer(const WaitTimer&) = delete;
  WaitTimer& operator=(const WaitTimer&) = delete;

 private:
  std::atomic<std::uint64_t>* counter_;
  std::uint64_t start_ns_;
};

}  // namespace detail

// 类型擦除接口：PipelineState 靠它统一关闭/中止所有队列（异常传播时用）。
class ChannelBase {
 public:
  ChannelBase() = default;
  ChannelBase(const ChannelBase&) = delete;
  ChannelBase& operator=(const ChannelBase&) = delete;
  virtual ~ChannelBase() = default;

  virtual void close() noexcept = 0;
  virtual void abort() noexcept = 0;
  [[nodiscard]] virtual std::size_t size() const noexcept = 0;
  [[nodiscard]] virtual std::size_t capacity() const noexcept = 0;
  [[nodiscard]] virtual std::size_t peak() const noexcept = 0;
};

// ===========================================================================
// Channel<T>：单生产者单消费者无锁环形队列
//
// * 容量向上取整到 2 的幂（掩码取模），capacity() 报告取整后的值
// * 生产者只用 tail_ / head_cache_，消费者只用 head_ / tail_cache_，
//   双方各缓存对方的索引，正常路径几乎不互相碰 cache line
// * T 需可移动构造；元素整体移动，无额外分配
// ===========================================================================
template <class T>
class Channel final : public ChannelBase {
  static_assert(std::is_move_constructible_v<T>, "Channel<T>: T 必须可移动构造");

 public:
  using value_type = T;

  static constexpr std::size_t kCacheLine = 64;  // 假定 cache line 64B（x86/arm64 通用）

 private:

  // 自旋等待的两个常数，各自的依据（不是拍脑袋，但也不是精确最优）：
  //   kMaxPauseGap：轮询间隔上限 ≈ 一次 cache line 转移的时间尺度（本机实测依赖往返 ~60ns，
  //                 pause ~1.4ns ⇒ 40 上下）。比这更慢就没有信息增益：状态不可能比
  //                 "对方写 + 行转移" 更快地传过来。
  //   kSpinRounds ：自旋总预算 ≈ "换个办法要付的代价"。睡一觉（futex/条件变量）是 µs 量级，
  //                 所以自旋 ~0.5-1µs 是合理的止损点。
  // 轮询间隔指数退避（1→2→4→…→上限）：短等待仍然密集探测（不增加延迟），
  // 长等待自动稀疏（少抢对方的 cache line）。
  // 注意：实测在"深队列 + 零工作量的 ping-pong"这一具体形态下，固定间隔反而快 1.7x
  //（见 README「等待策略」一节，机制未完全定论）；浅队列与批载荷下指数退避稳定更优。
  static constexpr int kSpinRounds = 16;
  static constexpr int kMaxPauseGap = 64;
  static constexpr int kYieldRounds = 2;    // 再让出 CPU 的次数
  static constexpr unsigned kBackoffMinUs = 2;
  // 退避上限：超时只是"防丢唤醒"的保险，不是唤醒机制（唤醒由对方 notify 完成）。
  // 因此它必须 ≥ 你工作负载里的典型等待时长，否则长等待会按退避周期反复进内核：
  // 实测 5ms 的等待（GPU 阶段）在 64µs 上限下要付 ~78 次超时，把上限提到 1ms 后
  // 进程 CPU 时间减半（127ms -> 55ms），墙钟不变；再往上到 5ms 无额外收益。
  // 代价：万一真丢了唤醒，最多多等 1ms。
  static constexpr unsigned kBackoffMaxUs = 1000;

 public:
  explicit Channel(std::size_t capacity)
      : cap_(detail::round_up_pow2(capacity == 0 ? 1 : capacity)),
        mask_(cap_ - 1),
        slots_(cap_) {}

  // ------------------------------------------------------------------
  // 生产者侧（必须只有一个线程调用）
  // ------------------------------------------------------------------
  bool push(T value) {
    if (closed_.load(std::memory_order_acquire)) return false;  // close/abort 后立刻收手
    const std::size_t t = tail_.load(std::memory_order_relaxed);
    if (t - head_cache_ >= cap_ && !wait_for_space(t)) return false;
    slots_[t & mask_].emplace(std::move(value));
    tail_.store(t + 1, std::memory_order_release);
    note_peak(t);
    // 消费者可能在睡：队列原来是空的，或它自己登记了等待
    if (t == head_cache_ || consumer_waiting_.load(std::memory_order_relaxed) != 0) {
      data_cv_.notify_all();
    }
    return true;
  }

  bool try_push(T value) {
    if (closed_.load(std::memory_order_acquire)) return false;
    const std::size_t t = tail_.load(std::memory_order_relaxed);
    if (t - head_cache_ >= cap_) {
      head_cache_ = head_.load(std::memory_order_acquire);
      if (t - head_cache_ >= cap_) return false;
    }
    slots_[t & mask_].emplace(std::move(value));
    tail_.store(t + 1, std::memory_order_release);
    note_peak(t);
    if (t == head_cache_ || consumer_waiting_.load(std::memory_order_relaxed) != 0) {
      data_cv_.notify_all();
    }
    return true;
  }

  // ------------------------------------------------------------------
  // 消费者侧（必须只有一个线程调用）
  // ------------------------------------------------------------------
  std::optional<T> pop() {
    if (aborted_.load(std::memory_order_acquire)) return std::nullopt;  // 中止：不再排空
    const std::size_t h = head_.load(std::memory_order_relaxed);
    if (h == tail_cache_) tail_cache_ = tail_.load(std::memory_order_acquire);

    if (h == tail_cache_) {
      if (closed_.load(std::memory_order_acquire)) {
        // 关键：必须以 closed_ 的 acquire 作为同步点再确认一次尾部。
        // close() 在最后一次 push 之后（程序序），因此这里重读 tail_ 必然能看到它，
        // 否则「看到空 -> 看到 closed」之间的 push 会被 EOS 吞掉。
        tail_cache_ = tail_.load(std::memory_order_acquire);
        if (h == tail_cache_) return std::nullopt;  // 真的排空了
      } else if (!wait_for_data(h)) {
        if (aborted_.load(std::memory_order_acquire)) return std::nullopt;  // abort 语义：丢弃
        tail_cache_ = tail_.load(std::memory_order_acquire);  // 等待被 close 打断：先取完
        if (h == tail_cache_) return std::nullopt;
      }
    }
    return take(h);
  }

  std::optional<T> try_pop() {
    if (aborted_.load(std::memory_order_acquire)) return std::nullopt;
    const std::size_t h = head_.load(std::memory_order_relaxed);
    if (h == tail_cache_) tail_cache_ = tail_.load(std::memory_order_acquire);
    if (h == tail_cache_ && closed_.load(std::memory_order_acquire)) {
      tail_cache_ = tail_.load(std::memory_order_acquire);  // 同上：以 closed_ 为同步点确认
    }
    if (h == tail_cache_) return std::nullopt;
    return take(h);
  }

  // ------------------------------------------------------------------
  // 关闭 / 观测
  // ------------------------------------------------------------------
  void close() noexcept override {
    if (closed_.exchange(true, std::memory_order_acq_rel)) return;
    data_cv_.notify_all();
    space_cv_.notify_all();
  }

  void abort() noexcept override {
    aborted_.store(true, std::memory_order_release);
    close();
  }

  // 快照用；从任意线程调用都安全（略有延迟是可接受的）
  [[nodiscard]] std::size_t size() const noexcept override {
    // 先读 tail 再读 head：若期间队列恰好被抽空，head 可能反超，此时归 0
    const std::size_t tail = tail_.load(std::memory_order_acquire);
    const std::size_t head = head_.load(std::memory_order_acquire);
    return head >= tail ? 0 : tail - head;
  }
  [[nodiscard]] std::size_t capacity() const noexcept override { return cap_; }
  [[nodiscard]] std::size_t peak() const noexcept override {
    return peak_.load(std::memory_order_relaxed);
  }
  [[nodiscard]] bool closed() const noexcept { return closed_.load(std::memory_order_acquire); }
  [[nodiscard]] bool aborted() const noexcept { return aborted_.load(std::memory_order_acquire); }

  // 统计挂载点：只在启动前设置（推进本队的生产者/消费者节点的等待时间）
  void set_push_wait_counter(std::atomic<std::uint64_t>* counter) noexcept { push_wait_ = counter; }
  void set_pop_wait_counter(std::atomic<std::uint64_t>* counter) noexcept { pop_wait_ = counter; }

 private:
  std::optional<T> take(std::size_t h) {
    std::optional<T> value = std::move(slots_[h & mask_]);
    slots_[h & mask_].reset();
    head_.store(h + 1, std::memory_order_release);
    // 生产者可能在等空间：弹出前队列是满的（tail_cache_ - h == cap_），或它登记了等待
    if (tail_cache_ == h + cap_ || producer_waiting_.load(std::memory_order_relaxed) != 0) {
      space_cv_.notify_all();
    }
    return value;
  }

  // 高水位只在接近新纪录时才做一次真实的 head_ 读取，避免常态跨核访问
  // 这里同时干两件事，别把它们绑在一起：
  //   1) 刷新生产者缓存的 head_（决定 push 快路径要不要跨核读）；
  //   2) 记录高水位（纯统计）。
  // 用生产者**私有**的普通成员 peak_hint_ 当刷新阈值：它没有跨线程读者，
  // 所以一次 load+compare 就够；原子量 peak_ 只在统计开启时才写。
  // 反面教材：统计关闭时如果整个跳过，head_cache_ 会一直陈旧，
  // 每个元素都退化成一次跨核 head_ 读（实测慢一倍）。
  void note_peak(std::size_t t) noexcept {
    if (t + 1 - head_cache_ <= peak_hint_) return;
    head_cache_ = head_.load(std::memory_order_acquire);
    const std::size_t size = t + 1 - head_cache_;
    peak_hint_ = size;
    if constexpr (kStatsEnabled) {
      peak_.store(size, std::memory_order_relaxed);
    }
  }

  bool wait_for_space(std::size_t t) {
    detail::WaitTimer waited(push_wait_);
    int pause_gap = 1;
    for (int i = 0; i < kSpinRounds; ++i) {
      if (closed_.load(std::memory_order_acquire)) return false;
      head_cache_ = head_.load(std::memory_order_acquire);
      if (t - head_cache_ < cap_) return true;
      // 关键：不要每一轮都去读对方独占的 head_ —— 读会把该 cache line 从对方的
      // Modified 拉成 Shared，对方下一次 store 就得重新抢独占权（RFO），
      // 结果"等得更勤"反而拖慢真正的瓶颈阶段。
      // 轮询间隔指数退避：短等仍然密集探测（延迟不变），长等自动稀疏（流量降下来）。
      for (int j = 0; j < pause_gap; ++j) detail::cpu_relax();
      if (pause_gap < kMaxPauseGap) pause_gap *= 2;
    }
    for (int i = 0; i < kYieldRounds; ++i) {
      if (closed_.load(std::memory_order_acquire)) return false;
      head_cache_ = head_.load(std::memory_order_acquire);
      if (t - head_cache_ < cap_) return true;
      std::this_thread::yield();
    }

    // 登记“我要睡”，让消费者取走元素后主动叫醒我（丢了也不致命，下面有超时兜底）
    producer_waiting_.store(1, std::memory_order_seq_cst);
    bool ready = false;
    for (;;) {
      if (closed_.load(std::memory_order_acquire)) break;
      head_cache_ = head_.load(std::memory_order_acquire);
      if (t - head_cache_ < cap_) {
        ready = true;
        break;
      }
      std::unique_lock lock(space_m_);
      space_cv_.wait_for(lock, detail::next_backoff(space_backoff_us_, kBackoffMaxUs), [this, t] {
        return closed_.load(std::memory_order_acquire) ||
               (t - head_.load(std::memory_order_acquire) < cap_);
      });
    }
    producer_waiting_.store(0, std::memory_order_seq_cst);
    space_backoff_us_ = kBackoffMinUs;
    return ready;
  }

  bool wait_for_data(std::size_t h) {
    detail::WaitTimer waited(pop_wait_);
    int pause_gap = 1;
    for (int i = 0; i < kSpinRounds; ++i) {
      tail_cache_ = tail_.load(std::memory_order_acquire);
      if (tail_cache_ != h) return true;
      if (aborted_.load(std::memory_order_relaxed)) return false;
      for (int j = 0; j < pause_gap; ++j) detail::cpu_relax();  // 同上：别抢对方的行
      if (pause_gap < kMaxPauseGap) pause_gap *= 2;
    }
    for (int i = 0; i < kYieldRounds; ++i) {
      tail_cache_ = tail_.load(std::memory_order_acquire);
      if (tail_cache_ != h) return true;
      if (aborted_.load(std::memory_order_acquire)) return false;
      std::this_thread::yield();
    }

    consumer_waiting_.store(1, std::memory_order_seq_cst);
    bool ready = false;
    for (;;) {
      if (aborted_.load(std::memory_order_acquire)) break;
      tail_cache_ = tail_.load(std::memory_order_acquire);
      if (tail_cache_ != h) {
        ready = true;
        break;
      }
      if (closed_.load(std::memory_order_acquire)) break;
      std::unique_lock lock(data_m_);
      data_cv_.wait_for(lock, detail::next_backoff(data_backoff_us_, kBackoffMaxUs), [this, h] {
        return aborted_.load(std::memory_order_acquire) ||
               closed_.load(std::memory_order_acquire) ||
               tail_.load(std::memory_order_acquire) != h;
      });
    }
    consumer_waiting_.store(0, std::memory_order_seq_cst);
    data_backoff_us_ = kBackoffMinUs;
    return ready;
  }

  const std::size_t cap_;
  const std::size_t mask_;
  std::vector<std::optional<T>> slots_;

  alignas(kCacheLine) std::atomic<std::size_t> head_{0};  // 消费者写
  alignas(kCacheLine) std::size_t head_cache_ = 0;        // 生产者缓存
  alignas(kCacheLine) std::atomic<std::size_t> tail_{0};  // 生产者写
  alignas(kCacheLine) std::size_t tail_cache_ = 0;        // 消费者缓存
  std::size_t peak_hint_ = 0;                         // 生产者线程私有
  alignas(kCacheLine) std::atomic<std::size_t> peak_{0};  // 只给快照读
  std::atomic<bool> closed_{false};
  std::atomic<bool> aborted_{false};
  alignas(kCacheLine) std::atomic<unsigned> producer_waiting_{0};  // 慢路径登记
  alignas(kCacheLine) std::atomic<unsigned> consumer_waiting_{0};

  std::mutex space_m_;
  std::condition_variable space_cv_;
  std::mutex data_m_;
  std::condition_variable data_cv_;
  unsigned space_backoff_us_ = kBackoffMinUs;  // 生产者私有
  unsigned data_backoff_us_ = kBackoffMinUs;   // 消费者私有
  std::atomic<std::uint64_t>* push_wait_ = nullptr;
  std::atomic<std::uint64_t>* pop_wait_ = nullptr;
};

}  // namespace utils::pipeline
