// SPDX-License-Identifier: MIT
//
// artinx/utils 的队列（节点之间的“传送带”）
//
// 只有一种实现：无锁 SPSC 环形队列。这来自一条硬约束 ——
// 流水线严格串联，且外部投喂也只允许单个 feeder 线程，因此每条队列恰好一个生产者、
// 一个消费者。需要多生产者时请在流水线**外面**先串行化（一把锁 + 单 feeder 线程），
// 这样“顺序确定 + 无锁快路径”两个性质才能同时成立。
//
// 线程契约：push 只允许单线程调用；pop 只允许单线程调用；
//           close()/abort()/heartbeat()/size()/peak()/progress()/closed() 任意线程安全。
//
// 公共语义：
//   * push()  队列满时阻塞                  —— 这就是背压：下游不消费，上游自然减速
//   * pop()   队列空时阻塞，返回 nullopt 表示上游已关闭且已排空（EOS）
//   * close() 优雅关闭：生产者立刻收到 false，消费者仍可取走剩余数据
//   * abort() 强制中止：唤醒所有等待者，消费者立刻返回 EOS（不排空，异常路径用）
//
// ---------------------------------------------------------------------------
// 等待策略（P0 改造后）
//
// 快路径一个字都没动：容量向上取整到 2 的幂、掩码取模、双方各缓存对方索引，
// 正常路径几乎不互相碰 cache line（实测 ~2.4ns/次推送）。
//
// 慢路径改成 **无超时的 std::atomic::wait/notify**，因此：
//   * 不再有“每次等待的硬编码时长 / 退避起点 / 退避上限”；
//   * 不再有 mutex 与 condition_variable（唤醒往返从 ~59µs 降到 ~3µs）；
//   * 不再有超时唤醒（旧实现里每次超时约 11.5µs CPU，长等待要付 log2(T/上限) 次）。
//
// 为什么能无超时：`atomic::wait(v)` 的语义是**值变了才返回**，所以“唤醒”这件事
// 由值本身承载 —— 对方每次 push/pop 都会改这个字，close/abort/心跳也会改它。
// 等待方在睡前复检谓词，醒来后再复检一次，因此不存在“通知丢失导致永久睡眠”的
// 正确性依赖（通知只是把睡着的线程叫醒，值不变它自己会继续睡）。
//
// 唯一的工程细节：notify 是**门控**的（“队列原来是空的/满的” + 等待者登记标志），
// 目的是别在快路径上白付一次 notify（实测约 3.9ns/次）。门控是启发式的、可能漏发，
// 漏发的后果由看门狗兜底：无进展超过阈值 → 先 heartbeat()（翻转心跳位叫醒所有人），
// 仍无进展才 abort 并带诊断。所以“兜底”从每次等待的超时，变成了流水线级的心跳。
// ---------------------------------------------------------------------------
#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

#include "utils/pipeline/config.hpp"

namespace utils::pipeline {

using Clock = std::chrono::steady_clock;

// 队列满了怎么办（每条边独立配置，见 README「容量与溢出策略」）：
//   Block     : 阻塞生产者（背压），不丢数据 —— 默认
//   Throw     : 立刻抛 OverflowError（溢出即错误），不丢数据
//   Drop      : 丢掉**新**的这一条，不阻塞（生产者自己的决定，零成本）
//   Conflate  : 丢掉**最旧**的那一条，不阻塞；消费者总是拿到最新的一条
//               （实现：生产者只推进一个"丢弃水位"，不碰槽位 ⇒ 任意 T 都安全，
//                旧值由消费者在读到时正常析构 ⇒ 无泄漏、无需 disposer）
enum class Overflow { Block, Throw, Drop, Conflate };

// 溢出即错（Overflow::Throw）时抛出的异常，会经 runner 传播、在 run()/wait() 重抛
class OverflowError : public std::runtime_error {
 public:
  explicit OverflowError(std::size_t capacity)
      : std::runtime_error("utils::pipeline: 队列已满（capacity=" + std::to_string(capacity) +
                           "），Overflow 策略为 Throw") {}
};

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

// 类型擦除接口：PipelineState 靠它统一关闭/中止/心跳所有队列。
class ChannelBase {
 public:
  ChannelBase() = default;
  ChannelBase(const ChannelBase&) = delete;
  ChannelBase& operator=(const ChannelBase&) = delete;
  virtual ~ChannelBase() = default;

  virtual void close() noexcept = 0;
  virtual void abort() noexcept = 0;
  // 看门狗心跳：把睡着的等待者全部叫醒（值会变），让它们重查谓词后继续睡
  virtual void heartbeat() noexcept = 0;
  [[nodiscard]] virtual std::uint64_t progress() const noexcept = 0;
  [[nodiscard]] virtual std::size_t size() const noexcept = 0;
  [[nodiscard]] virtual std::size_t capacity() const noexcept = 0;
  [[nodiscard]] virtual std::size_t peak() const noexcept = 0;
};

// ===========================================================================
// Channel<T>：单生产者单消费者无锁环形队列
//
// 每方向一个 64 位“打包状态字”：低 61 位是索引，高 3 位是控制位。
// 索引本身就是 atomic::wait 的等待目标 —— 索引一变，等待者就醒，
// 不需要额外的 epoch 变量（那会多一次共享行写入）。
// ===========================================================================
template <class T>
class Channel final : public ChannelBase {
  static_assert(std::is_move_constructible_v<T>, "Channel<T>: T 必须可移动构造");

 public:
  using value_type = T;

  static constexpr std::size_t kCacheLine = 64;  // 假定 cache line 64B（x86/arm64 通用）

 private:
  static constexpr std::uint64_t kIndexMask = (std::uint64_t{1} << 61) - 1;
  static constexpr std::uint64_t kHeartbeatBit = std::uint64_t{1} << 61;  // 看门狗翻转
  static constexpr std::uint64_t kClosedBit = std::uint64_t{1} << 62;
  static constexpr std::uint64_t kAbortedBit = std::uint64_t{1} << 63;

  // 自旋阶段的两个常数（依据见 README「等待策略」）：
  //   kMaxPauseGap：轮询间隔上限 ≈ 一次 cache line 转移的时间尺度（本机 ~60ns）；
  //                 比这更慢就没有信息增益。间隔从 1 开始倍增，短等待仍然密集探测。
  //   kSpinRounds ：自旋总预算 ≈ “换个办法要付的代价”（睡一觉是 µs 量级），
  //                 之后转入无超时阻塞，由对方 notify 唤醒。
  static constexpr int kClaimSpins = 256;  // Conflate：认领冲突时的有界自旋（对方只在搬一条数据）
  static constexpr int kSpinRounds = 16;
  static constexpr int kMaxPauseGap = 64;
  static constexpr int kYieldRounds = 2;

 public:
  explicit Channel(std::size_t capacity, Overflow policy = Overflow::Block)
      : cap_(detail::round_up_pow2(capacity == 0 ? 1 : capacity)),
        mask_(cap_ - 1),
        slots_(cap_),
        policy_(policy) {
    // Conflate 需要"每槽认领位"：生产者会绕过"已消费"复用槽位，而消费者"判作废"与
    // "读槽位"必须原子地排他，否则会读到正在被覆盖的值（数据竞争）。
    // 认领位与载荷分开 ⇒ 载荷仍可以是任意 T（不需要平凡拷贝/句柄/disposer）。
    if (policy_ == Overflow::Conflate) {
      claim_.reset(new std::atomic<std::uint8_t>[cap_]);
      for (std::size_t i = 0; i < cap_; ++i) claim_[i].store(0, std::memory_order_relaxed);
    }
  }

  [[nodiscard]] Overflow policy() const noexcept { return policy_; }

  // ------------------------------------------------------------------
  // 生产者侧（必须只有一个线程调用）
  // ------------------------------------------------------------------
  bool push(T value) {
    if (closed_.load(std::memory_order_acquire)) return false;  // close/abort 后立刻收手
    const std::uint64_t t = tail_;                              // 生产者私有索引
    if (t - effective_head_() >= cap_) {
      // 可能满：先刷新一次对方的索引，避免用陈旧缓存误判/误丢
      head_cache_ = head_state_.load(std::memory_order_acquire) & kIndexMask;
      if (t - effective_head_() >= cap_) {
        switch (policy_) {
          case Overflow::Block:
            if (!wait_for_space(t)) return false;
            break;
          case Overflow::Throw:
            note_overflow_(false);  // 记"满被触发"，但没有数据被丢
            throw OverflowError(cap_);
          case Overflow::Drop:
            note_overflow_(true);  // 丢新的这一条
            return false;
          case Overflow::Conflate: {
            // 丢最旧那条（索引 w）并复用它所在槽位 —— 两个前提：
            //   ① 必须**以新鲜的 head 重算** w：缓存偏旧时会把"消费者已取走"的条误算成丢弃
            //      （症状：dropped + 收到 > 总数）；
            //   ② 必须**先认领槽位**：消费者可能正在读它（认领保证"读"与"复用"互斥）。
            head_cache_ = head_state_.load(std::memory_order_acquire) & kIndexMask;
            const std::uint64_t w = effective_head_();
            if (t - w < cap_) break;  // 其实还有空间：走正常写入
            const std::size_t i = w & mask_;
            int spins = 0;
            while (!claim_slot_(i)) {
              if (++spins > kClaimSpins) {  // 极小概率：兜底丢新的，绝不无限等
                note_overflow_(true);
                return false;
              }
              detail::cpu_relax();
            }
            // 认领后复验：这条是否仍是"最旧活数据"（消费者可能在这之间取走了它）
            head_cache_ = head_state_.load(std::memory_order_acquire) & kIndexMask;
            if (head_cache_ > w) {
              release_slot_(i);
              const std::uint64_t head_now = head_state_.load(std::memory_order_acquire) & kIndexMask;
              if (t - head_now >= cap_) {  // 仍然满（换了条最旧的）：兜底丢新的
                note_overflow_(true);
                return false;
              }
              break;  // 已有空间：走正常写入
            }
            my_watermark_ = w + 1;  // 标记该条作废（消费者会跳过、且不碰槽位）
            drop_watermark_.store(my_watermark_, std::memory_order_release);
            slots_[i].emplace(std::move(value));  // 独占该槽：emplace 会先析构旧内容
            release_slot_(i);
            note_overflow_(true);  // 丢最旧的那一条（计入 dropped/overflow_events）
            tail_ = t + 1;
            tail_state_.store(t + 1, std::memory_order_release);
            note_peak(t);
            if (t == head_cache_ || consumer_waiting_.load(std::memory_order_relaxed) != 0) {
              tail_state_.notify_one();
            }
            return true;
          }
        }
      }
    }
    slots_[t & mask_].emplace(std::move(value));
    tail_ = t + 1;
    // 发布：这个字的值一定变化 ⇒ 等空间的一方必然能观察到（或由下面的 notify 叫醒）
    tail_state_.store(t + 1, std::memory_order_release);
    note_peak(t);
    // 消费者可能在睡：队列原来是空的，或它登记了等待（门控只为省掉一次 notify）
    if (t == head_cache_ || consumer_waiting_.load(std::memory_order_relaxed) != 0) {
      tail_state_.notify_one();
    }
    return true;
  }

  bool try_push(T value) {
    if (closed_.load(std::memory_order_acquire)) return false;
    const std::uint64_t t = tail_;
    if (t - head_cache_ >= cap_) {
      head_cache_ = head_state_.load(std::memory_order_acquire) & kIndexMask;
      if (t - head_cache_ >= cap_) return false;
    }
    slots_[t & mask_].emplace(std::move(value));
    tail_ = t + 1;
    tail_state_.store(t + 1, std::memory_order_release);
    note_peak(t);
    if (t == head_cache_ || consumer_waiting_.load(std::memory_order_relaxed) != 0) {
      tail_state_.notify_one();
    }
    return true;
  }

  // ------------------------------------------------------------------
  // 消费者侧（必须只有一个线程调用）
  // ------------------------------------------------------------------
  std::optional<T> pop() {
    for (;;) {
    if (aborted_.load(std::memory_order_acquire)) return std::nullopt;  // 中止：不再排空
    const std::uint64_t h = head_;                                      // 消费者私有索引
    if (h == tail_cache_) tail_cache_ = tail_state_.load(std::memory_order_acquire) & kIndexMask;

    if (h == tail_cache_) {
      if (closed_.load(std::memory_order_acquire)) {
        // 关键：必须以 closed_ 的 acquire 作为同步点再确认一次尾部。
        // close() 在最后一次 push 之后（程序序），因此这里重读必然能看到它，
        // 否则「看到空 -> 看到 closed」之间的 push 会被 EOS 吞掉。
        tail_cache_ = tail_state_.load(std::memory_order_acquire) & kIndexMask;
        if (h == tail_cache_) return std::nullopt;  // 真的排空了
      } else if (!wait_for_data(h)) {
        if (aborted_.load(std::memory_order_acquire)) return std::nullopt;  // abort 语义：丢弃
        tail_cache_ = tail_state_.load(std::memory_order_acquire) & kIndexMask;  // 先取完
        if (h == tail_cache_) return std::nullopt;
      }
    }
    if (stale_(h)) { advance_head_(h); continue; }  // 作废的旧值：只推进 head，不碰槽位
    if (auto value = take(h); value.has_value()) return value;
    // take 返回空 = 认领失败/复检作废：已推进 head，继续取下一条
    }
  }

  std::optional<T> try_pop() {
    if (aborted_.load(std::memory_order_acquire)) return std::nullopt;
    const std::uint64_t h = head_;
    if (h == tail_cache_) tail_cache_ = tail_state_.load(std::memory_order_acquire) & kIndexMask;
    if (h == tail_cache_ && closed_.load(std::memory_order_acquire)) {
      tail_cache_ = tail_state_.load(std::memory_order_acquire) & kIndexMask;  // 同上
    }
    for (;;) {
      if (h == tail_cache_) return std::nullopt;
      if (stale_(h)) {
        advance_head_(h);
        tail_cache_ = tail_state_.load(std::memory_order_acquire) & kIndexMask;
        continue;
      }
      if (auto value = take(h); value.has_value()) return value;
      tail_cache_ = tail_state_.load(std::memory_order_acquire) & kIndexMask;
    }
  }

  // 看队头但**不消费**（零拷贝，返回槽内引用）。单消费者前提下安全：
  // 生产者只会写"还没发布"的槽位，占用不变量保证它不会回头改未消费的格子。
  // 引用在下一次 pop()/try_pop()/skip() 之后失效。
  [[nodiscard]] const T* peek() {
    for (;;) {
      if (aborted_.load(std::memory_order_acquire)) return nullptr;
      std::uint64_t h = head_;  // 消费者私有索引
      if (h == tail_cache_) tail_cache_ = tail_state_.load(std::memory_order_acquire) & kIndexMask;
      if (h == tail_cache_) return nullptr;  // 空（或已关且空）
      if (uses_claim_()) {
        // Conflate 边上"看而不取"没有意义：这条随时可能被顶掉 ⇒ 不提供 peek
        return nullptr;
      }
      const std::optional<T>& slot = slots_[h & mask_];
      return slot.has_value() ? &*slot : nullptr;
    }
  }

  // 丢弃 n 条：**不移动值**，只析构槽位并推进 head（比 n 次 try_pop 便宜），
  // 释放出来的空间会通知生产者。返回实际丢弃条数。
  std::size_t skip(std::size_t n) {
    if (aborted_.load(std::memory_order_acquire)) return 0;
    std::size_t done = 0;
    bool was_full = false;
    while (done < n) {
      const std::uint64_t h = head_;
      if (h == tail_cache_) tail_cache_ = tail_state_.load(std::memory_order_acquire) & kIndexMask;
      if (h == tail_cache_) break;  // 空
      if (stale_(h)) {  // 作废的旧值：只推进 head（不碰槽位），不计入用户丢弃数
        advance_head_(h);
        continue;
      }
      if (tail_cache_ == h + cap_) was_full = true;
      slots_[h & mask_].reset();  // 只析构，不搬值
      head_ = h + 1;
      head_state_.store(h + 1, std::memory_order_release);
      ++done;
    }
    if (done > 0 && (was_full || producer_waiting_.load(std::memory_order_relaxed) != 0)) {
      head_state_.notify_one();
    }
    return done;
  }

  // ------------------------------------------------------------------
  // 关闭 / 心跳 / 观测
  // ------------------------------------------------------------------
  void close() noexcept override {
    if (closed_.exchange(true, std::memory_order_acq_rel)) return;
    // 值必须变，睡着的等待者才会醒（atomic::wait 是“值变了才返回”）
    head_state_.fetch_or(kClosedBit, std::memory_order_release);
    tail_state_.fetch_or(kClosedBit, std::memory_order_release);
    head_state_.notify_all();
    tail_state_.notify_all();
  }

  void abort() noexcept override {
    aborted_.store(true, std::memory_order_release);
    head_state_.fetch_or(kAbortedBit, std::memory_order_release);
    tail_state_.fetch_or(kAbortedBit, std::memory_order_release);
    close();
  }

  // 看门狗用：翻转心跳位 → 值变化 → 所有睡着的等待者醒来重查谓词。
  // 用来兜底“门控漏发 notify”这种极小概率事件（见文件头的说明）。
  void heartbeat() noexcept override {
    head_state_.fetch_xor(kHeartbeatBit, std::memory_order_release);
    tail_state_.fetch_xor(kHeartbeatBit, std::memory_order_release);
    head_state_.notify_all();
    tail_state_.notify_all();
  }

  // 看门狗用：一条队列的“进展总量”（两端索引之和），零成本读取
  [[nodiscard]] std::uint64_t progress() const noexcept override {
    return (head_state_.load(std::memory_order_relaxed) & kIndexMask) +
           (tail_state_.load(std::memory_order_relaxed) & kIndexMask);
  }

  // 快照用；从任意线程调用都安全（略有延迟是可接受的）
  [[nodiscard]] std::size_t size() const noexcept override {
    const std::uint64_t tail = tail_state_.load(std::memory_order_acquire) & kIndexMask;
    const std::uint64_t head = head_state_.load(std::memory_order_acquire) & kIndexMask;
    return head >= tail ? 0 : static_cast<std::size_t>(tail - head);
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
  // 溢出记账挂载点（只在启动前设置）：被丢弃的元素数与"满被触发"次数
  void set_overflow_counters(std::atomic<std::uint64_t>* dropped,
                            std::atomic<std::uint64_t>* events) noexcept {
    dropped_ = dropped;
    overflow_events_ = events;
  }

 private:
  // 溢出记账（只有生产者写，故用 load+store；不需要 RMW）
  void note_overflow_(bool data_lost) noexcept {
    if (overflow_events_ != nullptr) {
      overflow_events_->store(overflow_events_->load(std::memory_order_relaxed) + 1,
                              std::memory_order_relaxed);
    }
    if (data_lost && dropped_ != nullptr) {
      dropped_->store(dropped_->load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
    }
  }

  // 生产者眼里"最旧的有效数据" = max(对方已消费到的位置, 我推进过的丢弃水位)
  [[nodiscard]] std::uint64_t effective_head_() const noexcept {
    return head_cache_ < my_watermark_ ? my_watermark_ : head_cache_;
  }

  // 该条是否已被 conflate 作废（只有 Conflate 策略会推进水位）
  [[nodiscard]] bool stale_(std::uint64_t h) const noexcept {
    return policy_ == Overflow::Conflate && drop_watermark_.load(std::memory_order_acquire) > h;
  }

  // 消费者侧跳过作废项：**只推进 head，绝不碰槽位**。
  // 因为 Conflate 下生产者会绕过"已消费"直接复用槽位，那个槽里可能已经放了新值 ✗；
  // 作废值的析构归属是"下一次复用它的生产者"（optional::emplace 会先析构旧内容）
  // 或通道析构（vector 析构时统一销毁）—— 于是无泄漏、无双重析构、也不需要 disposer。
  void discard_stale_(std::uint64_t h) noexcept {
    head_ = h + 1;
    head_state_.store(h + 1, std::memory_order_release);
    if (producer_waiting_.load(std::memory_order_relaxed) != 0) head_state_.notify_one();
  }

  // 推进消费者索引（作废项跳过 / 正常消费共用）
  void advance_head_(std::uint64_t h) noexcept {
    head_ = h + 1;
    head_state_.store(h + 1, std::memory_order_release);  // 发布：值变化 ⇒ 等空间的一方能观察到
    // 生产者可能在等空间：弹出前队列是满的，或它登记了等待
    if (tail_cache_ == h + cap_ || producer_waiting_.load(std::memory_order_relaxed) != 0) {
      head_state_.notify_one();
    }
  }

  // 取走索引 h 的值；返回 nullopt 表示"该条已作废"（调用方应继续取下一条）
  std::optional<T> take(std::uint64_t h) {
    const std::size_t i = h & mask_;
    if (uses_claim_()) {
      // 认领该槽：拿不到 ⇒ 生产者正在复用它（这条已被顶掉）
      int spins = 0;
      while (!claim_slot_(i)) {
        if (++spins > kClaimSpins) {
          advance_head_(h);
          return std::nullopt;
        }
        detail::cpu_relax();
      }
      // 认领保护下复检水位：作废就释放认领并跳过（绝不读该槽）
      if (stale_(h)) {
        release_slot_(i);
        advance_head_(h);
        return std::nullopt;
      }
    }
    std::optional<T> value = std::move(slots_[i]);
    slots_[i].reset();
    // 顺序很关键：**先发布 head，再释放认领**。
    // 若反过来（先释放再发布），生产者在复验时还会看到这条"活着"，于是把一条已经
    // 投递出去的条也计成丢弃 ⇒ 统计多算 1~2 条（数据本身没错，只是计数不准）。
    advance_head_(h);
    if (uses_claim_()) release_slot_(i);
    return value;
  }

  // ---- 认领位（只在 Conflate 边分配/使用；其余策略零成本）----
  [[nodiscard]] bool uses_claim_() const noexcept { return policy_ == Overflow::Conflate; }
  [[nodiscard]] bool claim_slot_(std::size_t i) noexcept {
    std::uint8_t expected = 0;
    return claim_[i].compare_exchange_strong(expected, 1, std::memory_order_acq_rel,
                                             std::memory_order_relaxed);
  }
  void release_slot_(std::size_t i) noexcept { claim_[i].store(0, std::memory_order_release); }

  // 高水位只在接近新纪录时才做一次真实的读取，避免常态跨核访问。
  // 注意它同时承担“刷新生产者缓存的 head_cache_”的职责：否则 push 快路径会退化成
  // 每个元素一次跨核读（实测慢一倍）。
  void note_peak(std::uint64_t t) noexcept {
    if (t + 1 - head_cache_ <= peak_hint_) return;
    head_cache_ = head_state_.load(std::memory_order_acquire) & kIndexMask;
    const std::uint64_t size = t + 1 - head_cache_;
    peak_hint_ = static_cast<std::size_t>(size);
    if constexpr (kStatsEnabled) {
      peak_.store(peak_hint_, std::memory_order_relaxed);
    }
  }

  bool wait_for_space(std::uint64_t t) {
    detail::WaitTimer waited(push_wait_);
    int gap = 1;
    for (int i = 0; i < kSpinRounds; ++i) {
      if (closed_.load(std::memory_order_acquire)) return false;
      head_cache_ = head_state_.load(std::memory_order_acquire) & kIndexMask;
      if (t - head_cache_ < cap_) return true;
      // 不要每一轮都去读对方独占的 head_：读会把该 cache line 从对方的 Modified
      // 拉成 Shared，逼对方下一次 store 重新抢独占权（RFO）。间隔倍增：短等待仍然
      // 密集探测（不增延迟），长等待自动稀疏（少抢对方的行）。
      for (int j = 0; j < gap; ++j) detail::cpu_relax();
      if (gap < kMaxPauseGap) gap *= 2;
    }
    for (int i = 0; i < kYieldRounds; ++i) {
      if (closed_.load(std::memory_order_acquire)) return false;
      head_cache_ = head_state_.load(std::memory_order_acquire) & kIndexMask;
      if (t - head_cache_ < cap_) return true;
      std::this_thread::yield();
    }

    // 无超时阻塞：对方的每次 pop 都会改 head_state_ 的值，close/abort/心跳也会。
    // 只在“真的要睡”时登记：自旋阶段我们自己在轮询值，不需要对方 notify；
    // 而这次 store 落在一条共享行上，放早了会变成每元素一次共享行写入（实测 3.4 → 15ns）。
    producer_waiting_.store(1, std::memory_order_release);
    for (;;) {
      if (closed_.load(std::memory_order_acquire)) {
        producer_waiting_.store(0, std::memory_order_release);
        return false;
      }
      const std::uint64_t observed = head_state_.load(std::memory_order_acquire);
      head_cache_ = observed & kIndexMask;
      if (t - head_cache_ < cap_) {
        producer_waiting_.store(0, std::memory_order_release);
        return true;
      }
      // 值已经变过就直接返回；没变才睡（睡了也只会被值变化/notify 唤醒）
      head_state_.wait(observed, std::memory_order_acquire);
    }
  }

  bool wait_for_data(std::uint64_t h) {
    detail::WaitTimer waited(pop_wait_);
    int gap = 1;
    for (int i = 0; i < kSpinRounds; ++i) {
      if (aborted_.load(std::memory_order_relaxed)) return false;
      tail_cache_ = tail_state_.load(std::memory_order_acquire) & kIndexMask;
      if (tail_cache_ != h) return true;
      for (int j = 0; j < gap; ++j) detail::cpu_relax();
      if (gap < kMaxPauseGap) gap *= 2;
    }
    for (int i = 0; i < kYieldRounds; ++i) {
      if (aborted_.load(std::memory_order_acquire)) return false;
      tail_cache_ = tail_state_.load(std::memory_order_acquire) & kIndexMask;
      if (tail_cache_ != h) return true;
      std::this_thread::yield();
    }

    // 同上：只在真的要睡时登记
    consumer_waiting_.store(1, std::memory_order_release);
    for (;;) {
      if (aborted_.load(std::memory_order_acquire)) {
        consumer_waiting_.store(0, std::memory_order_release);
        return false;
      }
      const std::uint64_t observed = tail_state_.load(std::memory_order_acquire);
      tail_cache_ = observed & kIndexMask;
      if (tail_cache_ != h) {
        consumer_waiting_.store(0, std::memory_order_release);
        return true;
      }
      if (closed_.load(std::memory_order_acquire)) {
        consumer_waiting_.store(0, std::memory_order_release);
        return false;
      }
      tail_state_.wait(observed, std::memory_order_acquire);
    }
  }

  const std::size_t cap_;
  const std::size_t mask_;
  std::vector<std::optional<T>> slots_;
  const Overflow policy_ = Overflow::Block;
  std::unique_ptr<std::atomic<std::uint8_t>[]> claim_;  // 仅 Conflate 分配（每槽一个认领位）
  std::uint64_t my_watermark_ = 0;                                // 生产者私有（已推进的丢弃水位）
  alignas(kCacheLine) std::atomic<std::uint64_t> drop_watermark_{0};  // 生产者写、消费者读

  alignas(kCacheLine) std::atomic<std::uint64_t> head_state_{0};  // 消费者发布：索引 | 控制位
  alignas(kCacheLine) std::uint64_t head_ = 0;                    // 消费者私有索引
  std::uint64_t tail_cache_ = 0;                                  // 消费者缓存的对方索引
  alignas(kCacheLine) std::atomic<std::uint64_t> tail_state_{0};  // 生产者发布
  alignas(kCacheLine) std::uint64_t tail_ = 0;                    // 生产者私有索引
  std::uint64_t head_cache_ = 0;                                  // 生产者缓存的对方索引
  std::size_t peak_hint_ = 0;                                     // 生产者线程私有
  alignas(kCacheLine) std::atomic<std::size_t> peak_{0};          // 只给快照读
  std::atomic<bool> closed_{false};
  std::atomic<bool> aborted_{false};
  alignas(kCacheLine) std::atomic<unsigned> producer_waiting_{0};  // 仅作 notify 门控提示
  alignas(kCacheLine) std::atomic<unsigned> consumer_waiting_{0};
  std::atomic<std::uint64_t>* push_wait_ = nullptr;
  std::atomic<std::uint64_t>* pop_wait_ = nullptr;
  std::atomic<std::uint64_t>* dropped_ = nullptr;
  std::atomic<std::uint64_t>* overflow_events_ = nullptr;
};

}  // namespace utils::pipeline
