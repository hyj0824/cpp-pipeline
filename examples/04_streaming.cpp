// 04_streaming.cpp —— 真流式场景：外部线程投喂 + 背压 + 运行中在线观测
//
// 关键点：
//   1) make_channel_source<T>(cap) 让外部生产者像写队列一样喂数据，天然接入流水线
//   2) 下游慢 -> 上游队列填满 -> feed.send() 阻塞，这就是背压（内存不会爆）
//   3) pipeline.snapshot() 运行中可随时调用，用来做在线监控
//   4) send() 返回 false 表示流水线已经收工，生产者应当停手
#include <utils/pipeline.hpp>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <iomanip>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

namespace pl = utils::pipeline;
using Clock = std::chrono::steady_clock;

namespace {

struct Record {
  int level;
  std::uint64_t bytes;
};

double ms_since(Clock::time_point t0) {
  return std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
}

}  // namespace

int main() {
  constexpr int kRecords = 200'000;
  constexpr std::size_t kFeedCapacity = 8;  // 故意做小：背压立刻可见

  auto [head, feed] = pl::make_channel_source<Record>(kFeedCapacity);

  std::atomic<std::uint64_t> error_bytes{0};
  std::atomic<std::uint64_t> error_count{0};
  std::atomic<std::uint64_t> sent{0};
  std::atomic<std::uint64_t> blocked_in_send_ns{0};

  auto pipeline = std::move(head)  // 源头：外部投喂队列
                  | pl::Map([](Record r) { return r; }).name("passthrough")
                  | pl::Batch(64)
                  | pl::Sink([&](const std::vector<Record>& batch) {
                      // 模拟慢下游：每批 200us 的 IO
                      std::this_thread::sleep_for(std::chrono::microseconds(200));
                      for (const Record& r : batch) {
                        if (r.level >= 4) {
                          error_count.fetch_add(1, std::memory_order_relaxed);
                          error_bytes.fetch_add(r.bytes, std::memory_order_relaxed);
                        }
                      }
                    }).name("slow_io");

  pipeline.start();

  // ---- 外部生产者线程 ----
  std::jthread producer([&] {
    for (int i = 0; i < kRecords; ++i) {
      const Record r{static_cast<int>(i % 5), 64};
      const Clock::time_point t0 = Clock::now();
      const bool accepted = feed.send(r);
      blocked_in_send_ns.fetch_add(
          static_cast<std::uint64_t>(
              std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - t0).count()),
          std::memory_order_relaxed);
      if (!accepted) break;  // 下游已经关了
      sent.fetch_add(1, std::memory_order_relaxed);
    }
    feed.close();  // 发完就发 EOS（析构也会自动做）
  });

  // ---- 主线程做在线观测 ----
  const Clock::time_point t0 = Clock::now();
  while (!pipeline.finished()) {
    const pl::Stats live = pipeline.snapshot();
    std::cout << std::fixed << std::setprecision(2) << "[t=" << std::setw(6) << ms_since(t0)
              << " ms] fed=" << std::setw(7) << sent.load() << "  feed_queue=" << feed.pending()
              << '/' << kFeedCapacity << "  下游队列=" << live.nodes[1].queue_size << '/'
              << live.nodes[1].queue_capacity << "  末端已收=" << live.nodes.back().processed
              << "  生产者被背压阻塞="
              << (static_cast<double>(blocked_in_send_ns.load()) / 1e6) << " ms\n";
    std::this_thread::sleep_for(std::chrono::milliseconds(150));
  }

  const pl::Stats stats = pipeline.snapshot();
  pipeline.wait();  // 有异常会在这里重新抛出

  std::cout << '\n' << stats << '\n';
  std::cout << std::fixed << std::setprecision(2)
            << "外部生产者: 投喂 " << sent.load() << " 条, 其中阻塞等待下游共 "
            << (static_cast<double>(blocked_in_send_ns.load()) / 1e6) << " ms (背压生效)\n"
            << "统计结果  : level>=4 共 " << error_count.load() << " 条, " << error_bytes.load()
            << " bytes\n";
  return error_count.load() == 40'000 ? 0 : 1;
}
