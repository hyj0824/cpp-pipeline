// SPDX-License-Identifier: MIT
//
// vision_blocking.cpp —— 「长任务 + 大载荷 + 阻塞阶段」形态的对照（视觉/图像/GPU 推理）
//
// 形状（每路流）：
//   source ─▶ capture(2MB memset + 300µs) ─▶ preprocess(2ms CPU) ─▶ infer(5ms 阻塞，模拟 GPU)
//          ─▶ postprocess(1ms CPU) + 帧归还池
//   每条边 cap(2)、载荷 std::unique_ptr<Frame>（不可拷贝）、帧池固定块数
//
// 对比：
//   ours       每阶段一根固定线程；每条边有界队列 cap(2)
//   taskflow   tf::ScalablePipeline（全 SERIAL pipe），每 line 一个帧槽位
//              workers 可配：*共享池* vs *每路独立 Executor*
//
// 三个问题一次回答：
//   1) 阶段很长（ms 级）且阻塞时，两者的墙钟是否都逼近"GPU 阶段串行"的理论下界？
//   2) 多路流 + 共享 worker 池时，被阻塞的 pipe 会不会把池子耗尽、导致路与路互相拖累？
//   3) 等待期间烧掉多少 CPU？（本库当前的退避策略在这里不划算 —— 见 vs-taskflow.md §10）
//
// 用法：
//   taskset -c 0,2,4,6,8,10,12,14 ./vision_blocking [--streams N] [--tf-lines N] [--detail]
//
#include <utils/pipeline.hpp>

#include <taskflow/algorithm/pipeline.hpp>
#include <taskflow/taskflow.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <sys/resource.h>
#include <thread>
#include <vector>

namespace pl = utils::pipeline;
using Clock = std::chrono::steady_clock;

namespace {

constexpr std::size_t kFrameBytes = 2u * 1024 * 1024;  // 2 MB/帧
constexpr int kFrames = 200;                           // 每路帧数
constexpr int kInferMs = 5;                            // 模拟 GPU 推理：阻塞，不烧 CPU
constexpr int kPreMs = 2;                              // 前处理
constexpr int kPostMs = 1;                             // 后处理
constexpr int kCaptureUs = 300;                        // 模拟相机取帧
constexpr std::size_t kCap = 2;                        // 大载荷：每条边只放 2 帧

// 不可拷贝的帧：有 memcpy 直接编不过（编译期零拷贝保证）
struct Frame {
  std::vector<std::uint8_t> data;
  explicit Frame(std::size_t n) : data(n, 1) {}
  Frame(const Frame&) = delete;
  Frame& operator=(const Frame&) = delete;
  Frame(Frame&&) = default;
  Frame& operator=(Frame&&) = default;
};
using FramePtr = std::unique_ptr<Frame>;

// 帧池：固定块数，取不到就阻塞（= 在飞帧数上限，本身就是背压）
class Pool {
 public:
  explicit Pool(std::size_t n) {
    for (std::size_t i = 0; i < n; ++i) free_.emplace_back(std::make_unique<Frame>(kFrameBytes));
  }
  FramePtr acquire() {
    std::unique_lock lock(m_);
    cv_.wait(lock, [this] { return !free_.empty(); });
    FramePtr f = std::move(free_.back());
    free_.pop_back();
    return f;
  }
  void release(FramePtr f) {
    if (!f) return;
    {
      std::lock_guard lock(m_);
      free_.push_back(std::move(f));
    }
    cv_.notify_one();
  }

 private:
  std::mutex m_;
  std::condition_variable cv_;
  std::vector<FramePtr> free_;
};

void capture(Frame& f) {
  std::memset(f.data.data(), 0x5a, kFrameBytes);  // 相当于一次相机拷贝
  std::this_thread::sleep_for(std::chrono::microseconds(kCaptureUs));
}
void sleep_ms(int ms) { std::this_thread::sleep_for(std::chrono::milliseconds(ms)); }

double cpu_seconds() {
  rusage ru{};
  getrusage(RUSAGE_SELF, &ru);
  return static_cast<double>(ru.ru_utime.tv_sec + ru.ru_stime.tv_sec) +
         static_cast<double>(ru.ru_utime.tv_usec + ru.ru_stime.tv_usec) / 1e6;
}
double rss_mb() {
  rusage ru{};
  getrusage(RUSAGE_SELF, &ru);
  return static_cast<double>(ru.ru_maxrss) / 1024.0;
}

// 「infer」阶段的并发峰值：判断多路流的 GPU 阶段是否真的重叠了
std::atomic<int> g_infer_active{0};
std::atomic<int> g_infer_peak{0};
void enter_infer() {
  const int a = g_infer_active.fetch_add(1) + 1;
  int peak = g_infer_peak.load();
  while (a > peak && !g_infer_peak.compare_exchange_weak(peak, a)) {
  }
}
void leave_infer() { g_infer_active.fetch_sub(1); }

struct Result {
  double wall_ms = 0.0;
  double cpu_s = 0.0;
  double rss = 0.0;
  int frames = 0;
  int infer_peak = 0;
};

std::size_t pool_size(unsigned streams) { return static_cast<std::size_t>(streams) * 6 + 4; }

// ---------------------------------------------------------------------------
// ours：每阶段一根固定线程、每条边 cap(2)、载荷只可移动
// ---------------------------------------------------------------------------
Result run_ours(unsigned streams, bool print_stats) {
  Pool pool(pool_size(streams));
  std::atomic<int> done{0};
  g_infer_peak = 0;
  const double c0 = cpu_seconds();
  const auto t0 = Clock::now();

  std::vector<pl::Pipeline> pipelines;
  pipelines.reserve(streams);
  pl::Stats stats;
  for (unsigned s = 0; s < streams; ++s) {
    auto n = std::make_shared<std::atomic<int>>(0);
    auto pipeline =
        pl::from_generator(
            [&pool, n]() -> std::optional<FramePtr> {
              if (n->fetch_add(1) >= kFrames) return std::nullopt;  // EOS
              return pool.acquire();
            },
            kCap) |
        pl::Map([](FramePtr f) {
          capture(*f);
          return f;
        }).cap(kCap) |
        pl::Map([](FramePtr f) {
          sleep_ms(kPreMs);
          return f;
        }).cap(kCap) |
        pl::Map([](FramePtr f) {
          enter_infer();
          sleep_ms(kInferMs);
          leave_infer();
          return f;
        }).cap(kCap) |
        pl::Sink([&pool, &done](FramePtr f) {
          sleep_ms(kPostMs);
          pool.release(std::move(f));  // 帧回池，下帧复用（页是热的）
          done.fetch_add(1);
        });
    pipelines.push_back(std::move(pipeline));
  }
  for (auto& p : pipelines) p.start();
  for (auto& p : pipelines) p.wait();
  const auto t1 = Clock::now();

  if (print_stats && !pipelines.empty()) {
    // 统计在 wait() 之后取（snapshot() 任何时候都能调，包括运行中）
    std::printf("\n    --- 节点统计（1 路 / cap=%zu）---\n", kCap);
    for (auto& p : pipelines) std::printf("%s", p.snapshot().to_string().c_str());
    std::printf("    （source 的 busy 里含「等帧池」的时间；第 3 个 map = infer 阶段）\n");
  }
  return {std::chrono::duration<double, std::milli>(t1 - t0).count(), cpu_seconds() - c0, rss_mb(),
          done.load(), g_infer_peak.load()};
}

// ---------------------------------------------------------------------------
// Taskflow：每 line 一个帧槽位（用户自管帧的生命周期），全 SERIAL pipe
// ---------------------------------------------------------------------------
struct TfStream {
  tf::Taskflow taskflow;
  std::vector<FramePtr> frames;  // 每 line 一格
  std::vector<tf::Pipe<std::function<void(tf::Pipeflow&)>>> pipes;
  std::unique_ptr<tf::ScalablePipeline<decltype(pipes)::iterator>> pipeline;
  std::shared_ptr<std::atomic<int>> produced = std::make_shared<std::atomic<int>>(0);
};

std::unique_ptr<TfStream> make_tf_stream(Pool& pool, std::atomic<int>* done, std::size_t lines) {
  auto st = std::make_unique<TfStream>();
  st->frames.resize(lines);
  auto produced = st->produced;
  TfStream* raw = st.get();

  st->pipes.emplace_back(tf::PipeType::SERIAL, [produced](tf::Pipeflow& pf) {
    if (produced->fetch_add(1) >= kFrames) {
      pf.stop();
      return;
    }
  });
  st->pipes.emplace_back(tf::PipeType::SERIAL, [raw, &pool](tf::Pipeflow& pf) {
    raw->frames[pf.line()] = pool.acquire();
    capture(*raw->frames[pf.line()]);
  });
  st->pipes.emplace_back(tf::PipeType::SERIAL, [](tf::Pipeflow&) { sleep_ms(kPreMs); });
  st->pipes.emplace_back(tf::PipeType::SERIAL, [](tf::Pipeflow&) {
    enter_infer();
    sleep_ms(kInferMs);
    leave_infer();
  });
  st->pipes.emplace_back(tf::PipeType::SERIAL, [raw, &pool, done](tf::Pipeflow& pf) {
    sleep_ms(kPostMs);
    pool.release(std::move(raw->frames[pf.line()]));
    done->fetch_add(1);
  });

  st->pipeline = std::make_unique<tf::ScalablePipeline<decltype(st->pipes)::iterator>>(
      lines, st->pipes.begin(), st->pipes.end());
  st->taskflow.composed_of(*st->pipeline).name("stream");
  return st;
}

// workers == 0 ⇒ 每路一个独立 Executor（相当于"给足线程"的配置）
Result run_taskflow(unsigned streams, std::size_t workers, std::size_t lines) {
  Pool pool(pool_size(streams));
  std::atomic<int> done{0};
  g_infer_peak = 0;
  const double c0 = cpu_seconds();
  const auto t0 = Clock::now();

  std::vector<std::unique_ptr<TfStream>> streams_;
  for (unsigned s = 0; s < streams; ++s) streams_.push_back(make_tf_stream(pool, &done, lines));

  std::vector<std::function<void()>> runners;
  std::vector<std::unique_ptr<tf::Executor>> owners;
  if (workers == 0) {
    for (unsigned s = 0; s < streams; ++s) owners.push_back(std::make_unique<tf::Executor>(5));
    for (unsigned s = 0; s < streams; ++s) {
      runners.push_back([&, s] { owners[s]->run(streams_[s]->taskflow).wait(); });
    }
  } else {
    owners.push_back(std::make_unique<tf::Executor>(workers));
    tf::Executor& ex = *owners.front();
    for (unsigned s = 0; s < streams; ++s) {
      runners.push_back([&, s] { ex.run(streams_[s]->taskflow).wait(); });
    }
  }
  std::vector<std::thread> threads;
  for (auto& r : runners) threads.emplace_back(r);
  for (auto& t : threads) t.join();

  const auto t1 = Clock::now();
  return {std::chrono::duration<double, std::milli>(t1 - t0).count(), cpu_seconds() - c0, rss_mb(),
          done.load(), g_infer_peak.load()};
}

void print_row(const std::string& name, const Result& r) {
  std::printf("    %-36s %8.0fms %7.3fs %6.0fMB %8d %10d\n", name.c_str(), r.wall_ms, r.cpu_s,
              r.rss, r.frames, r.infer_peak);
}

}  // namespace

int main(int argc, char** argv) {
  int streams_arg = 0;  // 0 = 扫 1/2/4/6
  std::size_t tf_lines = 5;
  bool detail = false;
  for (int i = 1; i < argc; ++i) {
    const std::string a = argv[i];
    if (a == "--streams" && i + 1 < argc) {
      streams_arg = std::atoi(argv[++i]);
    } else if (a == "--tf-lines" && i + 1 < argc) {
      tf_lines = static_cast<std::size_t>(std::atoi(argv[++i]));
    } else if (a == "--detail") {
      detail = true;
    } else {
      std::printf("usage: %s [--streams N] [--tf-lines N] [--detail]\n", argv[0]);
      return 1;
    }
  }

  std::printf("每路 %d 帧 × %.0f MB/帧；阶段：capture(300µs+2MB memset) → pre(2ms) → "
              "infer(阻塞 %dms) → post(1ms)；每条边 cap(%zu)，载荷不可拷贝\n",
              kFrames, static_cast<double>(kFrameBytes) / 1024 / 1024, kInferMs, kCap);
  std::printf("    %-36s %9s %8s %8s %8s %10s\n", "配置", "wall", "cpu", "rss", "帧数",
              "infer并发");

  std::vector<unsigned> plan;
  if (streams_arg > 0) {
    plan.push_back(static_cast<unsigned>(streams_arg));
  } else {
    plan = {1u, 2u, 4u, 6u};
  }

  for (unsigned streams : plan) {
    // 预热：消除"首次触碰 2MB 帧"的 page fault 归因偏差
    (void)run_ours(1, false);
    (void)run_taskflow(1, 5, tf_lines);

    print_row("ours " + std::to_string(streams) + " 路 / 各自 5 线程",
              run_ours(streams, detail && streams == 1));
    print_row("taskflow " + std::to_string(streams) + " 路 / 共享 5 workers",
              run_taskflow(streams, 5, tf_lines));
    print_row("taskflow " + std::to_string(streams) + " 路 / 共享 " + std::to_string(5 * streams) +
                  " workers",
              run_taskflow(streams, 5 * streams, tf_lines));
    print_row("taskflow " + std::to_string(streams) + " 路 / 各自 Executor",
              run_taskflow(streams, 0, tf_lines));
    std::printf("     理想墙钟（GPU 阶段是唯一串行资源）= %d ms；帧池上限 = %zu 帧 ≈ %.0f MB\n\n",
                kFrames * kInferMs, pool_size(streams),
                static_cast<double>(pool_size(streams) * kFrameBytes) / 1024 / 1024);
  }
  return 0;
}
