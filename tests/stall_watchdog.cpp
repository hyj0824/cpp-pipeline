// stall_watchdog.cpp —— 看门狗的正确性：卡死要判得出，合法空闲不能误杀
//
// 背景：队列的等待改成了"无超时"（P0）。唯一剩下的风险是
//   ① 门控漏发 notify（极小概率）→ 由心跳兜底自愈；
//   ② 节点自身卡住（GPU/IO 驱动挂死、用户代码死循环）→ 必须能判出来并带诊断 abort，
//      否则 wait() 会永远等下去。
// 本测试同时验证反面：**合法空闲**（例如外部投喂源暂时没数据）不能被误判成卡死。
#include <utils/pipeline.hpp>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <exception>
#include <ranges>
#include <string>
#include <thread>

namespace pl = utils::pipeline;
using Clock = std::chrono::steady_clock;

namespace {

int g_failures = 0;

void check(bool condition, const std::string& what) {
  if (!condition) {
    ++g_failures;
    std::fprintf(stderr, "  [FAIL] %s\n", what.c_str());
  }
}

double ms_since(Clock::time_point t0) {
  return std::chrono::duration<double, std::milli>(Clock::now() - t0).count();
}

// ---------------------------------------------------------------------------
// 1) 慢但正常的阶段（30ms/条）不能被误判：自适应阈值应随阶段耗时放大
// ---------------------------------------------------------------------------
void test_slow_but_healthy_stage() {
  std::puts("[1] 慢而正常的阶段（30ms/条）不误判（阈值自适应）");
  std::atomic<std::size_t> count{0};
  auto pipeline = pl::from_range(std::ranges::views::iota(0, 20), /*cap=*/2)
                  | pl::Map([](int x) {
                      std::this_thread::sleep_for(std::chrono::milliseconds(30));
                      return x;
                    }).name("slow_but_ok")
                  | pl::Sink([&count](int) { count.fetch_add(1, std::memory_order_relaxed); });
  // 不设 stall_limit ⇒ 自适应 = max(200ms, 20 × 30ms) = 600ms，远大于单条 30ms
  const Clock::time_point t0 = Clock::now();
  bool threw = false;
  pl::Stats stats;
  try {
    stats = pipeline.run();
  } catch (const std::exception& error) {
    threw = true;
    std::printf("    意外异常: %s\n", error.what());
  }
  std::printf("    墙钟 %.0f ms，处理 %zu 条，心跳救回 %llu 次\n", ms_since(t0), count.load(),
              static_cast<unsigned long long>(stats.stall_recoveries));
  check(!threw, "慢而正常的阶段不应被判为卡死");
  check(count.load() == 20, "20 条应全部处理完");
}

// ---------------------------------------------------------------------------
// 2) 合法空闲（外部投喂暂时没数据）不能被误判
// ---------------------------------------------------------------------------
void test_idle_external_feed_is_not_a_stall() {
  std::puts("[2] 合法空闲（外部无数据）不被误判，恢复后数据照常流动");
  std::atomic<std::size_t> count{0};
  auto source_and_feed = pl::make_channel_source<int>(/*cap=*/2);
  auto pipeline = std::move(source_and_feed.first) | pl::Map([](int x) { return x + 1; }).cap(2) |
                  pl::Sink([&count](int) { count.fetch_add(1, std::memory_order_relaxed); });
  pipeline.stall_limit(std::chrono::milliseconds(150));  // 故意远小于空闲时长
  pipeline.start();

  std::this_thread::sleep_for(std::chrono::milliseconds(900));  // 空闲 ≈ 6 个阈值窗口
  const bool still_running = !pipeline.finished();

  for (int i = 0; i < 50; ++i) (void)source_and_feed.second.send(i);
  source_and_feed.second.close();
  pipeline.wait();

  const pl::Stats stats = pipeline.snapshot();
  std::printf("    空闲 900 ms（阈值 150 ms）后仍在运行 = %s；之后 50 条全部收到 = %zu\n",
              still_running ? "是" : "否", count.load());
  std::printf("    心跳救回次数 = %llu（合法空闲不计入）\n",
              static_cast<unsigned long long>(stats.stall_recoveries));
  check(still_running, "空闲期间不应被 abort");
  check(count.load() == 50, "恢复后数据应全部处理完");
  check(stats.stall_recoveries == 0, "合法空闲不应计入 stall_recoveries");
}

// ---------------------------------------------------------------------------
// 3) 节点卡住（模拟驱动挂死）：必须在阈值量级内判出来，并带诊断
// ---------------------------------------------------------------------------
void test_stuck_node_is_detected() {
  std::puts("[3] 卡死节点能被判定并带诊断 abort");
  auto pipeline = pl::from_range(std::ranges::views::iota(0, 100), /*cap=*/2)
                  | pl::Map([](int x) {
                      // 模拟"驱动不返回"：第一条就长睡（远超阈值）
                      std::this_thread::sleep_for(std::chrono::milliseconds(5000));
                      return x;
                    }).name("stuck_driver")
                  | pl::Sink([](int) {});
  pipeline.stall_limit(std::chrono::milliseconds(150));

  // 看门狗在另一个线程里跑：先测"判定"延迟（这才是它的价值），
  // 注意卡在用户代码里的节点无法被抢占，所以 wait() 必须等它睡完才会返回。
  const Clock::time_point t0 = Clock::now();
  pipeline.start();  // 先启动，才能观察看门狗的判定
  while (!pipeline.stalled() && ms_since(t0) < 3000.0) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  const double detect_ms = ms_since(t0);

  bool caught = false;
  std::string message;
  try {
    pipeline.wait();  // 卡住的节点自己睡完后，wait() 应把 StallError 抛出来
  } catch (const pl::StallError& error) {
    caught = true;
    message = error.what();
  } catch (const std::exception& error) {
    caught = true;
    message = std::string("非 StallError: ") + error.what();
  }
  const double elapsed_ms = ms_since(t0);
  const std::string first_line = message.substr(0, message.find('\n'));
  std::printf("    判定耗时 %.0f ms；run() 返回共 %.0f ms（卡住的节点自身要睡 5000 ms 且无法抢占）\n",
              detect_ms, elapsed_ms);
  std::printf("    诊断首行: %s\n", first_line.c_str());
  check(detect_ms < 1000.0, "应在阈值量级内判定卡死（实测 " + std::to_string(detect_ms) + " ms）");
  check(caught, "应当抛出 StallError");
  check(message.find("stuck_driver") != std::string::npos, "诊断应指出是哪个节点卡住");
  check(message.find("busy") != std::string::npos, "诊断应包含各节点 busy/队列状态");
  check(elapsed_ms < 7000.0, "最终应返回而不是永久挂死");
}

}  // namespace

int main() {
  std::puts("=== utils::pipeline 看门狗测试 ===");
  test_slow_but_healthy_stage();
  test_idle_external_feed_is_not_a_stall();
  test_stuck_node_is_detected();

  if (g_failures == 0) {
    std::puts("=== ALL PASS ===");
    return 0;
  }
  std::fprintf(stderr, "=== %d FAILURES ===\n", g_failures);
  return 1;
}
