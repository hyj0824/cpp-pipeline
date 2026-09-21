// SPDX-License-Identifier: MIT
//
// 编译期配置开关（header-only 库，改的是内联函数体，必须全项目统一定义）
//
#pragma once

namespace utils::pipeline {

// ---------------------------------------------------------------------------
// 统计埋点开关：定义 UTILS_PIPELINE_NO_STATS 后，所有计数 / 等待计时埋点
// 编译成彻底的空操作（实测逐元素流水线 13.2ms -> 10.5ms；批处理场景差异 <1%，
// 因为计数是按"消息"发生的，批越大越无所谓）。
//
// 关闭后 run()/snapshot() 仍可用：墙钟时间有效，各节点计数器为 0。
//
// 成本构成（隔离实测）：
//   计数器 tick   0.21 ns/次（load+store 到本节点独占的 cache line）—— 可忽略
//   等待计时      约 40 ns/次（每次等待 2 次 clock_gettime）—— 全部成本在这里，
//                 且它正比于"等待事件频率"而不是元素数
//
// 但端到端**不要指望稳定加速**：严格交替 A/B 实测（同一台机器、6 轮取每行最优）
// 差异在 -35% ~ +10% 之间来回，方向都不一致。原因：
//   1) 这笔成本落在"正在等待"的阶段身上，而等待说明它不是瓶颈、有余量 → 不影响吞吐；
//   2) 在队列饱和的形态下，墙钟由跨核 cache line 时序主导，本来就不可预测
//      （clock_gettime 顺手给轮询减速，有时反而"有益"）。
//
// 所以这个开关的用途是：① 跑基准时去掉测量扰动；② 等待极频繁且单元素工作量极小的
// 形态下榨最后一点。真正的杠杆是**减少等待事件**（批处理/加大队列），见 README。
//
// 为什么刻意不跟 NDEBUG 挂钩：
//   1) CMake 的 Release/RelWithDebInfo 会自动定义 NDEBUG —— 那样 Release 构建下
//      统计会静默变成 0，而"能看见瓶颈在哪"恰恰是生产环境最需要的；
//   2) NDEBUG 的语义是"关掉 assert"，统计不是断言；
//   3) 混用不同定义的 TU 会违反 ODR，所以它必须是显式、全局一致的开关。
//
// 想按"发布构建自动关闭"也可以，在自己的构建系统里显式加：
//   target_compile_definitions(my_app PRIVATE UTILS_PIPELINE_NO_STATS)
// ---------------------------------------------------------------------------
#if defined(UTILS_PIPELINE_NO_STATS)
inline constexpr bool kStatsEnabled = false;
#else
inline constexpr bool kStatsEnabled = true;
#endif

}  // namespace utils::pipeline
