// SPDX-License-Identifier: MIT
//
// utils::pipeline —— 现代 C++20 多线程流水线（header-only）
//
//   #include <utils/pipeline.hpp>
//
//   using namespace utils::pipeline;
//
//   auto stats = (from_range(std::views::iota(0, 1'000'000))
//                 | Map([](int x) { return x * 2; })
//                 | Filter([](int x) { return x % 3 != 0; })
//                 | Batch(1024)
//                 | Sink([&](std::vector<int> batch) { consume(batch); }))
//                    .run();
//
// 设计要点见 README.md。
//
#pragma once

#include "utils/pipeline/channel.hpp"
#include "utils/pipeline/config.hpp"
#include "utils/pipeline/core.hpp"
#include "utils/pipeline/nodes.hpp"
#include "utils/pipeline/pipeline.hpp"
#include "utils/pipeline/stats.hpp"
