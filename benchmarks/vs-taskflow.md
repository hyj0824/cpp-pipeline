# utils::pipeline vs Taskflow / oneTBB：严格串行（保序）流水线对照

**问题**：如果自研的 `utils::pipeline` 在"严格串行流水线"这个目标上不如成熟方案（Taskflow），那就该放弃自研。

**结论**：**在同等工作量、同等线程数、同等保序语义下，本库在推荐配置（逐元素 or `Batch`，取该场景更好的那一个）下不输 Taskflow/oneTBB，多数场景明显更快。建议保留自研。**

唯一需要如实说明的一点：**5 个场景里有 1 个（不均衡 + 逐元素）本库与它们打平/略慢**（本轮中位数 27038 vs 25638/25830 ns，差 5%，在运行间噪声范围内），但该场景用 `Batch` 后本库反超 19%。

四条支撑证据（细节见后文）：

1. **每元素交接成本差一个数量级**：4 级全空的极端情况下，本库 34.6 ns/元素（Batch 后 14.2 ns），Taskflow 188.6 ns，oneTBB 188.8 ns。这决定了"单元素工作量 < ~200ns"时成熟方案根本进不了流水线的收益区（Taskflow 在 100ns×4 的场景只有 1.01x，本库 2.66x，Batch 后 4.01x ≈ 理论上界）。
2. **粗计算场景本库重叠度更好**：20µs×4 时本库 3.72x（对串行），Taskflow 最好 3.22x，oneTBB 3.47x。这个场景理论上界是 4.00x，本库离上界最近。
3. **语义是等价的**（这点必须先确认，否则比较无意义）：Taskflow 的 `PipeType::SERIAL` 链路同样是"每级按 token 顺序逐条执行"，实测端到端乱序 = 0。所以本库对比的是同一种东西，不是"保序 vs 不保序"在比。

同时还量到两处成熟方案要做同样的事**必须自己补**的东西：

* Taskflow 想要每级更高的吞吐就得用 `PipeType::PARALLEL`，此时**顺序就没了**（实测乱序 1882/2000）——要保序得在最后自己加重排（本库的保序是构造保证的副产品，零成本零代码）。
* Taskflow 的 profiler（`ChromeObserver`）在流水线上看到的是 line task 的整段区间：实测 15000 次 pipe 调用只记录到 5002 条事件，**逐级耗时在 profiler 里看不见**，要看就得自己在 pipe 里埋点；本库自带 per-node busy/blocked/starved/队列水位。

---

## 1. 口径与公平性

被测实现（默认配置都是 **4 个计算阶段 + 1 个"产生"环节 = 5 个并行单元**）：

| 名字 | 实现 | 并行单元 | 保序 |
|---|---|---|---|
| `serial` | 单线程 for 循环（基准线） | 1 线程 | 是 |
| `ours` | `from_range \| 3×Map \| Sink(第4级+消费)`，节点间无锁 SPSC 有界队列 | 5 线程 | 是（构造保证） |
| `ours_batch` | 同上，但在源之后 `Batch(n)`（n = clamp(N/32, 64, 1024)） | 5 线程 | 是 |
| `taskflow(L=40)` | `tf::ScalablePipeline`，全部 `PipeType::SERIAL`，num_lines=40 | 5 workers | 实测 0 乱序 |
| `tbb(tok=40)` | `tbb::parallel_pipeline`，全部 `filter_mode::serial_in_order` | 5 线程（`global_control` 限死） | 实测 0 乱序 |

公平性措施：

* **同一份工作函数**：所有引擎调用同一个 `BENCH_NOINLINE work(x, iters)`，`iters` 由同一份校准算出；每轮结束用 **checksum 交叉校验**（不一致会报 `!!`），确认没有引擎少算/多算。全部运行 checksum 一致、`consumed == N`。
* **同等线程数**：本库 5 根线程 vs Taskflow `Executor(5)` vs oneTBB `max_allowed_parallelism=5`。
* **给成熟方案找最优配置的机会**：Taskflow 的 `num_lines` 扫过 5/20/40/80（× workers 5/8），oneTBB 的 `max_live_tokens` 扫过 5/10/20/40，并确认 Taskflow 的**编译期 `tf::Pipeline`（官方推荐的高性能写法）不比 `ScalablePipeline` 快**（同一轮内 49.45ms vs 48.85ms，L=40）。结论：给它们的是它们自己的最好成绩，不是默认配置。
* **轮转**：每个场景内、每个引擎每一轮轮流跑（round-robin），把频率/热漂移均摊到所有引擎；表格取 **7 轮的中位数**（`--runs 7`）。
* **钉核**：`taskset -c 0,2,4,6,8,10,12,14` —— 8 个物理核（避开 SMT 兄弟核），线程继承同一组 CPU。
* **一个必须说清的坑**：单线程跑时 CPU 能冲到最高频率，多核同时忙时全核频率下降（本机实测 5 线程 `ns/iter` 是 1 线程的 **1.3~1.5x**）。所以"相对单线程串行的加速比"会**系统性低估**所有流水线实现。程序启动时会打印两个校准值；跨引擎比较用的是同一轮内的实测值，不受这个影响，而"对 serial 的加速比"只作为量级参考。

机器：AMD Ryzen AI 7 H 350（8 物理核 / 16 线程），Ubuntu 22.04，g++ 11.4，`-O3 -DNDEBUG`，Taskflow **v4.1.0**（其 `algorithm/pipeline.hpp` 与 master 逐字节相同）。

## 2. 主结果（7 轮中位数，统计埋点默认开启）

单位 **ns/元素**（越小越好；下划线 = 该场景最优）：

| 场景（每级工作量） | 元素数 | serial | ours | ours_batch | Taskflow L=40 | oneTBB tok=40 |
|---|---:|---:|---:|---:|---:|---:|
| `overhead` 0ns ×4 | 400,000 | 4.0 | 34.6 | **14.2** | 188.6 | 188.8 |
| `fine` 100ns ×4 | 1,000,000 | 389.4 | 146.6 | **97.1** | 383.9 | 483.2 |
| `medium` 2µs ×4 | 20,000 | 8070.7 | **2267.2** | 2365.4 | 2528.8 | 2759.0 |
| `coarse` 20µs ×4 | 2,000 | 80654.7 | **21687.0** | 22549.3 | 25050.7 | 23255.6 |
| `unbalanced` [20,1,1,1]µs | 2,000 | 23031.7 | 27038.0 | **20773.5** | 25638.2 | 25830.2 |

同一批数据的"对串行加速比"（理论上界：前四行 4.00x，最后一行 1.15x）：

| 场景 | serial | ours | ours_batch | Taskflow L=40 | oneTBB tok=40 |
|---|---:|---:|---:|---:|---:|
| `overhead` | 1.00x | 0.12x | 0.28x | 0.02x | 0.02x |
| `fine` | 1.00x | 2.66x | **4.01x** | 1.01x | 0.81x |
| `medium` | 1.00x | **3.56x** | 3.41x | 3.19x | 2.93x |
| `coarse` | 1.00x | **3.72x** | 3.58x | 3.22x | 3.47x |
| `unbalanced` | 1.00x | 0.85x | **1.11x** | 0.90x | 0.89x |

把 `UTILS_PIPELINE_NO_STATS` 打开（去掉本库的统计埋点）再跑一遍 7 轮，结论不变（本库仍然全线领先；差异方向不稳定，见第 5 节）：

| 场景 | ours | ours_batch | Taskflow L=40 | oneTBB tok=40 |
|---|---:|---:|---:|---:|
| `overhead` | 39.8 | 14.3 | 185.1 | 187.3 |
| `fine` | 159.3 | 96.7 | 390.4 | 488.3 |
| `medium` | 47.7 | 45.2 | 51.8 | 56.1 |
| `coarse` | 41.7 | 45.0 | 49.4 | 45.6 |
| `unbalanced` | 52.2 | 41.2 | 49.3 | 50.2 |

### 怎么读这张表

1. **`overhead`（每级 0 计算）＝ 纯机制成本。** 本库 34.6ns vs 成熟方案 ~188ns，差 **5.4 倍**。这解释了后面所有场景：成熟方案是"任务/调度器驱动"的，每次交接都要过共享调度状态（join counter、line task 的 `goto` 链、可能重新派发）；本库是一条 16 字节元素在 SPSC 环上走一趟。**这个数字决定了流水线的收益下限**：单元素工作量低于 ~200ns 时，Taskflow 的流水线连 1x 都到不了。
2. **`fine`（每级 100ns，典型的"处理一下下"）**：本库 2.66x，加 Batch 后 4.01x（= 理论上界 4.00x，即交接被完全摊掉）；Taskflow 1.01x（等于白干），oneTBB 0.81x（负优化）。**这是自研最大的价值区**，而且本库只用 `| pl::Batch(1024)` 一行就拿到了，不需要改结构。
3. **`medium` / `coarse`（每级 2µs / 20µs，流水线的正经用法）**：本库 3.56x / 3.72x，Taskflow 3.19x / 3.22x，oneTBB 2.93x / 3.47x。差距不大但方向一致：本库离 4.00x 上界最近（20µs 场景差 7%，Taskflow 差 20%）。原因见第 3 节的 overlap 诊断：Taskflow 在高工作量下也能把 4 个计算 pipe 铺开（peak 并发 4），但每个 pipe 的实测忙时间被拖长（10~30%），且 token 流里有气泡；本库的节点忙时间几乎等于单线程校准值。
4. **`unbalanced`（瓶颈 20µs 在第 1 级，其余 1µs）**：**这个场景本库的"逐元素"模式反而输给串行（0.85x），也只有 `Batch` 版本赢（1.11x，接近理论上界 1.15x）**；Taskflow 0.90x、oneTBB 0.89x 也都不如串行。逐元素模式对比 Taskflow/oneTBB 也略输（27038 vs 25638/25830，约 5%）。原因：瓶颈级是 20µs 的纯计算，但逐元素模式下它还得为每个元素付一次"取队列 + 推队列"的交接，交接与计算是串行的；批处理把交接摊到 64 个元素上，瓶颈级就回到了满速。**结论：一旦流水线明显不均衡（瓶颈级 ≫ 其他级），必须用 `Batch`** —— 恰好本库有内建批处理，而 Taskflow/TBB 想批量得自己在 pipe 里写缓冲。

## 3. 为什么本库能领先：重叠度诊断

用 `--detail` 打印本库自己的节点统计（`coarse` 场景，这就是"内建逐级可观测性"的产出）：

```
node                      in         out     dropped     busy_ms  blocked_ms  starved_ms       queue        peak
----------------------------------------------------------------------------------------------------------------
source                     0        2000           0        0.06       21.10        0.00      0/1024        1024
map                     2000        2000           0       41.43        0.00        0.00      0/1024        1024
map                     2000        2000           0       40.49        0.00        1.51      0/1024          31
map                     2000        2000           0       46.07        0.00        0.24      0/1024         204
sink                    2000           0           0        0.14        0.00       46.07      0/1024           1
----------------------------------------------------------------------------------------------------------------
wall=46.74 ms  produced=2000 (42787.31/s)  consumed=2000 (42787.31/s)  overlap=2.74x  bottleneck=map
```

这张表一次就把整条流水线的状态说清楚了（Taskflow/TBB 没有等价物）：

* `bottleneck=map`：第 3 个 map 的 `busy_ms=46.07` 就是 wall 的决定者（`wall=46.74` ≈ `max(busy)`）；sink 的 `starved_ms=46.07` 完全对得上 —— 它饿了一整个运行期。
* `source` 的 `blocked_ms=21.10` 是背压：它产满 1024 深的队列（`peak=1024`）就被挡住，剩下时间全在等下游。
* 队列水位告诉你哪里是"松"的：第 2 条边峰值只有 31，最后一条边峰值 1（下游是瓶颈，永远取空）。
* `overlap=Σbusy/wall=2.74`：这一轮 4 个阶段里平均只有 2.7 个在同时工作，**上界是 4.00**。离上界远的原因是这一轮有个阶段（46.07ms）比它自己标称的 20µs×2000=40ms 慢了 15%（机器频率/调度漂移），单一瓶颈就压住了整条线的 wall。

同样的模型在主表（7 轮中位数、引擎轮转）里更漂亮：`ours/coarse` 的 wall = 43.37ms vs 串行 161.31ms ⇒ `Σbusy/wall ≈ 3.7`（上界 4.00），即**四个计算阶段几乎全程重叠**，且每个阶段的忙时间 ≈ 它自己的单线程耗时（没有"机制税"）。

> 注意：上面这张 detail 表来自"轮转之外额外跑的那一次"（机器已连续跑了几秒，频率/温度状态和轮转期间不同），绝对值比主表高约 8%。看它要看的**结构**（谁忙、谁被背压、谁饿着、队列水位），不要拿它的毫秒数和主表比。

Taskflow 在同一场景下用自建埋点测得：4 个计算 pipe 忙时间 88~105ms/4000 元素（= 22~26µs/元素，比校准的 20µs 慢 10~30%），`Σbusy/wall` 只有 2.41（L=5/5 workers）~3.59（L=20/20 workers），peak 并发 4。也就是说 **Taskflow 的结构能铺满 4 个 pipe，但它的 pipe 更贵、气泡更多**；给它更多 worker（10/20）会进一步压低全核频率，反而更慢（L=10/w=10: 126ms vs L=10/w=5: 106ms）。

## 4. 配置敏感性（附录，一轮内互比）

`num_lines` / `max_live_tokens` 是成熟方案唯一的吞吐旋钮，扫一遍确认"不是我们没调好它"（ns/元素，5 轮中位数，全部配置在同一次运行内轮转互比 —— 只有同一轮内的数字才可比）：

| 场景 | ours | TF L=5 | TF L=20 | TF L=40 | TBB tok=10 | TBB tok=20 | TBB tok=40 |
|---|---:|---:|---:|---:|---:|---:|---:|
| `overhead` | 35.3 | 199.1 | 207.7 | 218.4 | 186.8 | 193.6 | 198.0 |
| `fine` | 189.9 | 487.8 | 428.2 | 428.7 | 521.1 | 510.2 | 504.6 |
| `medium` | 2236.9 | 3600.1 | 2725.1 | 2502.2 | 3063.9 | 2948.1 | 2895.0 |
| `coarse` | 20921.8 | 35773.6 | 24432.4 | 24393.2 | 24552.2 | 23049.4 | 23022.0 |
| `unbalanced` | 24775.8 | 26939.9 | 26300.2 | 27545.7 | 25639.6 | 25410.5 | 26003.8 |

* Taskflow：`L=5`（教科书式的 num_lines=num_pipes）明显最差（`coarse` 慢 71%），`L=20~40` 是它的甜点区；L=80 不再变好，worker 数超过 5 反而变差。本报告主表用 `L=40`（它自己的最好成绩）。
* oneTBB：`tok=20~40` 最优，比 `tok=5` 好 6~10%。
* 本库的 `Batch` 大小同样有甜点区：`fine` 场景 1024 最好（98.6 vs 64 的 106.8），`coarse`（N 只有 2000）用 64 最好（23133 vs 256 的 29518）——**批大小要保证"批数 ≥ 几十"**，否则批太少反而排不满流水线。基准里的默认规则是 `clamp(N/32, 64, 1024)`。

## 5. 语义与能力对照（这部分往往比性能更能决定选型）

| | utils::pipeline | Taskflow v4 Pipeline | oneTBB parallel_pipeline |
|---|---|---|---|
| 端到端严格保序 | ✅ 构造保证（SPSC + 严格串联），`violations=0` | ✅ 仅当**所有** pipe 都是 `SERIAL`（实测 0 乱序） | ✅ 仅当所有 filter 是 `serial_in_order` |
| 不保序但更高吞吐 | ❌ 刻意不做（需要时在流水线**外**做数据并行） | ✅ `PARALLEL` pipe（实测乱序 1882/2000，消费数还少 1） | ✅ `filter_mode::parallel`（无顺序） |
| 背压 / 内存上界 | ✅ 每条边独立有界队列（`.cap(n)`，默认 1024） | ✅ 在飞 token 数 = `num_lines` | ✅ `max_live_tokens` |
| 长度未知的流式输入 | ✅ `from_generator` / `make_channel_source`（外部 feeder 线程） | ✅ pipe 0 里 `pf.stop()` | ✅ `flow_control::stop()` |
| 提前退出 / 级联取消 | ✅ `Head(n)`、sink 返回 `false`、`ctx.stop()`；额外生产量被队列容量封顶 | ⚠️ 只有 pipe 0 能 `stop()` | ⚠️ 只有第 1 级能 `stop()` |
| 异常传播 | ✅ `run()` 重抛原始类型 | ⚠️ 必须 `run(...).get()`；**`wait()` 会吞掉异常**（实测） | ✅ 在调用处重抛 |
| 逐级可观测性 | ✅ 内建 busy/blocked/starved/队列水位/水位峰值/overlap/bottleneck | ⚠️ `ChromeObserver`/`tfprof` 按 **task** 计时；流水线的执行主体是长驻 line task，实测 15000 次 pipe 调用只记到 5002 条事件，逐级耗时需自己埋点 | ➖ 无内建（需自己埋点或上 VTune） |
| 扇出 / 多生产者 / 多消费者 | ❌ 严格一进一出（要扇出请在流水线外做） | ✅ 完整任务图 + `PARALLEL` pipe + DataPipeline | ⚠️ 线性 filter 链（复杂拓扑用 flow graph） |
| 线程池复用 | ❌ 每条流水线自带线程组（每次 `run()` 新建） | ✅ `Executor` 全进程复用，可跑任意多任务图 | ✅ 全局 arena |
| 每次启动固定成本 | 0.26~0.34 ms（5 根线程创建+回收） | 0.050 ms（空图 run+wait，线程池已热） | ~0（复用 arena） |
| 依赖 | 无（header-only，7 文件 / 100KB） | 无（header-only，70 文件 / 1.2MB） | libtbb（二进制） |
| 最小流水线编译时间 / 峰值内存 | **1.23~1.31 s / 201 MB** | 3.60~3.62 s / 379 MB | — |
| 最小程序体积 | 106 KB | 169 KB | — |
| 语言标准 | C++20 | GCC ≥ 11 / Clang ≥ 12（自带工程设 C++20） | C++17 |
| 许可 | MIT | MIT | Apache-2.0 |

## 6. 什么时候仍然该选成熟方案（诚实的另一面）

本库赢在"一条长期运行的、严格保序的、每元素有真实工作量的流水线"。以下情况成熟方案更合适：

1. **大量短命流水线 / 短突发**：本库每实例 0.26~0.34ms 的线程创建成本在"每个任务只有几万个元素"时占比可观；Taskflow 复用 `Executor`，空图 run 只要 0.05ms。
   **规避办法**：复用一条长流水线（用 `make_channel_source` 外部投喂），而不是反复建/跑/销毁。
2. **需要扇出、多生产者、多消费者、复杂拓扑**：本库只有严格一进一出。多消费者本身就会破坏"顺序由构造保证"这一前提，所以这是刻意取舍。这类需求请直接用 Taskflow 的任务图 / oneTBB 的 flow graph。
3. **已经在用 Taskflow/TBB**：如果项目里已经有 `Executor`、任务图、CUDA/SYCL 支持、profiler 需求，多引入一个自研库的边际收益不大——除非流水线是这个项目的主路径，那本库的每元素成本优势（尤其是在微计算场景）就是实打实的。
4. **需要官方支持与生态**：Taskflow 有文档、教程、单元测试、跨平台 CI；本库目前只有示例 + 一个并发压力测试。这是自研的固有代价。

## 7. 本轮对比顺带发现的问题

1. **`from_range` 的"右值容器接管所有权"在当前工具链上不成立**（注释与实现不符）：
   ```cpp
   auto p = pl::from_range(std::move(vec)) | ...;            // ✗ 编译失败
   auto p = pl::from_range(std::vector<int>{1,2,3}) | ...;   // ✗ 编译失败
   ```
   原因有两层：① 约束写在 `R` 上（`template <std::ranges::viewable_range R> auto from_range(R&&)`），右值实参推导出 `R = std::vector<int>`，不满足 `viewable_range`；② 更根本的是 GCC 11 的 libstdc++ **还没实现 P2415R2 的 `owning_view`**（实测 `viewable_range<std::vector<int>&&>` 为假、`std::views::all(右值容器)` 直接编不过），所以"接管右值容器"这件事在本机工具链上无法通过 `views::all` 实现。结论：这条注释在 GCC ≥ 12 上才成立，在 GCC 11 上是**假的**。README 与代码注释已按此修正（补上工具链要求）；如果你需要 GCC 11 也能传右值，得自己加一个把容器 move 进节点、再在节点里 `views::all` 的重载。

2. **Taskflow 的 `wait()` 会吞掉任务里的异常**：必须 `executor.run(taskflow).get()` 才能拿到重抛（实测：`.wait()` 下 plain task 抛异常也静默通过）。这不是 bug，但是个容易踩的坑，对比表里已标出。
3. **`UTILS_PIPELINE_NO_STATS` 的方向不稳定**（与 README 已有结论一致）：`fine` 场景同一台机器交替 A/B 三次得到 `151/151/152ms`（开）vs `151/109/147ms`（关），方向不一致；`overhead` 场景甚至开统计更快（34.6 vs 39.8 ns/元素）。**不要把它当成"发布构建该开的性能开关"**，它的价值是去掉测量扰动，不是稳定加速。

## 8. 长阶段 / 视觉图像形态实测（2MB 帧 + 阻塞式 GPU 阶段 + 多路流）

`benchmarks/vision_blocking.cpp`：每路 200 帧 × 2MB，阶段 = capture(300µs + 2MB memset) → 前处理(2ms)
→ **infer（阻塞 5ms，模拟 GPU/推理）** → 后处理(1ms) + 帧归还池；每条边 `cap(2)`，载荷 `unique_ptr<Frame>`（不可拷贝）。
GPU 阶段是唯一串行资源 ⇒ **理想墙钟 = 200 × 5ms = 1000ms（多路也是 1000ms，只要 GPU 侧能并发）**。

| 配置 | 墙钟 | 进程 CPU | RSS | infer 并发峰值 |
|---|---:|---:|---:|---:|
| ours 1 路 / 各自 5 线程 | 1037ms | 0.184s | 24MB | 1 |
| taskflow 1 路 / 共享 5 workers | 1044ms | **0.038s** | 24MB | 1 |
| taskflow 1 路 / 各自 Executor | 1045ms | 0.038s | 24MB | 1 |
| ours 2 路 | 1039ms | 0.350s | 36MB | 2 |
| taskflow 2 路 / 共享 5 workers | 1043ms | 0.076s | 36MB | 2 |
| ours 4 路 | 1043ms | 0.697s | 60MB | 4 |
| **taskflow 4 路 / 共享 5 workers** | **1562ms** ⚠️ | 0.117s | 60MB | 4 |
| taskflow 4 路 / 共享 20 workers | 1033ms | 0.143s | 60MB | 4 |
| ours 6 路 | 1036ms | 1.220s | 84MB | 6 |
| **taskflow 6 路 / 共享 5 workers** | **2837ms** ⚠️⚠️ | 0.176s | 84MB | **5** |
| taskflow 6 路 / 共享 30 workers | 1071ms | 0.261s | 84MB | 6 |

四条结论：

1. **阶段够长时，两个实现的吞吐是一样的**：单路/双路都在 1035~1046ms，已经贴着 1000ms 的下界（多出的 3.5~4.5% 就是每帧的交接与唤醒成本）。**在"每帧毫秒级"的视觉场景里，第 2 节那个"每元素交接差 5 倍"完全不重要。** 这和 README 的结论一致：流水线的收益来自阶段重叠，交接成本只在微计算场景才成为瓶颈。
2. **多路流 + 共享 worker 池是 Taskflow 的真实弱点**：4 路共享 5 workers 时 1562ms（+50%），6 路时 2837ms（+174%，`infer` 并发峰值只有 5 —— 有一路连 GPU 阶段都排不进去）。原因是被阻塞的 pipe **占住**了池里的 worker。给足 worker（5×路数）或每路一个 Executor 就恢复正常（1033~1071ms）。代价是：TF 侧必须把**所有流的所有阻塞阶段**一起算进线程池容量，而本库是"每阶段一根固定线程"，路与路之间天然隔离（6 路 1036ms，infer 并发 6）。反面是线程数按 5×路数 增长（6 路 = 30 根，绝大多数在睡）。
3. **本库当前等待策略在长等待下烧 CPU（这是可修的，见 §9）**：本库 0.184s vs Taskflow 0.038s（单路 200 帧）——**4.8 倍**。原因不是"spin 烧核"，而是"**指数退避的起点是 2µs**"：一次 5ms 的等待会走 2→4→8→…→1000µs 共 ~13 次超时唤醒，而**每次 `pthread_cond_timedwait` 超时要 ~11.4µs 的 CPU**（实测，见 §9），13 × 11.4µs ≈ 150µs/次交接。Taskflow 的 worker 空闲时是**无超时的 futex 等待**，因此没有这笔开销。
4. **内存与生命周期两边都是"有界"的**：本库 = 帧池 10/16/28/40 帧 + 每条边 2 帧（24~84MB）；Taskflow = 每 line 一个帧槽位（lines × 2MB）。本库的 `unique_ptr<Frame>` 全程只移动（不可拷贝 ⇒ 有 memcpy 直接编不过）；Taskflow 用"用户自管的 line 缓冲"，TBB 的 token 也接受 move-only（实测），所以**这一项没有实质差别**。真正的差别是**线程亲和性**：TF/TBB 的 pipe 会落在任意 worker 上，`thread_local` / CUDA context / stream / 对象池全部失效；本库是"一节点一根稳定线程"。

节点统计（本库，1 路，这就是"逐级可观测性"在视觉形态下的产出）：

```
node                      in         out     dropped     busy_ms  blocked_ms  starved_ms       queue        peak
source                     0         200           0      195.54      793.34        0.00         0/2           2
map                      200         200           0       94.84      909.40        0.00         0/2           2
map                      200         200           0      429.24      589.94        0.40         0/2           2
map                      200         200           0     1032.52        0.00        2.48         0/2           2
sink                     200           0           0      225.27        0.00      810.77         0/2           1
wall=1036.54 ms  overlap=1.91x  bottleneck=map            ← 第 3 个 map = infer（200×5ms=1000ms）
```

* `bottleneck` 一次命中 GPU 阶段（busy 1032ms ≈ wall）；`sink` 饿 811ms、`source` 被背压挡了 793ms。
* 所有队列峰值 = 2 ⇒ **内存上界就是"帧池 + 2 帧/边"**，这就是 `cap(2)` 想要的效果。
* `overlap=1.91x` 说明这条线里平均只有 1.9 个阶段在干活 —— 因为 GPU 是瓶颈，其他阶段本就该闲着（这也提醒：**视觉场景别拿 overlap 当 KPI**，该看的是瓶颈阶段的 busy 是否贴住墙钟）。

## 9. 成熟度差距与改进方向（超时 / 取消 / 容量 / 背压）

先给结论：**在"队列容量与背压的机制"这一层，本库比 Taskflow 的流水线更细**（每条边独立有界队列、`.cap(n)`、逐节点 blocked/starved、级联取消、原始异常类型重抛）；**但在"策略与对外接口"这一层明显偏薄**——没有外部取消、没有超时/看门狗、没有丢帧/合并策略、容量只能按个数写死。下表是逐项对照（TBB 一并列出）：

| 维度 | 本库现状 | Taskflow v4 Pipeline | oneTBB parallel_pipeline |
|---|---|---|---|
| 每边容量 | ✅ `.cap(n)`（每条边独立，默认 1024） | ➖ 只有全局 `num_lines`（在飞 token 数） | ➖ 只有 `max_live_tokens` |
| 按字节表达容量 | ❌ 只能按个数（2MB 帧要自己算，README 已警告 1024×2MB=2GB） | ➖ 同上 | ➖ 同上 |
| 容量自适应/动态调整 | ❌ 构造后固定 | ❌ | ❌ |
| 背压 | ✅ 满则阻塞（阻塞点=每条边，压力逐级传递，内存有界）+ 每节点 blocked/starved 统计 | ⚠️ 在飞 token 有界，但阻塞的是**共享 worker**（§8 实测多路互相拖累） | ⚠️ 同上 |
| 丢帧/合并策略 | ❌ 只有"阻塞"一种（`dropped` 目前只统计 Filter 丢弃） | ❌ | ❌ |
| 外部取消（第三个线程） | ❌ 只有协作式（`Head(n)`、sink 返回 false、抛异常） | ✅ `tf::Future::cancel()`（停止调度后继任务） | ✅ `task_group::cancel()` |
| 截止时间 / `wait_for` | ❌ `wait()` 会永远等下去（卡死的节点无法从外部收场） | ⚠️ `future.wait_for()` 有；但不能中断已运行的 pipe | ⚠️ 有 `task_group` 层面的取消 |
| 节点级超时（"等输入最多 N ms"） | ❌ 无（做批窗口/周期 flush/空闲收工得自己造） | ❌ | ❌ |
| 看门狗 / 卡死诊断 | ❌ 无（无 `last_progress`、无 idle 超时） | ➖ profiler 能看 task 时长 | ➖ |
| 队列/等待遥测 | ✅ 水位/峰值/busy/blocked/starved/overlap/bottleneck（运行中可查） | ⚠️ profiler 只有 task 粒度（§1 实测 15000 次 pipe 调用只记到 5002 条） | ❌ 无内建 |
| 载荷生命周期 | ✅ move-only、零拷贝、帧池友好 | ✅ 用户自管 line 缓冲 | ✅ token 支持 move-only（实测） |
| 线程亲和性 | ✅ 一节点一稳定线程 | ❌ pipe 落在任意 worker | ❌ filter 落在任意 worker |
| 异常传播 | ✅ `run()` 重抛原始类型 | ⚠️ 必须 `future.get()`（`wait()` 会吞，实测） | ✅ 调用处重抛 |

### 改进清单（按性价比排序）

**P0 —— 便宜、可量化、建议尽快做**

1. **等待策略分级（修 §8 的 CPU 浪费）**。现状：`spin(16 轮) → yield(2 次) → 2µs 起指数退避、1ms 封顶`。问题在于**长等待要付 ~log2(T) 次超时唤醒**，而每次超时唤醒 ≈ **11.4µs CPU**（实测：`cv.wait_for(1ms)` 超时 1000 次的 CPU ÷ 1000）。实测三种改法在同样负载下的效果（`micro`：每 1ms/5ms 来一个元素；`probe`：§8 的 5 阶段视觉线）：

   | 等待策略 | 1ms 等待（µs CPU/次交接） | 5ms 等待 | 视觉 5 级 CPU（200 帧） |
   |---|---:|---:|---:|
   | 现状（2µs → 1ms 退避） | 135 | 200 | 0.152s |
   | 退避起点 100µs、封顶 5ms | 92 | 146 | 0.108s |
   | 纯阻塞等待（无超时） | 57 | 86 | 0.072s |
   | 纯阻塞等待 + 不做 spin/yield | 40 | 60 | **0.066s** |

   建议：① 退避起点改成**最近等待时长的 EMA**（最近都在等 ms 级 ⇒ 直接从 100µs~1ms 起跳，长等待只付 1~2 次超时）；② 提供 `UTILS_PIPELINE_WAIT_MODE={timed,blocking}`：`timed` 是现状（"丢唤醒最多多等一个周期"，绝对不挂），`blocking` 用无超时 `cv.wait`（最省 CPU，需要把等待标志的读侧也改成 acquire/seq_cst，或在慢路径持锁注册后再查一次谓词，消除丢唤醒的理论窗口）；③ 快路径（自旋 + 快速交接）一个字都不要动 —— 它是 5ns/条 的来源，问题只在慢路径。预期收益：视觉形态 CPU −55%，吞吐基准（队列饱和）不变。
   （顺带：`push` 里的 `data_cv_.notify_all()` 可以是 `notify_one()` —— 每条边按构造只有一个等待者。）
2. **外部取消 + 截止时间**。今天 `Pipeline` 只暴露 `start/wait/run/snapshot/finished`，**没有 `cancel()`**，也没有 `wait_for()`；一个卡在下游/驱动的节点会让 `wait()` 永远不返回。建议：
   ```cpp
   class Pipeline {
     void cancel() noexcept;                       // = 现在的 PipelineState::abort()，唤醒所有节点
     bool wait_for(std::chrono::milliseconds);     // 超时返回 false，不抛
     Stats snapshot() const;                       // 已有
   };
   ```
   加 `ChannelSender::send_for(...)`（外部投喂不再可能永久阻塞）、`Stats.cancelled/stop_reason`（区分"正常 EOS / 被取消 / 异常"）。语义上比 Taskflow 更彻底：TF 的 `Future::cancel()` 只是"不再调度后继任务"，**已经在跑的 pipe 必须自己跑完**；本库的 abort 会让每个节点在下一次 `next()/emit()` 立刻拿到 false 并级联退出（阻塞中的等待也会被唤醒），代价是**在飞元素被丢弃**（这点要在文档里说清，并计入 `dropped`）。
3. **背压策略可选：`Block | DropOldest | DropNewest | Conflate`**。这是"流式系统"和"任务框架"的分界线上最常见的一个能力：**实时相机 + 慢消费者时，正确做法是丢旧帧/只保留最新帧，而不是排队**（排队 = 延迟越积越大 + 内存被帧撑爆）。SPSC 环形队列上实现很轻：满时按策略覆盖对应 slot，用序号区分"已被覆盖"，把丢掉的计入 `dropped`。TF/TBB 都没有这个能力（都只会阻塞），所以这不是"追平"，而是**本库的差异化优势**——建议直接做成 `.policy(...)` 挂在产生该队列的节点上，与 `.cap(...)` 并列。
   ```cpp
   pl::from_generator(camera_frame, /*cap=*/2)
     | pl::Map(preprocess).cap(2).policy(pl::Overflow::Conflate)   // 永远处理最新帧
     | pl::Map(infer).cap(2).policy(pl::Overflow::Block)           // GPU 阶段要背压
     | pl::Sink(render);
   ```

**P1 —— 值得做，但要动接口**

4. **节点级超时与看门狗**：`ctx.next_for(ms)` / `ctx.emit_for(ms)`（返回值区分"超时"和"EOS"），配合 `NodeSnapshot.last_progress_ns` 和 `Pipeline::idle_timeout(ms)`：超时就 abort，并把"卡在哪个节点"连证据一起打出来（该节点 busy/blocked/starved + 上下游队列水位）。用途：批窗口 flush、GPU 空闲卸载、相机断流自动收工、驱动挂死的兜底。
5. **容量按字节 + 启动校验**：`.cap_bytes(64_MB)` 或 `.cap(n, frame_bytes)`；启动时校验 `Σ(边容量 × 元素大小)` 是否超过预算，超了就报错/告警（把 README 里"1024×2MB≈2GB"这条经验变成机制）。自适应扩容（按 block 率动态调 cap）收益有限、实现复杂（SPSC 环扩容要握手），建议先不做。
6. **唤醒路径微优化**：`notify_one`；批量投递（`Batch` 场景）时"投完一批再 notify 一次"；把 `peak`/统计的写合并到一次。

**P2 —— 能力扩展（是否做取决于目标场景）**

7. **每元素 deadline / 优先级**：解决严格 FIFO 的 head-of-line blocking（一个慢元素拖住整级）。对实时视觉有意义（旧帧降级/丢弃），但会破坏"顺序由构造保证"的简洁模型，建议做成可选策略而不是默认。
8. **扇出（tee）与 MPSC ingest 节点**：现在"多消费者请自己搭、多生产者请自己在外面加锁串行化"，可以变成显式节点（每条分支各自有界队列 + 各自的背压），把手工活收进库里。
9. **等待遥测**：per-edge 等待时长直方图、wakeup/timeout 计数（用来回答"当前退避策略对这负载合不合适"，也是 P0-1 的自检手段）。

### 一张判断表

| 你的形态 | 建议 |
|---|---|
| 每元素 ns~百 ns 级微计算、要保序 | **本库**（+ `Batch`）；Taskflow/TBB 在这个区间是负优化 |
| 每元素 µs 级、阶段会阻塞（GPU/IO/驱动） | **本库**（线程亲和性 + 多路隔离），但先把 P0-1 的等待策略修了 |
| 长阶段、纯 CPU 密集不阻塞、单路 | 两者都行（都贴着下界）；看你要不要 per-stage 统计与 `cap` |
| 多路流共享一个池/一个进程 | **本库**（每阶段固定线程，路间隔离）；用 Taskflow 就必须把 worker 数按"所有阻塞阶段之和"给足 |
| 需要扇出、多生产者、复杂拓扑 | Taskflow 任务图 / TBB flow graph |
| 需要外部取消、截止时间、丢帧策略 | 现在都得**自己造**（P0-2/P0-3）；这三项是当前最值得补的短板 |

## 10. 复现

```bash
# 构建（Taskflow 用 FetchContent 抓 v4.1.0；也可以 -DUTILS_PIPELINE_TASKFLOW_DIR=/path/to/taskflow 走本地源码）
cmake -S . -B build-bench -DCMAKE_BUILD_TYPE=Release \
      -DUTILS_PIPELINE_BENCH_VS_TASKFLOW=ON \
      -DUTILS_PIPELINE_BUILD_EXAMPLES=OFF -DUTILS_PIPELINE_BUILD_TESTS=OFF
cmake --build build-bench -j

# 主表（7 轮中位数，钉到 8 个物理核）
taskset -c 0,2,4,6,8,10,12,14 ./build-bench/vs_taskflow --runs 7
# 关掉本库统计埋点的版本
taskset -c 0,2,4,6,8,10,12,14 ./build-bench/vs_taskflow_nostats --runs 7
# 第 4 节的配置扫描 / 第 3 节的节点统计
taskset -c 0,2,4,6,8,10,12,14 ./build-bench/vs_taskflow --runs 5 --sweep
taskset -c 0,2,4,6,8,10,12,14 ./build-bench/vs_taskflow --runs 5 --only coarse --detail
# 第 8 节：视觉/长任务形态（2MB 帧 + 阻塞式 GPU 阶段 + 多路流）
taskset -c 0,2,4,6,8,10,12,14 ./build-bench/vision_blocking --detail
```

其它可用开关：`--only <scenario>`、`--scale <F>`（元素数缩放，用来快速试）、`--tf-lines N`、`--tf-workers N`、`--tbb-tokens N`。

> 注意：本机运行间波动可达 ±10~20%，**跨次运行的绝对数字不可直接比**（同一份代码不同次运行见过 `ours/coarse` 38.4~43.5ms）。所有结论都建立在"同一轮内轮转互比"之上。
