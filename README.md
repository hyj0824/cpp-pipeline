# utils::pipeline

现代 C++20 的多线程流水线：**`|` 组装 + `run()` 执行**，每个节点一个线程，节点之间是有界无锁队列（自动背压）。

```
source ──▶ [Q] ──▶ map(thread#1) ──▶ [Q] ──▶ filter(thread#2) ──▶ [Q] ──▶ sink(thread#3)
```

```cpp
#include <utils/pipeline.hpp>
namespace pl = utils::pipeline;

auto stats = (pl::from_range(std::views::iota(0, 1'000'000))
              | pl::Map([](int x) { return x * 2; })
              | pl::Filter([](int x) { return x % 3 != 0; })
              | pl::Batch(1024)   // 位置有讲究：见「性能」一节，放最上游才真正摊薄开销
              | pl::Sink([&](const std::vector<int>& batch) { consume(batch); }))
                 .run();
std::cout << stats;
```

```
node                      in         out     dropped     busy_ms  blocked_ms  starved_ms       queue        peak
----------------------------------------------------------------------------------------------------------------
source                     0     1000000           0        5.85       25.46        0.00      0/1024        1024
map                  1000000     1000000           0       17.45       12.55        1.24      0/1024        1024
filter               1000000      666666      333334       18.11        4.15        8.93      0/1024        1024
batch(1024)           666666         652           0       13.31        0.00       17.80      0/1024        1024
sink                     652           0           0        0.55        0.00       30.53      0/1024          14
----------------------------------------------------------------------------------------------------------------
wall=31.90 ms  produced=1000000 (31352423.47/s)  consumed=652 (20441.78/s)  overlap=1.73x  bottleneck=filter
```

**什么时候不该用流水线**：上面这个任务是刻意"微计算"的（每个元素约 1ns），此时流水线是**负优化** —— 单线程循环只要 0.27ms。完整对照见「性能」里的那张表。

---

## 特性

| | |
|---|---|
| **端到端严格保序** | 拓扑严格串联 + 每队单进单出 ⇒ 顺序由构造保证，无需序号/重排缓冲 |
| **自动背压** | 节点间有界队列满了就阻塞上游，内存有上界，不会 OOM |
| **每节点一线程** | 阶段重叠执行（pipeline parallelism）；节点状态私有，写状态机不需要锁 |
| **自定义节点零成本接入** | 满足 concept 即可塞进 `\|`，无基类、无注册、无虚调用 |
| **无锁数据路径** | SPSC 环形队列 + 有界自旋 + 退避超时阻塞（实测 5ns/条，见下） |
| **内建统计** | 每节点 in/out/dropped/busy/blocked/starved/队列水位，一眼定位瓶颈；运行中可查 |
| **异常安全** | 任意节点抛异常 → 全链中止、线程全部退出、异常在 `run()` 按原始类型重抛 |
| **header-only** | 只要 C++20 和 `<thread>`；无第三方依赖 |

---

## 设计

### 1. 为什么严格串联、每节点一线程

流水线并行（不同阶段同时在跑）与数据并行（同一阶段处理多个元素）是两件事。这个库只做前者：

* 阶段重叠：`wall ≈ max(各阶段耗时)` 而不是 `Σ`。见 `examples/02`：3 个 150µs 的阶段、1200 个元素，串行 542ms → 流水线 202ms（**2.70x**），且 `Σ busy = 557ms ≈ 串行耗时`、`wall ≈ max(busy)`，模型完全对得上。
* 一旦引入阶段内并行（多 worker 抢同一个队列），顺序就变成"谁先算完谁先出"——**乱序是节点内并行的固有代价**，与队列无关。所以这里不做，需要时请在流水线外面做数据并行（多个流水线实例 + 各自保序），这样"顺序"这件事永远不需要额外机制来维护。

单个节点内部只做一件事：`while (auto item = ctx.next()) { ...; ctx.emit(...); }`。

### 2. 队列：为什么是 SPSC，为什么够快

严格串联 ⇒ 每条队列恰好**一个生产者线程 + 一个消费者线程**，这正是无锁 SPSC 环形队列唯一正确的适用场景。

```
push 只允许单线程调用；pop 只允许单线程调用
close()/abort()/size()/peak()/closed() 任意线程安全（只碰原子量）
```

等待策略是分层的，避免"一满就进内核睡觉"这种数量级的浪费：

1. 有界自旋（`pause` ×128）—— 覆盖绝大多数 ns 级交接；
2. 让出 CPU（`yield` ×2）—— 覆盖两个节点被调度到同一核的超订情况；
3. 条件变量 + **指数退避超时**（2µs → 64µs 封顶）—— 真空闲才睡。

第 3 步用带超时的等待而不是纯 `futex` 等待，是刻意的工程取舍：**正确性不依赖唤醒协议**。丢失唤醒最坏只是多等一个退避周期，永远不会挂死；唤醒标志（`producer_waiting_`/`consumer_waiting_`）只负责让常见情况立刻被唤醒，热路径上只多一次 relaxed load。`abort()` 也只置原子标志、不碰环，因此可以被"第三个线程"安全调用（异常传播需要它）。

### 3. 背压与取消

* **背压**：队列满 → `push` 阻塞 → 上游减速。外部投喂端同样会被拖住（`examples/04`：生产者 1051ms 里有 633ms 花在等下游）。
* **级联取消**：节点提前返回（`Head(n)`、汇节点返回 `false`）→ runner 关掉自己的输入队列 → 上游 `emit` 拿到 `false` → 上游返回 → 再关掉自己的输入……整条链自动退出，**额外生产量被队列容量封顶**（`examples/05`：`Head(25)` 时源只多生产了 8 条）。
* **异常**：`fail()` 记住第一个异常并 `abort()` 全部队列，所有线程从阻塞中醒来退出，`run()` 重抛。

### 4. 统计怎么读

| 列 | 含义 |
|---|---|
| `in` / `out` / `dropped` | 从上游取走 / 向下游投递 / 被过滤丢弃的元素数 |
| `busy_ms` | 线程存活时间 − 各种等待 = 花在**用户逻辑**上的时间 |
| `blocked_ms` | 因下游队列满而阻塞的时间（= 背压时间） |
| `starved_ms` | 因上游队列空而等待的时间（= 饥饿时间） |
| `queue` / `peak` | 该节点消费的队列（源节点显示其输出队列）当前水位与高水位 |
| `overlap` | `Σ busy / wall` = 平均同时有几个阶段在工作，也就是相对串行的加速比上界 |
| `bottleneck` | `busy` 最大的节点 = 决定吞吐的那个阶段 |

> 运行中用 `pipeline.snapshot()` 取的是即时值：正在进行的等待要等它结束才会累加进 `blocked/starved`，因此那一瞬间会算进 `busy_ms`。

---

## API

### 造源

| 写法 | 说明 |
|---|---|
| `make_pipeline(MySource{...})` | 自定义源节点 |
| `from_range(range, cap = 1024)` | 任意 range；左值容器按 view 引用（同 `std::views` 语义）；右值容器接管所有权**需要 GCC ≥ 12**（依赖 libstdc++ 对 P2415R2 `owning_view` 的支持，GCC 11 上编译不过，见 `benchmarks/vs-taskflow.md` §7） |
| `from_generator(fn, cap)` | `fn()` 返回 `std::optional<T>`，`nullopt` 表示流结束 |
| `[head, feed] = make_channel_source<T>(cap)` | 外部线程投喂：`feed.send(v)` / `feed.close()`（析构自动 EOS）；**send 只能来自单个线程** |

### 内建阶段

| | 语义 |
|---|---|
| `Map(f)` | `f` 返回 `T` 一一映射；返回 `std::optional<T>` 可选过滤（计入 dropped）；返回 `std::vector<T>` 一变多（flat-map） |
| `Filter(pred)` | 保留 `pred` 为真的元素 |
| `Tap(f)` | 旁路观察，不改变数据 |
| `Batch(n)` | 攒 `n` 个打包成 `std::vector`，结束时把不足一批的尾巴发出去。**放最上游**才能摊薄全部下游边（甜点区 `n=256~1024`，见「性能」） |
| `Flatten()` | `Batch` 的逆操作，摊平回单元素 |
| `Head(n)` | 只放行前 `n` 个，随后级联取消上游 |
| `Sink(f)` | 终端；`f` 返回 `bool` 时 `false` = 提前收工 |
| `custom<In, Out>(fn)` / `custom(fn)` | lambda 风格的中间节点，直接拿到 `NodeContext` |

组装期只有类型推导，`run()` 才启动线程；`start()` / `wait()` 可用于手动控制。

**队列容量归"产生该队列的节点"管**：`from_range(v, 64)` 设源到下一级的队列深度，`Map(f).cap(16)` 设 map 到下一级的深度。容量越小内存越省、背压越早传递，越大越能吸收抖动。

### 容量与溢出策略：`.cap(n).overflow(policy)`

每条边（归**产生该队列的节点**管，和 `.cap()` 并列）两个旋钮：**深度** + **满了怎么办**。

| `Overflow` | 丢数据？ | 阻塞？ | 语义 | 代价 |
|---|---|---|---|---|
| `Block`（默认） | 不丢 | 生产者阻塞（背压） | 压力逐级传递，内存有界 | 0 |
| `Throw` | 不丢 | 抛 `OverflowError` | "溢出是错误"，经 runner 传播、`run()` 重抛原始类型 | 0（判断落在 `push` 已有的"满"分支里） |
| `Drop` | 丢**新**的 | 不阻塞 | 生产者丢弃自己这条（`emit` 返回 `true`，继续跑） | 0 |
| `Conflate` | 丢**旧**的 | 不阻塞 | 消费者**总是拿到最新那条**（实时相机入口的标准形态） | 每 pop 一个 CAS（~10–20ns）+ 溢出时生产者一个 CAS；认领位 `cap` 字节 |

```cpp
from_range(camera, /*cap=*/2)                      // 相机入口：只留最新、永不阻塞
  | Map(preprocess).cap(2).overflow(pl::Overflow::Block)     // 不丢：背压给 GPU 阶段
  | Map(infer).cap(2).overflow(pl::Overflow::Throw)          // 不丢：溢出即错
  | Map(post).cap(8).overflow(pl::Overflow::Drop)            // 丢：丢新的、不阻塞
  | Sink(render);

// 外部投喂边同样可以配策略（第 2 个参数作用于投喂队列）
auto [head, feed] = pl::make_channel_source<Frame>(/*cap=*/1, pl::Overflow::Conflate);
```

**`Conflate` 的实现（每槽认领位，已在 TSAN 下验证）**：

生产者会绕过"消费者已消费"直接复用槽位（这正是"不阻塞"的代价），因此**并发正确性靠每槽一个认领位**（只在 `Conflate` 边分配，`Block/Throw/Drop` 边零成本）：

* 消费者读槽位前 `CAS 0→1` 认领，**在认领保护下复检水位**（作废则释放认领并跳过，绝不读该槽），读完**先发布 head、再释放认领**；
* 生产者复用最旧槽位前同样 `CAS 0→1`：拿不到就有界自旋（对方只在搬一条数据），极点情况兜底丢新条，**绝不无限等**；认领成功后**复验该条是否仍是"最旧活数据"**（消费者可能刚取走它 ⇒ 退让走正常写入）；
* 认领位与载荷分开 ⇒ **载荷可以是任意 `T`**（不需要平凡拷贝/句柄/`disposer` 回调）；
* `peek()` 在 `Conflate` 边上返回 `nullptr`：那条随时可能被顶掉，"看而不取"没有意义（文档中明确）。

**`Conflate` 的生命周期规则**（这是唯一需要理解的机制）：

* 生产者满时**不覆盖槽位**，只推进一个"丢弃水位"（`drop_watermark_`）；消费者读到 `索引 < 水位` 的项就**跳过**。生产者不碰槽位 ⇒ **任意 `T` 都安全**（无平凡拷贝/句柄限制、无需 disposer 回调）。
* 因为生产者会绕过"已消费"直接复用槽位，**消费者跳过作废项时绝不碰槽位**（早期版本在这里 `reset()` 了槽位，会析构掉生产者刚写进去的新值 —— 症状是消费者一条都收不到）。
* 于是作废值的析构归属很明确：**下一次复用该槽的生产者**（`optional::emplace` 会先析构旧内容）或**通道析构**时统一销毁 ⇒ 无泄漏、无双重析构。
* 计数：丢弃记在**生产者**节点上（`dropped` = 实际丢掉的元素数，`overflow_events` = 队列满被策略触发的次数）；消费者跳过作废项不重复计数。
* 语义是 best-effort：消费者晚读一次水位，最多多处理一条"本该被丢"的旧值（不影响正确性）。

### 上下文原语：非阻塞与"只看不取"

节点除了阻塞式 `next()/emit()`，还有一组非阻塞/选择性原语（都只在消费侧或生产侧内部操作，不改变 SPSC 不变量与顺序）：

| 原语 | 语义 | 典型用途 |
|---|---|---|
| `ctx.try_next()` | 有就取走，没有立刻返回 `nullopt`（计入 `processed`） | 抽干队列、非阻塞轮询 |
| `ctx.try_emit(v)` | 有空间就入队，否则返回 `false`（**只在成功时**计入 `emitted`） | 源侧"满就丢这一帧"（`DropNewest`），采集线程不阻塞 |
| `ctx.peek()` | **看队头但不取走**（零拷贝，返回槽内引用；下次消费后失效） | 先看再决定；等队头满足条件；避免为即将丢弃的数据付移动成本 |
| `ctx.skip(n)` | 丢弃前 n 条，**不移动值**、自动计入 `dropped`；返回实际条数 | 只处理最新：省掉 n 次移动，且记账自动正确 |
| `ctx.available()` | 队列当前积压条数 | 配合 skip 做"只留最新" |

"只处理最新"的标准写法（O(1) 次移动、记账自动）：

```cpp
while (auto first = ctx.next()) {                 // 阻塞取第一条
  int latest = *first;
  std::size_t dropped = 0;
  if (const std::size_t queued = ctx.available(); queued > 0) {
    dropped += ctx.skip(queued - 1);              // 丢掉堆积的旧数据（自动 dropped）
    if (auto newer = ctx.try_next()) {
      latest = *newer;
      ctx.mark_dropped(1);                        // 先前那条被替换掉：手动记一笔
      dropped += 1;
    }
  }
  (void)dropped;
  if (!ctx.emit(latest)) return;
}
```

注意 `try_next()` 取走的条数算 `processed`（它确实被取走了），只有 `skip()` 才自动算 `dropped`——所以"取出来又丢掉"要自己 `mark_dropped()` 一笔。这也正是 `skip` 相对于"n 次 `try_next` 再无视"的价值：**省掉 n 次移动 + 记账自动正确**。

**容量语义（已复核）**：`try_push/try_emit` 失败**严格等价于队列真的满**（`size == capacity`），`cap = 1` 也不例外 —— 详见 `tests/context_primitives.cpp`。内核 pipe 里"少于两个缓冲时，写一个非空管道也可能阻塞"那条注记**不适用于本库**：它的槽是页、写入是字节区间并被塞进最后一个缓冲的剩余空间，所以"管道未满（字节）"≠"还有空槽"；我们一个槽就是一个完整元素、不存在塞/拆，两个条件是同一件事。`cap = 1` 在本库只是**性能**上的取舍：它让每条数据都要一次握手（实测生产者阻塞 ~137 ns/条），所以想要阶段重叠请用 `cap >= 2`。

### 自定义节点

三种形态，满足 concept 即可（不需要继承）：

```cpp
struct MySource {                       // 源
  using output_type = double;
  void run(pl::SourceContext<double>& ctx) {
    for (...) if (!ctx.emit(v)) return;         // emit 返回 false = 下游收工了
  }
};

struct MyMachine {                      // 中间（可以有状态，不需要锁）
  using input_type = Event;
  using output_type = Session;
  static constexpr std::string_view node_name = "sessionizer";   // 可选：统计表里显示的名字

  std::unordered_map<UserId, Session> live;     // 节点私有状态

  void setup(pl::NodeContext<Event, Session>& ctx) {}       // 可选：建连/预热/分配缓冲
  void run(pl::NodeContext<Event, Session>& ctx) {
    while (auto e = ctx.next()) {               // nullopt = EOS
      ...
      ctx.emit(std::move(session));             // 可 0 次、1 次、多次
    }
  }
  void teardown(pl::NodeContext<Event, Session>& ctx) {     // 可选：EOS 后仍可 emit 冲刷尾部
    flush_remaining(ctx);
  }
};

struct MySink {                         // 汇
  using input_type = Session;
  void run(pl::SinkContext<Session>& ctx) {
    while (auto s = ctx.next()) { ...; }
    // ctx.stop() 可立即取消上游；直接 return 也可以（runner 会收尾）
  }
};
```

也支持 `operator()` 而不是 `run()`。`ctx` 提供：`next()` / `emit()` / `mark_dropped()` / `cancelled()` / `stats()` / `name()`。

**有状态节点的三条纪律**

1. 状态是线程私有的（一节点一线程），**不要跨节点共享**——那会重新引入数据竞争并破坏顺序确定性。
2. **状态不参与背压**：队列容量只封顶"在途元素"，你自己攒的窗口/会话表要自己设上限（不淘汰的 session 表会无限涨，这是有状态算子的经典内存泄漏）。
3. `run()` 之后读状态要走 `shared_ptr` 共享（节点对象已被 move 进 runner），或者把在线可见的数字放进 `ctx.stats()`。

---

## 性能

机器：AMD Ryzen AI 7 H 350（8 物理核 / 16 线程），g++ 11.4 `-O2`。队列基准把生产者/消费者钉在两个**独立物理核**上（`taskset -c 2,4`，避开 SMT 兄弟核；跨核依赖往返实测 ~60ns），复现：`taskset -c 2,4 ./build/queue_bench`。

### 队列成本（1M 条消息，最坏交接场景）

| 实现 | cap=1024 | cap=8 |
|---|---|---|
| **utils Channel**（无锁 SPSC + 指数退避自旋 + 超时睡眠） | **~4.8 ns/条** | **~20 ns/条** |
| 纯自旋参考（不阻塞、空转烧核，仅作参照） | ~2.0 ns/条 | ~17 ns/条 |
| 互斥量 + 条件变量（最初版本） | ~80 ns/条 | ~7950 ns/条 ⚠️ |

* 小队列是低延迟场景的常态，而"一满就 `futex` 睡眠"会让每条约 8µs——这是最初实现最大的问题，也是改成无锁 + 分级等待的直接原因。
* 批量载荷 `std::vector<int>(64)`：utils ~2.9 ns/**元素**（186 ns/批）vs 互斥量 ~15 ns/元素（980 ns/批）。
* 该基准在本机上的**运行间波动可达 ±30~50%**（同一份代码见过 2.5~8.7 ns/条），只看量级，不要看小数位；差异小于 1.5 倍的结论都需要交替 A/B 才能站住。

### 端到端

| 示例 | 结果 |
|---|---|
| `02_pipeline_speedup` 3 阶段 × 150µs/元素 | 串行 542ms → 流水线 202ms = **2.70x**（理论上限 2.70x，`Σbusy≈串行`、`wall≈max(busy)`） |
| `04_streaming` 20 万条流式 + 慢 sink | 生产者 60% 时间被背压阻塞；瓶颈正确指向 `slow_io` |
| `01_basics` 微计算场景 | 见下表：**这种情况流水线是负优化** |

### 反直觉的一张表（`examples/01_basics`）

任务：1M 个元素，每个元素只有约 1ns 的工作量（`x*2` + 取模判断）。所有方案轮转各跑 5 轮（这样机器频率/邻居负载的漂移对每行影响一致）：

| 方案 | 墙钟ms(最快~最慢) | CPU ms | M元素/s | 相对串行 | 汇端峰值 | 波动 |
|---|---|---|---|---|---|---|
| 串行（单线程循环） | **0.29** | 0.3 | 2290 | 1.00x | – | 1.00x |
| 流水线：逐元素算子 | 11.3~12.8 | 30.7 | 59 | 0.03x | 1024 | 1.13x |
| 流水线：`Batch(1024)` 放**末尾** | 9.4~17.9 | 27.0 | 71 | 0.03x | 2 | 1.91x |
| 流水线：`Batch(16)` 放**最前** | 10.0~13.8 | 23.6 | 67 | 0.03x | 1024 | 1.38x |
| 流水线：`Batch(64)` 放最前 | 9.1~11.3 | 18.6 | 73 | 0.03x | 2 | 1.24x |
| 流水线：`Batch(256)` 放最前 | **6.0~7.3** | **11.3** | 112 | 0.05x | 2 | 1.23x |
| 流水线：`Batch(1024)` 放最前 | 5.8~7.4 | 10.3 | 114 | 0.05x | 1 | 1.26x |

三条读法：

1. **单元素工作 ~1ns 时不要用流水线**：线程间交接要付跨核 cache line 传递 + 每元素簿记，串行比流水线快 **40 倍**。要么串行（或直接用 `std::views`），要么让每个元素有真实工作量 —— `02` 示例 150µs/元素 ⇒ 2.70x 加速。**流水线的收益来自阶段重叠，前提是单元素耗时 ≫ 交接成本。**
2. **`Batch` 要放在最上游，而且有明显甜点区**：`Batch(256~1024)` 放最前把时间压到 6~7ms、阶段 CPU 之和直接减半；`Batch(16)` 太小（消息数仍有 6 万，队列依旧被顶死，峰值 1024），**放在末尾则等于白加一个节点** —— 它只合并了最后一条边，自己却多一次 pop + 每元素 `push_back` + 每批一次分配，元素级交接次数一条没减（实测 9.4~17.9ms，与逐元素同一水平，抖动还最大）。批式算子写法：入参出参都是 `vector`，返回 `std::optional<std::vector<T>>` 表示"发一整批 / 整批丢弃"（`emit_traits` 把 `optional<vector>` 视作**单个批次**，不会摊平）。
3. **"汇端峰值"是判据**：顶格 1024 = 上游全被下游拖死（瓶颈是每元素开销，加线程加队列都没用）；Batch 放最前后降到个位数 = 各阶段解耦。**该形态下墙钟由跨核 cache line 时序主导**，同一份代码能差 1.3~1.9 倍 —— 微基准在队列饱和时不可信，这张表本身就是证据。

### 框架自身的每元素开销

上面那张表还顺带量出了两处"看不见"的成本，都已修掉：

| 位置 | 原来 | 现在 | 效果 |
|---|---|---|---|
| 统计计数（每元素每节点 2 次） | `fetch_add(relaxed)` —— x86 上是带 `lock` 前缀的 RMW | 单写者 ⇒ `load` + `store`（实测 **0.21ns/次**） | 逐元素流水线 61.6ms → 15.0ms |
| 每元素队列交接 | 互斥量 + 条件变量 | 无锁 SPSC + 自旋 + 退避超时 | cap=1024：80ns → **2.8ns/条**；cap=8：7950ns → 36ns/条 |
| 等待时的自旋轮询 | 每轮全速读对方的 `head_`/`tail_` | 轮询间隔指数退避（见「等待策略」） | 逐元素流水线 11.3ms → **9.1ms**，抖动变小 |

第三条最反直觉，值得展开：生产者等空间时反复读消费者的 `head_`，**读会把该 cache line 从对方的 Modified 拉成 Shared**，逼对方下一次 `store` 重新抢独占权（RFO）。结果是"等得更勤"反而拖慢了真正的瓶颈阶段。当时的表现是：把 `WaitTimer` 里的 `clock_gettime`（约 20ns）去掉之后，流水线**变慢 60%** —— 因为那两个 clock 调用意外地给轮询"减速"了。把轮询节流后，这个病态现象消失，性能也不再依赖"恰好有个慢操作压着"。

计数器只有本节点线程写、监控线程读，所以 `load+store` 不会丢更新；而 RMW 因为要保证原子性，5 个节点就是每个元素 10 次 `lock` 前缀操作 —— 这是当时最大的单项开销。

修完之后的每元素框架成本：逐元素流水线（4 个节点）约 **28ns/元素**（≈7ns/节点/元素），其中主要是跨核 cache line 传递 —— 这部分只能靠批处理摊销，或者让元素本身有足够工作量。

### 关闭统计埋点（`UTILS_PIPELINE_NO_STATS`）

埋点可以整体编译掉：定义宏（或 CMake `-DUTILS_PIPELINE_NO_STATS=ON`）后所有计数与计时变成空操作。关闭后 `run()` 只保证墙钟时间有效，节点数值为 0（表格会打印一行提示）。

**隔离成本**（微基准实测）：

| 埋点 | 单价 | 说明 |
|---|---|---|
| 计数器 tick | **0.21 ns/次** | `load`+`store` 到本节点独占的 cache line，可忽略 |
| 等待计时 | **约 40 ns/次** | 每次等待 2 次 `clock_gettime`；**全部成本在这里**，且正比于"等待事件频率"而非元素数 |

**端到端不要指望稳定加速**。严格交替 A/B（同一台机器、6 轮取每行最优，`01_basics`）：

| 方案 | stats 开 | stats 关 | 开/关 |
|---|---|---|---|
| 逐元素 | 8.6 | 12.5 | 0.69x |
| `Batch(1024)` 末尾 | 8.1 | 12.5 | 0.65x |
| `Batch(16)` 最前 | 11.0 | 10.0 | 1.10x |
| `Batch(256)` 最前 | 5.7 | 6.8 | 0.84x |
| `Batch(1024)` 最前 | 5.5 | 6.4 | 0.86x |

差异在 −35% ~ +10% 之间来回、方向都不一致 —— **关掉埋点甚至常常更慢**。两个原因：

1. 这笔成本落在**正在等待**的阶段身上，而"在等待"说明它不是瓶颈、有余量，因此不影响吞吐；
2. 在队列饱和的形态下墙钟由跨核 cache line 时序主导（见上一节），而 `clock_gettime` 顺手给轮询减了速，有时反而"有益"。

所以这个开关的正确定位是：**① 跑基准时去掉测量扰动**（A/B 比较 instrumentation 本身）；**② 等待极频繁 + 单元素工作量极小的形态下榨最后一点**。真正的杠杆是**减少等待事件**：批处理、加大队列容量、或让每个元素有真实工作量。

**刻意不跟 `NDEBUG` 挂钩**，三个原因：① CMake 的 `Release/RelWithDebInfo` 会自动定义 `NDEBUG`，那样发布构建的统计会静默变成 0，而"看见瓶颈在哪"恰恰是生产环境最需要的；② `NDEBUG` 的语义是关掉 `assert`，统计不是断言；③ header-only 库改的是内联函数体，混用不同定义的 TU 会违反 ODR —— 它必须是显式、全局一致的开关。想"发布构建自动关闭"也行，在自己的构建系统里显式加 `target_compile_definitions(... UTILS_PIPELINE_NO_STATS)`。

### 等待策略：为什么没有"正确常数"

等待方（队列满/空）只能靠观察对方的索引来知道何时被解除，而**读会把对方的 cache line 从 Modified 拉成 Shared，逼对方下一次 `store` 重新抢独占权（RFO）**。于是"轮询间隔"和"自旋总预算"是两个必须权衡的旋钮，而它们的**最优值取决于等待时长分布**，没有普适常数。实测（`queue_bench`，交替 3 轮）：

| 自旋策略 | cap=1024（深队列） | cap=8（浅队列） | vec(64) 批载荷 |
|---|---|---|---|
| 固定间隔（每轮 8 次 pause，64 轮） | **2.5~2.9 ns/条** | 35~37 ns/条 | 260~282 ns/批 |
| 指数退避 1→2→4→…→8（64 轮） | 3.8~6.1 | 20~23 | 253~266 |
| **指数退避 1→2→4→…→64（16 轮）** ← 采用 | 4.2~4.9 | **20.1~20.8** | **183~191** |

* 排名随队列深度**翻转**：深队列的零工作量 ping-pong 里固定间隔更快（这一项的机制我没能完全定论，怀疑是与消费者产出节奏的相位关系有关，如实标注），浅队列与批载荷下指数退避稳定更优（1.4~1.8x）。
* 采用指数退避的理由：① 每轮间隔不是拍出来的常数，而是从 1 开始翻倍，短等待仍然密集探测（不增加延迟）、长等待自动稀疏（少抢对方的行）；② 上限有依据 —— 约一次 cache line 转移的时间尺度（本机依赖往返 ~60ns），比它更慢就没有信息增益；③ 自旋总预算 ≈ 换个办法要付的代价（睡一觉是 µs 量级，所以自旋 ~0.5-1µs 止损）。
* **在真实流水线里这个选择基本无关紧要**：节点之间只要有实际工作量，等待时长就会远离这个 ns 级窗口，两种策略的端到端差异落在噪声内。

**慢路径：无超时的 `std::atomic::wait/notify`（P0 改造）**

自旋阶段之后不再用"带超时的条件变量 + 退避"，而是**无超时阻塞**：

| | 改造前（condvar + 1ms 退避上限） | 改造后（`atomic::wait/notify`） |
|---|---|---|
| 每次等待的时长 | 有硬编码超时（起点 2µs、上限 1ms） | **无**（值不变就一直睡，由对方 notify 唤醒） |
| 唤醒机制 | condvar + mutex（内核里两次 futex 往返） | 队列自身的索引字（一次 futex） |
| 唤醒往返（两边真睡） | 58.8 µs | **1.8~3.3 µs** |
| 每次超时的 CPU 成本 | **11.55 µs**（实测；长等待要付 log2(T/上限) 次） | 不存在 |
| GPU 阻塞形态（5ms 阶段 × 100） | 进程 CPU 58~63 ms | **27~30 ms（2.2x）**，墙钟不变 |
| 队列基准 cap=1024 / cap=8 | 3.5~6.5 / 20~28 ns | **3.3~5.3 / 16~22 ns**（持平或更好） |

实现要点：每方向一个 **64 位打包状态字**（低 61 位索引 + 心跳位 + closed + aborted）。索引本身就是等待目标 —— 索引一变，睡着的等待者就会被唤醒；`close()/abort()` 用 `fetch_or` 改控制位、心跳用 `fetch_xor` 翻转心跳位，**都保证"值一定变化"**（`atomic::wait` 只在值变化时返回）。快路径一个字没改（仍是"发布索引 = 一次 release store"）。

**看门狗（P0′）：无超时之后唯一剩下的兜底**

无超时意味着"门控漏发 notify"（生产者判断"对方不需要被叫醒"时用了可能偏旧的缓存索引）会变成永久睡眠。这是极小概率的竞态窗口，但不是零，所以由看门狗兜底：

* 无进展超过阈值 → `heartbeat()`：翻转所有队列的心跳位（值变化）+ `notify_all` → 睡着的全部醒来重查谓词，**自愈**。救回次数记在 `Stats::stall_recoveries`（>0 就是这个漏发真的发生过）。
* 心跳后仍无进展，且存在**「有活可干却不干」**的节点（输入队列里还有数据、但窗口内一条都没消费）→ 判定真卡死，`abort` 并抛 `StallError`，诊断里给出该节点名 + 全部节点的 busy/blocked/starved/队列水位。
* 所有节点都在等待（队列都空）→ 视为**合法空闲**（等外部相机数据）或用户自身的逻辑死锁，只心跳、不 abort。外部投喂的流水线由 `make_channel_source` 标记，据此豁免。
* 阈值自适应：`max(200ms, 20 × 最慢阶段的单元素 busy)`，可用 `pipeline.stall_limit(ms)` 固定、`pipeline.watchdog(false)` 关闭；`pipeline.stalled()` 可在监控线程里查"是否已判定卡死"。
* 注意：卡在用户代码里的节点**无法被抢占**，所以判定之后 `wait()` 仍要等它自己返回（不会永久挂死，但也不会立刻返回）——这也是"节点务必不要无限阻塞"的原因。

## 与成熟方案实测对比（Taskflow / oneTBB 的保序流水线）

"自研到底有没有必要"这件事做了实测：`benchmarks/vs_taskflow.cpp` 把本库、**Taskflow v4.1.0**（`ScalablePipeline` + 全部 `PipeType::SERIAL`）、**oneTBB**（`parallel_pipeline` + 全部 `filter_mode::serial_in_order`）和单线程串行放在**同一份工作函数**上跑，线程数相同（5）、语义相同（都是逐级保序，实测三者乱序均为 0、checksum 一致）、每轮各引擎轮转互比取中位数。完整方法、配置扫描和原始数据见 **[`benchmarks/vs-taskflow.md`](benchmarks/vs-taskflow.md)**。

单位 **ns/元素**（7 轮中位数；Taskflow/oneTBB 用的都是它们自己的最优配置，扫描过程见报告）：

| 场景（每级工作量 / 元素数） | 串行 | 本库 | 本库+Batch | Taskflow v4.1 | oneTBB |
|---|---:|---:|---:|---:|---:|
| 全空（纯交接）/ 40 万 | 4.0 | 34.6 | **14.2** | 188.6 | 188.8 |
| 100ns ×4 / 100 万 | 389 | 147 | **97** | 384 | 483 |
| 2µs ×4 / 2 万 | 8071 | **2267** | 2365 | 2529 | 2759 |
| 20µs ×4 / 2000 | 80655 | **21687** | 22549 | 25051 | 23256 |
| 不均衡 [20,1,1,1]µs / 2000 | 23032 | 27038 | **20774** | 25638 | 25830 |

四条读法：

* **每元素交接成本差 5 倍**（34.6ns vs 188.6ns），这直接决定收益下限：单元素工作量 ≲200ns 时 Taskflow 的流水线进不了收益区（100ns×4 只有 1.01x，等于白干），本库 2.66x、加一行 `Batch(1024)` 后 **4.01x = 理论上界**。
* **粗计算场景本库更接近上界**：20µs×4 时本库 3.72x（上界 4.00x），Taskflow 3.22x，oneTBB 3.47x；2µs×4 同理（3.56x / 3.19x / 2.93x）。
* **瓶颈集中时必须批处理**：不均衡场景下"逐元素"的本库也打不过串行（0.85x，Taskflow 0.90x、oneTBB 0.89x 同样如此），`Batch` 之后 1.11x（上界 1.15x）—— 唯一一个"不批处理就赢不了"的场景，而 Taskflow/TBB 想批量得自己在 pipe 里写缓冲。
* **成熟方案的保序是有条件的**：Taskflow 里想给某一级更高的吞吐就得换成 `PipeType::PARALLEL`，那一瞬间端到端口序就没了（实测乱序 1882/2000，消费数还少 1），要保序得在末端自己加重排；本库的保序是"严格串联 + SPSC"的构造副产品，零成本零代码。另外 Taskflow 的 profiler 在流水线上只能看到 line task 的整段区间（实测 15000 次 pipe 调用只记录到 5002 条事件），**逐级耗时看不见**；本库自带 per-node busy/blocked/starved/队列水位。

反向的代价也量了（这些是选成熟方案更合适的场合）：

| | 本库 | Taskflow |
|---|---|---|
| 每次启动固定成本 | 0.26 ms（每实例新建 5 根线程） | 0.050 ms（`Executor` 线程池复用） |
| 扇出 / 多生产者 / 复杂拓扑 | ✗（严格一进一出，刻意不做） | ✓（完整任务图、`PARALLEL` pipe） |
| 最小流水线 TU 编译时间 / 峰值内存 | 1.25 s / 201 MB | 3.60 s / 379 MB |
| 最小程序体积 | 106 KB | 169 KB |
| 依赖 / 头文件体积 | 无依赖 / 7 文件 100KB | 无依赖 / 70 文件 1.2MB |

复现（Taskflow 用 FetchContent 抓 v4.1.0，也可 `-DUTILS_PIPELINE_TASKFLOW_DIR=/path/to/taskflow` 走本地源码）：

```bash
cmake -S . -B build-bench -DCMAKE_BUILD_TYPE=Release -DUTILS_PIPELINE_BENCH_VS_TASKFLOW=ON
cmake --build build-bench -j
taskset -c 0,2,4,6,8,10,12,14 ./build-bench/vs_taskflow --runs 7        # 主表
taskset -c 0,2,4,6,8,10,12,14 ./build-bench/vs_taskflow --runs 5 --sweep  # 配置敏感性
```

---

## 线程模型与契约

**可以**：

* 每个节点内部随便用状态，不需要锁；
* 在 `teardown()` 里 emit（冲刷最后一段窗口）；
* 从任意线程调 `pipeline.snapshot()` 做在线监控；
* 自定义节点抛异常（会被安全传播）。

**不可以**：

* 同一个队列被多个线程 `push`（含 `ChannelSender::send` 并发调用）——SPSC 要求单生产者。多 ingest 线程请先在外部串行化：多线程 → 一把锁 → 单 feeder 线程 → `make_channel_source`；
* 从外部读正在被节点修改的状态；
* 同一条 `Pipeline` 跑两次（`run()` 会抛 `std::logic_error`；要重跑就重新组装）。

---

## 适用场景与取舍：什么时候用它，什么时候用 oneTBB

本库只负责**跨阶段的流水线重叠、交接与背压**；阶段内部的并行度由你的 kernel 自己带来（GPU 推理、OpenCV、SIMD/多线程库）。

**该用它**：阶段会**阻塞**（等 GPU、等 IO）或需要**线程亲和性**（CUDA context/stream、OpenCV 线程局部缓冲、JIT/对象池），而 kernel 自身已经并行。这种形态下 oneTBB 这类工作窃取池**不是**合适的编排层：

* **在任务里阻塞是危险的**：blocked worker 占住池子，池满即饿死甚至卡死（Intel 文档明确警告；oneTBB 至今没有自动阻塞检测）。`cv::parallel_for_` 自身也是阻塞式、还可能用同一个 arena，嵌进去更糟。
* **工作窃取没有线程亲和性**：同一个节点的函数会跑在不同线程上，`thread_local`、CUDA stream/context、对象池全部失效；而本库是"一节点一稳定线程"。
* 节点内并行在这里也**没有收益**：没有可窃取的 CPU 工作，池子只会在阻塞上打转。

**不该用它**（改用 TBB / PSTL / `std::execution`）：所有阶段都是 **CPU 密集且不阻塞**的纯计算 —— 工作窃取能自动负载均衡，而"每阶段一线程"既不会更快也没必要。

### GPU/IO 形态实测（模拟：中间阶段每帧阻塞 5ms，两侧阶段很快）

| | 结果 |
|---|---|
| 墙钟 | 525 ms（理论下界 500 ms ⇒ 阶段重叠完全生效） |
| **进程 CPU 时间** | **73 ms**（4 个线程若在自旋会是 ~2100 ms）⇒ 等待阶段在睡觉，不烧核 |
| 各阶段 | GPU 阶段 busy=524 ms；其余 blocked/starved ≈ 493~525 ms、busy ≈ 0 |
| 峰值队列 | 2（`cap=2`，在飞内存有界） |

### 大载荷（图像帧）的三条规矩

| | 规矩 | 实测依据 |
|---|---|---|
| **容量** | `.cap(2~4)`，别用默认 1024 | 1024 帧 × 2 MB ≈ **6 GB**。容量归"产生该队列的节点"管：`from_generator(fn, 2)` / `Map(...).cap(2)` / `Tap(...).cap(2)` |
| **内存** | 帧池复用，别每帧新建缓冲 | 每帧新分配 2 MB（含 page fault）**0.113 ms/帧** → 帧池 **0.006 ms/帧**，**14~20x**；池本身就是天然背压 |
| **拷贝** | 载荷定义成"不可拷贝、只可移动" | **编译期保证零拷贝**：2 MB 帧在队列里只搬 3 个指针，有拷贝就编不过 |

* `Batch` / `Flatten` 对这类载荷没必要（每帧成本已远大于队列成本），`Map` / `Tap` / `Sink` / `Head` 是主力。
* 统计建议**保持开启**：该粒度下开销是 0.001% 量级，而"哪个阶段是瓶颈"恰恰是图像流水线最需要回答的问题（上表 98% 时间耗在源上就是这么看出来的）。

---

## 已知限制 / 明确不做

* **不支持扇出（fork/merge）**。拓扑是线性的；多路输入请合并后单路进（或起多条流水线）。
* **不做阶段内并行**（多 worker 抢同一队列）。需要时用多个流水线实例在外层做数据并行，顺序语义才不需要额外机制。
* **不保序的并行/有序并行/按 key 分区**都没有实现——讨论见前文"为什么严格串联"。
* **批载荷零拷贝**：`Batch` 每批会分配一次 `std::vector`（约 1-2ns/元素）。要彻底零拷贝需要上下游交换缓冲池，会要求载荷可交换、可置空，留作后续。
* 没有运行期动态改拓扑、没有时间窗口/定时器、没有 `stop_token` 协作式取消（取消走 `close`/`abort` 级联）。

下面几条是**与成熟方案对照后实测出来的短板**，细节、数据与修法见 [`benchmarks/vs-taskflow.md`](benchmarks/vs-taskflow.md) §9：

* **没有外部取消 / 截止时间**：`Pipeline` 只暴露 `start/wait/run/snapshot/finished`，一个卡在下游或驱动里的节点会让 `wait()` 永远不返回（Taskflow 有 `Future::cancel()`、oneTBB 有 `task_group::cancel()`）。待补：`cancel()` + `wait_for(ms)` + `Stats.stop_reason`、`ChannelSender::send_for()`。
* **没有节点级超时 / 看门狗**：`ctx.next_for(ms)`、`NodeSnapshot.last_progress_ns`、`idle_timeout` 都没有，做批窗口 flush、相机断流收工、驱动挂死兜底都得自己造。
* **背压只有"阻塞"一种策略**：没有 `DropOldest/DropNewest/Conflate`（实时相机 + 慢消费者时，正硠做法是只留最新帧，而不是排队等内存涨——这条不是"追平"，Taskflow/oneTBB 也没有）。
* **长等待时退避策略烧 CPU**：退避起点固定 2µs ⇒ 一次 5ms 等待要付 ~13 次超时唤醒，而实测每次超时唤醒 ≈ 11.4µs CPU（视觉形态下 200 帧共 0.15s，是同场景 Taskflow 的 4.8 倍）。修法：退避起点按最近等待时长的 EMA 自适应（实测 −55%），或提供 `WAIT_MODE=blocking`；**快路径不动**，吞吐基准不受影响。
* **容量只能按个数写**（`.cap(n)`）：2MB 帧要自己算（1024×2MB≈2GB），没有 `.cap_bytes(...)`、没有启动时校验、没有自适应。

---

## 构建与测试

接入自己的项目见上面的「接入你的项目」一节。

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=RelWithDebInfo
cmake --build build -j
ctest --test-dir build              # 压力测试
./build/01_basics ./build/03_custom_nodes ...
taskset -c 2,4 ./build/queue_bench  # 队列基准（换成你自己的两个物理核）
```

无锁代码的正确性靠 `tests/channel_stress.cpp` 兜底，覆盖：随机容量/随机让出的严格 FIFO 与完整性、`close` 排空 vs `abort` 立即 EOS、满队列必须真的阻塞、容量上界、**丢失唤醒折磨**（容量 1~4 + 双方随机睡眠，强制上千次走阻塞路径）、非平凡载荷（`std::string` / `unique_ptr`）、非 2 的幂容量。另配 2 秒无进展即判失败的看门狗（挂死会以退出码 2 结束）。

验证方式（本仓库当前状态：全部通过，0 警告）：

```bash
# 线程竞争
g++ -std=c++20 -O1 -g -fsanitize=thread -pthread -Iinclude tests/channel_stress.cpp -o /tmp/t
setarch $(uname -m) -R /tmp/t          # TSAN 需要关掉 ASLR
# 内存/UB
g++ -std=c++20 -O1 -g -fsanitize=address,undefined -pthread -Iinclude tests/channel_stress.cpp -o /tmp/a && /tmp/a
```

---

## 接入你的项目

要求：**C++20 + Threads**（通过 `target_compile_features`/`Threads::Threads` 自动传递，下游不必自己设 `CMAKE_CXX_STANDARD`，也没有别的依赖）。以下是三种方式，都在本仓库实测过。

### ① `add_subdirectory` / git submodule（内部项目推荐）

```cmake
add_subdirectory(third_party/utils-pipeline)      # 或 add_subdirectory(${CMAKE_SOURCE_DIR}/...)
target_link_libraries(my_app PRIVATE utils::pipeline)
```

作为子项目接入时：**示例/测试/基准默认全关**，不会往宿主的构建里塞目标；宿主自己的 `CMAKE_BUILD_TYPE`、`CMAKE_EXPORT_COMPILE_COMMANDS` 也不会被改（这些只在"本库是顶层工程"时生效）。

### ② `FetchContent`（从 git tag 拉）

```cmake
include(FetchContent)
FetchContent_Declare(utils-pipeline
    GIT_REPOSITORY <your-repo-url>
    GIT_TAG        v0.1.0)
FetchContent_MakeAvailable(utils-pipeline)
target_link_libraries(my_app PRIVATE utils::pipeline)
```

### ③ 安装后 `find_package`

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j && cmake --install build --prefix /opt/utils-pipeline
```

```cmake
find_package(utils-pipeline 0.1 REQUIRED)          # 或 -DCMAKE_PREFIX_PATH=/opt/utils-pipeline
target_link_libraries(my_app PRIVATE utils::pipeline)
```

装完的产物：`include/utils/...`、`lib/cmake/utils-pipeline/{config,config-version,targets}.cmake`。

### ④ 不用 CMake

header-only，只有两件事：把 `include/` 加进头文件路径、开 C++20 并链接 pthread。

```bash
g++ -std=c++20 -O2 -pthread -I/path/to/utils-pipeline/include my_app.cpp
```

### 开关

| 选项 | 默认 | 说明 |
|---|---|---|
| `UTILS_PIPELINE_NO_STATS` | OFF | 编译掉所有统计埋点（INTERFACE 定义会下发给整个可执行文件 —— **必须全项目一致**，见「关闭统计埋点」） |
| `UTILS_PIPELINE_BUILD_EXAMPLES` / `_TESTS` / `_BENCHMARKS` | 顶层 ON、子项目 OFF | 只在开发本库时需要 |

最小消费者（`#include <utils/pipeline.hpp>`）：

```cpp
#include <utils/pipeline.hpp>
#include <cstdint>
#include <iostream>
#include <vector>

int main() {
  std::uint64_t total = 0;
  auto stats = (utils::pipeline::from_range(std::views::iota(0, 100'000), /*cap=*/8)
                | utils::pipeline::Batch(256)
                | utils::pipeline::Sink([&total](const std::vector<int>& batch) {
                    for (int v : batch) total += static_cast<std::uint64_t>(v);
                  }))
                   .run();
  std::cout << stats;   // 分阶段统计表
  return stats.consumed == 0 ? 1 : 0;
}
```

## 目录

```
include/utils/pipeline.hpp          总入口（#include <utils/pipeline.hpp>）
include/utils/pipeline/
  channel.hpp    SPSC 无锁环形队列（自旋 + 退避超时阻塞）
  stats.hpp      NodeStats / 快照 / 表格输出
  core.hpp       PipelineState、各种 Context、Node 概念、线程 Runner
  nodes.hpp      内建节点与源
  pipeline.hpp   Stage<T>、operator|、Pipeline
examples/        01 基础 / 02 加速比模型 / 03 自定义节点+状态机 / 04 流式+背压 / 05 异常与提前退出
benchmarks/      queue_bench：队列成本（README 数字的出处）
                 vs_taskflow(.cpp/.md)：与 Taskflow v4 / oneTBB 的保序流水线对照基准与报告
tests/           channel_stress：并发正确性压力测试
```
