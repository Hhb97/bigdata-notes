---
level: 进阶
tags: [Flink, 架构, JobManager, TaskManager]
summary: Flink 整体架构：Client、JobManager、TaskManager 分工与作业提交执行流程
---

# Flink 整体架构：JobManager 与 TaskManager

> [!ABSTRACT] 一句话版本
> - Flink 是主从架构：JobManager 负责调度与协调，TaskManager 负责执行具体任务。
> - 理解「并行度 → 算子子任务 → Task Slot → TM」的映射，是看懂资源与性能的前提。
> - 作业提交后先生成执行图，再按 Slot 共享策略把子任务打包到容器里执行。

## 一、核心角色与职责

| 角色 | 职责 | 关键点 |
| --- | --- | --- |
| Client | 提交作业、生成 JobGraph | 不参与实际执行，提交后可断开 |
| JobManager | 调度、Checkpoint 协调、故障恢复 | 包含 Scheduler 与 CheckpointCoordinator |
| TaskManager | 执行子任务、管理 Slot、缓存数据 | 每个 TM 是一个 JVM 进程 |
| Slot | TM 内的固定资源分片 | 决定并发上限；slot sharing 让算子链共享 Slot |

**JobManager 高可用**：生产环境必须用 HA（ZK 或 K8s），否则 JM 挂掉会导致作业失败。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：Flink 主从架构与作业提交路径">
<rect class="b1" x="25" y="55" width="130" height="40" rx="9"/>
<rect class="b2" x="180" y="55" width="150" height="40" rx="9"/>
<rect class="b3" x="355" y="55" width="160" height="40" rx="9"/>
<rect class="b5" x="540" y="55" width="175" height="40" rx="9"/>
<line class="l" x1="155" y1="75" x2="180" y2="75" marker-end="url(#arr)"/>
<line class="l" x1="330" y1="75" x2="355" y2="75" marker-end="url(#arr)"/>
<line class="la" x1="330" y1="90" x2="540" y2="90" marker-end="url(#arr-a)"/>
<text class="ts" x="90" y="66" text-anchor="middle" dominant-baseline="middle">Client</text>
<text class="ts" x="90" y="85" text-anchor="middle" dominant-baseline="middle">生成 JobGraph</text>
<text class="ts" x="255" y="66" text-anchor="middle" dominant-baseline="middle">JobManager</text>
<text class="ts" x="255" y="85" text-anchor="middle" dominant-baseline="middle">调度/Checkpoint</text>
<text class="ts" x="435" y="66" text-anchor="middle" dominant-baseline="middle">TaskManager 1</text>
<text class="ts" x="435" y="85" text-anchor="middle" dominant-baseline="middle">Slot × N</text>
<text class="ts" x="627" y="66" text-anchor="middle" dominant-baseline="middle">TaskManager 2</text>
<text class="ts" x="627" y="85" text-anchor="middle" dominant-baseline="middle">Slot × N</text>
<rect class="bg" x="20" y="178" width="720" height="24" rx="7"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">StreamGraph → JobGraph → ExecutionGraph → 物理执行图</text>
</svg>
<figcaption>图 1：Flink 主从架构与作业提交路径</figcaption>
</figure>

## 二、从 API 到执行的四层图

Flink 内部有清晰的图演化链路：

1. **StreamGraph**：用户 API 调用的原始 DAG。
2. **JobGraph**：做算子链（operator chaining）合并后的图，是提交给 JM 的单位。
3. **ExecutionGraph**：并行化后的物理执行计划，含每个并行子任务。
4. **物理执行图**：实际运行在 TM 上的任务与数据交换。

> [!NOTE] 算子链
> 上下游算子如果并行度相同、均为 one-to-one 转发、且没有被禁用链，就会被合并进同一个 Task，减少线程切换与网络序列化开销。

<figure class="fig">
<svg viewBox="0 0 760 260" class="dg" role="img" aria-label="图 2：StreamGraph 到物理执行图的四层演化">
<text class="th" x="380" y="30" text-anchor="middle">四层图：代码怎么变成分布式任务</text>
<text class="ts" x="40" y="71" dominant-baseline="middle">StreamGraph</text>
<rect class="b1" x="150" y="56" width="110" height="30" rx="7"/>
<text class="ts" x="205" y="71" text-anchor="middle" dominant-baseline="middle">Source</text>
<line class="l" x1="260" y1="71" x2="275" y2="71" marker-end="url(#arr)"/>
<rect class="b1" x="275" y="56" width="110" height="30" rx="7"/>
<text class="ts" x="330" y="71" text-anchor="middle" dominant-baseline="middle">map</text>
<line class="l" x1="385" y1="71" x2="400" y2="71" marker-end="url(#arr)"/>
<rect class="b1" x="400" y="56" width="110" height="30" rx="7"/>
<text class="ts" x="455" y="71" text-anchor="middle" dominant-baseline="middle">keyBy</text>
<line class="l" x1="510" y1="71" x2="525" y2="71" marker-end="url(#arr)"/>
<rect class="b1" x="525" y="56" width="110" height="30" rx="7"/>
<text class="ts" x="580" y="71" text-anchor="middle" dominant-baseline="middle">Sink</text>
<text class="ta" x="650" y="71" dominant-baseline="middle">原始 DAG</text>
<text class="ts" x="40" y="121" dominant-baseline="middle">JobGraph</text>
<rect class="b2" x="150" y="106" width="235" height="30" rx="7"/>
<text class="ts" x="267" y="121" text-anchor="middle" dominant-baseline="middle">Source → map（算子链合并）</text>
<line class="l" x1="385" y1="121" x2="400" y2="121" marker-end="url(#arr)"/>
<rect class="b2" x="400" y="106" width="110" height="30" rx="7"/>
<text class="ts" x="455" y="121" text-anchor="middle" dominant-baseline="middle">keyBy</text>
<line class="l" x1="510" y1="121" x2="525" y2="121" marker-end="url(#arr)"/>
<rect class="b2" x="525" y="106" width="110" height="30" rx="7"/>
<text class="ts" x="580" y="121" text-anchor="middle" dominant-baseline="middle">Sink</text>
<text class="ta" x="650" y="121" dominant-baseline="middle">提交单位</text>
<text class="ts" x="40" y="171" dominant-baseline="middle">ExecutionGraph</text>
<rect class="b3" x="150" y="156" width="110" height="30" rx="7"/>
<text class="ts" x="205" y="171" text-anchor="middle" dominant-baseline="middle">链-1</text>
<rect class="b3" x="275" y="156" width="110" height="30" rx="7"/>
<text class="ts" x="330" y="171" text-anchor="middle" dominant-baseline="middle">链-2</text>
<rect class="b3" x="400" y="156" width="110" height="30" rx="7"/>
<text class="ts" x="455" y="171" text-anchor="middle" dominant-baseline="middle">keyBy-1</text>
<rect class="b3" x="525" y="156" width="110" height="30" rx="7"/>
<text class="ts" x="580" y="171" text-anchor="middle" dominant-baseline="middle">keyBy-2</text>
<text class="ta" x="650" y="171" dominant-baseline="middle">按并行度展开</text>
<rect class="bg" x="40" y="200" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="218" text-anchor="middle" dominant-baseline="middle">并行度 2 时，每个算子展开成 2 个子任务；keyBy 处产生全连接 shuffle</text>
<text class="ts" x="380" y="238" text-anchor="middle" dominant-baseline="middle">物理执行图是它在 TM 上的实际部署，Flink 不再单独呈现</text>
</svg>
<figcaption>图 2：算子链在第二层合并，并行化在第三层展开</figcaption>
</figure>

每一层只做一件事：第二层做**算子链合并**（把能本地转发的算子打包），第三层做**并行化展开**（按并行度把每个算子变成 N 个子任务）。

物理执行图不是一个独立的数据结构，它是 ExecutionGraph 在 TaskManager 上的实际部署形态，Flink 内部并不单独构造它。

## 三、Slot 共享与资源计算

一个 TM 的 slot 数代表它能并行执行的子任务槽位。开启 slot sharing（默认）后，不同算子的子任务可以共享同一个 slot，使集群资源利用率更高。

资源估算的经验公式：**所需 Slot 数 ≈ 作业最大并行度**（在 slot sharing 开启时）。关闭 sharing 时，Slot 需求等于所有算子并行度之和，会急剧膨胀，只适用于隔离要求极高的场景。

## 例子：图演化与 Slot 共享是理解架构的两把钥匙

一个作业的 Slot 账本，手算一遍就清楚了。假设作业是：

```text
source(p=6) -> map(p=6) -> keyBy -> window(p=12) -> sink(p=4)
```

先看成链：

| 边界 | 并行度 | 转发方式 | 能否成链 |
| --- | --- | --- | --- |
| source → map | 6 → 6 | forward | 能，合并成一个 Task |
| map → window | 6 → 12 | keyBy（hash） | 不能，并行度不同且要跨网络重分布 |
| window → sink | 12 → 4 | rebalance | 不能，并行度不同 |

于是物理上是三组 Task：`source+map` 六个、`window` 十二个、`sink` 四个，共 22 个子任务。

再看 Slot：开启 slot sharing（默认）时，一个 slot 能放下「每个算子各一个子任务」，所以**需要的 slot 数 = 最大并行度 = 12**。按一个 TM 配 4 个 slot 算，3 个 TM 就够了。

关掉 sharing 呢？6 + 12 + 4 = 22 个 slot，需要 6 个 TM——资源翻一倍，换来的只是算子之间的物理隔离。除非某个算子有明确的隔离诉求（比如它会吃掉整台机器的内存），否则这笔钱不值得花。

## 深化：并行度决定并发，Slot 决定容量，算子链决定打包

- JM 负责协调，TM 负责干活；JM 高可用是生产必选项。
- 四层图是理解「写的代码怎么变成分布式任务」的主线。
- 默认开启 slot sharing，所需 Slot 数约等于最大并行度。

> [!TIP] 并行度不是 Slot 数
> 并行度是算子级别的并发度，Slot 是 TM 的资源槽；二者通过 slot sharing 关联但不相等。

## 进阶：JM 挂掉之后，那几十秒都花在哪

「JM 高可用是生产必选项」这句话，看过恢复时间的分解才有体感：

<figure class="fig">
<svg viewBox="0 0 760 250" class="dg" role="img" aria-label="图 3：JobManager 故障恢复的时间线与各段耗时">
<text class="th" x="380" y="26" text-anchor="middle">JM 挂掉之后，时间都花在哪</text>
<line class="l" x1="50" y1="130" x2="710" y2="130" marker-end="url(#arr)"/>
<line class="ld" x1="70" y1="122" x2="70" y2="138"/>
<line class="ld" x1="190" y1="122" x2="190" y2="138"/>
<line class="ld" x1="310" y1="122" x2="310" y2="138"/>
<line class="ld" x1="430" y1="122" x2="430" y2="138"/>
<line class="ld" x1="550" y1="122" x2="550" y2="138"/>
<line class="ld" x1="670" y1="122" x2="670" y2="138"/>
<text class="ts" x="70" y="100" text-anchor="middle">JM 挂掉</text>
<text class="ts" x="190" y="100" text-anchor="middle">心跳超时</text>
<text class="ts" x="310" y="100" text-anchor="middle">选出新 JM</text>
<text class="ts" x="430" y="100" text-anchor="middle">申请 Slot</text>
<text class="ts" x="550" y="100" text-anchor="middle">状态下载完</text>
<text class="ts" x="670" y="100" text-anchor="middle">追上积压</text>
<text class="ts" x="70" y="156" text-anchor="middle">0s</text>
<text class="ts" x="190" y="156" text-anchor="middle">50s</text>
<text class="ts" x="310" y="156" text-anchor="middle">52s</text>
<text class="ts" x="430" y="156" text-anchor="middle">57s</text>
<text class="ts" x="550" y="156" text-anchor="middle">87s</text>
<text class="ts" x="670" y="156" text-anchor="middle">视积压而定</text>
<text class="ta" x="130" y="180" text-anchor="middle">这 50 秒只是在等心跳超时</text>
<rect class="bg" x="40" y="196" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="214" text-anchor="middle" dominant-baseline="middle">默认心跳超时 50 秒，是整个恢复过程里最大的一段，而它只是在等发现</text>
<text class="ts" x="380" y="234" text-anchor="middle" dominant-baseline="middle">调小能更快发现，但太小会在 GC 或网络抖动时误判，把好好的 TM 踢掉</text>
</svg>
<figcaption>图 3：恢复时间的大头不是重启，是发现故障和追回积压</figcaption>
</figure>

最反直觉的是第一段：**故障发生到被发现，默认要等 50 秒**（`heartbeat.timeout` 默认 50000 毫秒）。这段时间里作业其实已经不工作了，但谁都不知道。真正的选主和重新调度加起来反而只有几秒。

第二大段是状态下载。状态越大这一段越长；RocksDB 增量 Checkpoint 能减少上传量，但恢复时仍要把需要的 SST 文件拉到本地。

最后一段最容易被低估：**追积压**。作业停了 90 秒，上游就堆了 90 秒的数据，恢复后要用高于正常流量的吞吐把它追回来。如果作业平时就跑在 80% 水位上，追积压会很慢甚至追不上——这才是「平时留出 30% 余量」的现实理由，而不是什么保守习惯。

所以缩短恢复时间有三个方向，优先级依次是：调小心跳超时（但别调到会把一次 Full GC 误判成宕机的程度）、控制状态大小、给作业留出追数据的吞吐余量。

## 常见坑

1. 把 JobManager 当单点部署，HA 未开启，JM 故障导致作业整体失败。
2. 盲目关闭 slot sharing，导致 Slot 需求暴增、资源严重浪费。
3. 误以为 Client 提交后必须保持连接，实际提交完成后可断开。

## 自测题

> [!QUESTION] Flink 中 JobManager 和 TaskManager 各负责什么？
> JM 负责调度、Checkpoint 协调与故障恢复；TM 负责执行子任务、管理 Slot 并在算子间交换数据。

> [!QUESTION] 从 API 到物理执行经过哪些图？
> StreamGraph → JobGraph（算子链合并）→ ExecutionGraph（并行化）→ 物理执行图。

> [!QUESTION] 为什么默认开启 slot sharing？
> 让不同算子的子任务共享 Slot，提高资源利用率；关闭时 Slot 需求等于所有算子并行度之和。

> [!QUESTION] 为什么说 JM 高可用是生产必选？
> JM 持有调度与 Checkpoint 协调状态，单点故障会导致作业失败；HA 可让备 JM 接管恢复。
