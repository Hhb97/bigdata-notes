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

## 三、Slot 共享与资源计算

一个 TM 的 slot 数代表它能并行执行的子任务槽位。开启 slot sharing（默认）后，不同算子的子任务可以共享同一个 slot，使集群资源利用率更高。

资源估算的经验公式：**所需 Slot 数 ≈ 作业最大并行度**（在 slot sharing 开启时）。关闭 sharing 时，Slot 需求等于所有算子并行度之和，会急剧膨胀，只适用于隔离要求极高的场景。

## 例子：图演化与 Slot 共享是理解架构的两把钥匙

前者解释代码如何变成分布式任务，后者解释并发与资源如何对应。

## 深化：并行度决定并发，Slot 决定容量，算子链决定打包

- JM 负责协调，TM 负责干活；JM 高可用是生产必选项。
- 四层图是理解「写的代码怎么变成分布式任务」的主线。
- 默认开启 slot sharing，所需 Slot 数约等于最大并行度。

> [!TIP] 并行度不是 Slot 数
> 并行度是算子级别的并发度，Slot 是 TM 的资源槽；二者通过 slot sharing 关联但不相等。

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
