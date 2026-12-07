---
level: 深入
tags: [Flink, 反压, 并行度, 性能调优]
summary: Flink 并行度、反压与性能调优：定位瓶颈的系统方法
---

# 并行度、反压与性能调优

> [!ABSTRACT] 一句话版本
> - 并行度决定算子并发能力；不是越大越好，受 Slot、下游吞吐与数据倾斜约束。
> - 反压是下游处理慢导致上游被阻塞的现象，本质是整个链路的最慢环节。
> - 调优前先定位瓶颈：看反压、繁忙度、GC、状态大小，再动手调参。

## 一、并行度设计

并行度受三层约束：

1. **集群层**：总 Slot 数决定上限。
2. **算子层**：Source 并行度受分区数限制（如 Kafka 分区数）。
3. **数据层**：keyBy 后的热点 key 会让部分子任务成为瓶颈，加并行度无效。

> [!TIP] Source 并行度
> Kafka Source 并行度通常不超过分区数，否则部分并行实例空闲。需要更高并发时先增加分区数。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：沿数据流逐段定位反压源头">
<rect class="b1" x="20" y="60" width="150" height="44" rx="9"/>
<rect class="b2" x="195" y="60" width="150" height="44" rx="9"/>
<rect class="b3" x="370" y="60" width="150" height="44" rx="9"/>
<rect class="b5" x="545" y="60" width="195" height="44" rx="9"/>
<line class="l" x1="170" y1="82" x2="195" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="345" y1="82" x2="370" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="520" y1="82" x2="545" y2="82" marker-end="url(#arr)"/>
<text class="ts" x="95" y="73" text-anchor="middle" dominant-baseline="middle">Source</text>
<text class="ts" x="95" y="92" text-anchor="middle" dominant-baseline="middle">看分区数</text>
<text class="ts" x="270" y="73" text-anchor="middle" dominant-baseline="middle">map/filter</text>
<text class="ts" x="270" y="92" text-anchor="middle" dominant-baseline="middle">看 CPU</text>
<text class="ts" x="445" y="73" text-anchor="middle" dominant-baseline="middle">keyBy 聚合</text>
<text class="ts" x="445" y="92" text-anchor="middle" dominant-baseline="middle">看倾斜</text>
<text class="ts" x="642" y="73" text-anchor="middle" dominant-baseline="middle">Sink</text>
<text class="ts" x="642" y="92" text-anchor="middle" dominant-baseline="middle">看下游写入</text>
<rect class="bg" x="20" y="178" width="720" height="24" rx="7"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">反压源头是最慢的算子，优化它比全局调参更有效</text>
</svg>
<figcaption>图 1：沿数据流逐段定位反压源头</figcaption>
</figure>

## 二、反压的定位与处理

反压（backpressure）表示下游无法及时消费，上游被阻塞。定位方法：

- Web UI 的 BackPressure 视图，看哪个算子处于 HIGH 忙。
- 观察各算子的 busyTimeMsPerSecond，找出最忙的子任务。
- 检查是否存在数据倾斜（某些子任务处理量远超其他）。

处理手段：提升瓶颈算子并行度、优化热点 key（加盐/两阶段聚合）、优化状态访问、扩容资源。

## 三、常见性能问题与对策

| 现象 | 可能原因 | 对策 |
| --- | --- | --- |
| Checkpoint 频繁超时 | 反压严重、状态过大 | 优化瓶颈、非对齐 Checkpoint、增量快照 |
| 延迟逐步升高 | 状态膨胀、GC 压力大 | TTL、RocksDB 调优、堆外内存 |
| 部分子任务特别慢 | 数据倾斜 | key 加盐、两阶段聚合 |
| 吞吐上不去 | Source 分区不足、串行段 | 增加分区、消除不必要的链断开 |

## 例子：沿数据流找最慢算子，优先处理倾斜与下游 IO

这是从现象到根因的可靠路径，避免无效调参。

## 深化：先找最慢环节，再调对应参数，别全局盲调

- 反压是现象，根因通常是某个算子慢或数据倾斜。
- 并行度受分区数与热点 key 限制，盲目加大会浪费资源。
- Checkpoint 超时往往是反压的连锁反应，先解决瓶颈。

> [!TIP] 反压不等于 CPU 高
> 反压也可能来自 IO 等待（写库慢、网络慢），此时 CPU 可能很低。

## 常见坑

1. 看到延迟高就全局加并行度，忽略热点 key 与下游瓶颈。
2. Source 并行度设得远超 Kafka 分区数，资源浪费。
3. Checkpoint 超时就调大 timeout，不解决根本反压。

## 自测题

> [!QUESTION] 反压的本质是什么？如何定位？
> 下游处理慢导致上游阻塞，根因是链路最慢环节。通过 BackPressure 视图与 busyTimeMsPerSecond 找到忙的算子，并检查数据倾斜。

> [!QUESTION] 为什么并行度不是越大越好？
> 受总 Slot、Source 分区数与热点 key 限制；超过分区数的并行实例空闲，热点 key 场景下加并行度无效。

> [!QUESTION] 数据倾斜有什么典型解法？
> 对热点 key 加盐打散后两阶段聚合，或单独的旁路处理热点数据。

> [!QUESTION] Checkpoint 频繁超时通常说明什么？
> 常说明反压严重或状态过大；应优先解决瓶颈算子、使用非对齐或增量 Checkpoint，而不是单纯增大超时。
