---
level: 进阶
tags: [Kafka, 日志, 分区, 消费语义]
summary: Kafka 核心机制：日志模型、分区与消费位点、幂等与事务
---

# Kafka：日志、分区与消费语义

> [!ABSTRACT] 一句话版本
> - Kafka 是分布式提交日志：append-only、按分区有序、可重放。
> - 分区是并发与扩展的基本单位，也是 Flink Source 并行度的上限来源。
> - 消费语义由位点提交方式决定；事务与幂等生产者支撑 Exactly-Once 链路。

## 一、日志与分区模型

| 概念 | 作用 |
| --- | --- |
| Topic | 一类消息的逻辑分类 |
| Partition | 并发与有序的最小单位 |
| Offset | 分区内消息的唯一位置 |
| Consumer Group | 一组消费者共同消费一个 Topic |

**分区内有序、分区间无序**：需要全局有序时只能单分区，代价是吞吐受限。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：Kafka 日志模型与 Flink 消费">
<rect class="b1" x="20" y="60" width="170" height="44" rx="9"/>
<rect class="b2" x="215" y="60" width="170" height="44" rx="9"/>
<rect class="b3" x="410" y="60" width="170" height="44" rx="9"/>
<rect class="b5" x="605" y="60" width="135" height="44" rx="9"/>
<line class="l" x1="190" y1="82" x2="215" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="385" y1="82" x2="410" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="580" y1="82" x2="605" y2="82" marker-end="url(#arr)"/>
<text class="ts" x="105" y="73" text-anchor="middle" dominant-baseline="middle">Producer</text>
<text class="ts" x="105" y="92" text-anchor="middle" dominant-baseline="middle">分区写入</text>
<text class="ts" x="300" y="73" text-anchor="middle" dominant-baseline="middle">Broker 日志</text>
<text class="ts" x="300" y="92" text-anchor="middle" dominant-baseline="middle">append-only</text>
<text class="ts" x="495" y="73" text-anchor="middle" dominant-baseline="middle">Consumer</text>
<text class="ts" x="495" y="92" text-anchor="middle" dominant-baseline="middle">按位点读取</text>
<text class="ts" x="672" y="73" text-anchor="middle" dominant-baseline="middle">Flink</text>
<text class="ts" x="672" y="92" text-anchor="middle" dominant-baseline="middle">位点入状态</text>
<rect class="bg" x="20" y="178" width="720" height="24" rx="7"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">分区数决定 Flink Source 的并行度上限</text>
</svg>
<figcaption>图 1：Kafka 日志模型与 Flink 消费</figcaption>
</figure>

## 二、消费语义

- **At-Most-Once**：先处理再提交位点，崩溃可能丢数据。
- **At-Least-Once**：先处理再提交，崩溃可能重复。
- **Exactly-Once**：幂等生产者 + 事务 + 消费者位点与处理结果在同一个事务中提交。

Flink 的 Kafka Connector 把位点作为算子状态纳入 Checkpoint，实现端到端一致性。

## 三、关键运维参数

- `retention.ms`：保留时长决定可回放的历史窗口，直接影响 Kappa 架构可行性。
- 分区数：决定最大消费并行度，也影响 broker 负载与文件句柄数。
- `acks=all` + `min.insync.replicas`：不丢数据的前提，但增加写入延迟。

## 例子：分区定并发，位点定语义，保留期定回放能力

这三点构成 Kafka 在大数据栈中的核心设计约束。

## 深化：分区内有序、位点可重放、事务支持一致性

- 要全局有序就得单分区，吞吐与有序必须权衡。
- 位点纳入 Flink Checkpoint 是端到端一致性的关键。
- 保留时长决定 Kappa 架构能否回放足够长的历史。

> [!TIP] 消费组不是广播
> 同一消费组内分区被独占；多个组才会各自收到全量消息。

## 常见坑

1. 把 Source 并行度设为远大于分区数，实例空闲。
2. 使用 acks=1 却声称不丢数据。
3. retention 设得极短，作业失败后无法回放修复。

## 自测题

> [!QUESTION] Kafka 为什么分区内有序、分区间无序？
> 每个分区是独立 append-only 日志，保证分区内 offset 顺序；跨分区无全局顺序，需要全局有序只能单分区。

> [!QUESTION] Flink 如何做到消费 Kafka 的 Exactly-Once？
> 把消费位点作为算子状态纳入 Checkpoint，配合幂等生产者与事务写入，实现端到端一致。

> [!QUESTION] 分区数为什么重要？
> 它决定最大消费并行度与吞吐上限，也影响 broker 元数据与文件句柄开销。

> [!QUESTION] retention.ms 与 Kappa 架构有什么关系？
> 它决定消息可回放的历史窗口；要让流处理重算历史，分区必须保留足够长的时间。
