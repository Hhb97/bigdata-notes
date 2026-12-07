---
level: 深入
tags: [Flink, Spark, 选型, 对比]
summary: Flink 与 Spark 的对比与选型：时间语义、延迟、状态与生态
---

# Flink 与 Spark 的对比与选型

> [!ABSTRACT] 一句话版本
> - Spark 以批处理见长，Structured Streaming 是微批；Flink 以真正的逐事件流处理见长。
> - 选择依据是延迟需求、状态复杂度与一致性要求，而不是流行度。
> - 两者常共存：Flink 做实时，Spark 做离线与迭代，共享湖表存储。

## 一、核心差异对比

| 维度 | Flink | Spark |
| --- | --- | --- |
| 处理模型 | 逐事件流处理 | 批为主，流是微批 |
| 延迟 | 毫秒级 | 秒级（受批间隔限制） |
| 时间语义 | 事件时间 + Watermark 一等公民 | 支持但模型较晚引入 |
| 状态管理 | 一等公民，多种后端 | 结构化流状态较简单 |
| 容错 | Barrier 快照，Exactly-Once | WAL + 位点，微批语义 |
| 迭代计算 | 非强项 | 强（MLlib、图计算） |
| SQL 生态 | Flink SQL | Spark SQL（更成熟） |

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：按需求而非流行度做引擎选型">
<rect class="b1" x="20" y="60" width="190" height="46" rx="9"/>
<rect class="b2" x="235" y="60" width="190" height="46" rx="9"/>
<rect class="b3" x="450" y="60" width="190" height="46" rx="9"/>
<rect class="b5" x="665" y="60" width="80" height="46" rx="9"/>
<line class="l" x1="210" y1="83" x2="235" y2="83" marker-end="url(#arr)"/>
<line class="l" x1="425" y1="83" x2="450" y2="83" marker-end="url(#arr)"/>
<line class="l" x1="640" y1="83" x2="665" y2="83" marker-end="url(#arr)"/>
<text class="ts" x="115" y="74" text-anchor="middle" dominant-baseline="middle">延迟需求</text>
<text class="ts" x="115" y="93" text-anchor="middle" dominant-baseline="middle">毫秒 or 分钟？</text>
<text class="ts" x="330" y="74" text-anchor="middle" dominant-baseline="middle">状态复杂度</text>
<text class="ts" x="330" y="93" text-anchor="middle" dominant-baseline="middle">去重/CEP?</text>
<text class="ts" x="545" y="74" text-anchor="middle" dominant-baseline="middle">一致性</text>
<text class="ts" x="545" y="93" text-anchor="middle" dominant-baseline="middle">Exactly-Once?</text>
<text class="ts" x="705" y="74" text-anchor="middle" dominant-baseline="middle">选型</text>
<text class="ts" x="705" y="93" text-anchor="middle" dominant-baseline="middle">Flink/Spark</text>
<rect class="bg" x="20" y="178" width="720" height="24" rx="7"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">两者常共存，共享湖表存储与统一口径</text>
</svg>
<figcaption>图 1：按需求而非流行度做引擎选型</figcaption>
</figure>

## 二、什么时候选谁

- **选 Flink**：秒级以下延迟、复杂事件时间、复杂状态（去重/CEP）、实时数仓。
- **选 Spark**：大规模离线批处理、机器学习迭代、已有 Spark 生态与团队栈。
- **两者共存**：实时链路 Flink 写入湖表，离线链路 Spark 做重算与特征工程，对外统一查询。

> [!NOTE] 常见误区
> 「Spark Streaming 也能做实时」没错，但微批模型在超低延迟与精细事件时间处理上有上限；「Flink 能替掉 Spark」也不准确，迭代计算与生态成熟度仍有差异。

## 三、迁移成本

从 Spark 迁 Flink 的难点不是 API，而是思维：从「一批算完」转为「持续运行、状态常驻」。需要重新设计：

- 状态与 TTL、Checkpoint 配置。
- 时间语义与 Watermark。
- 下游 Sink 的一致性支持（upsert/事务）。

## 例子：先定需求，再定引擎，最后定共存方式

这是避免技术选型翻车的基本顺序。

## 深化：按延迟、状态与一致性选型，而非流行度

- Flink 的实时与状态能力是结构性优势；Spark 的批与生态成熟度是结构性优势。
- 微批与逐事件的差别在低延迟与事件时间精度上最明显。
- 迁移成本主要在思维模型，而不是 API。

> [!TIP] 流批一体不等于一个引擎包打天下
> 多数生产系统是 Flink + Spark 共存，共享存储与口径。

## 常见坑

1. 因为 Fink 流行就用它做离线迭代计算，效率反而下降。
2. 认为 Spark Streaming 与 Flink 只是 API 不同，忽略时间语义差异。
3. 迁移时只改 API，未重新设计状态与下游一致性。

## 自测题

> [!QUESTION] Flink 与 Spark 最核心的区别是什么？
> Flink 是真正的逐事件流处理、事件时间一等公民；Spark 以批为主、流是微批，延迟下限受批间隔约束。

> [!QUESTION] 什么场景优先选 Flink？
> 毫秒级延迟、复杂事件时间、复杂状态（去重/CEP）、实时数仓。

> [!QUESTION] 什么场景仍适合 Spark？
> 大规模离线批处理、机器学习迭代计算、已有 Spark 生态与团队栈。

> [!QUESTION] 从 Spark 迁 Flink 的主要难点是什么？
> 思维模型从「一批算完」变为「持续运行、状态常驻」，需重新设计状态、TTL、Checkpoint 与 Sink 一致性。
