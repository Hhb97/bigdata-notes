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
<svg viewBox="0 0 760 240" class="dg" role="img" aria-label="图 1：微批处理与逐事件处理在延迟上的差别">
<text class="th" x="380" y="30" text-anchor="middle">微批攒一攒再算，逐条来一条算一条</text>
<text class="ts" x="40" y="82" dominant-baseline="middle">Spark 微批</text>
<rect class="b4" x="130" y="66" width="150" height="32" rx="7"/>
<text class="ts" x="205" y="82" text-anchor="middle" dominant-baseline="middle">攒 1 秒</text>
<line class="la" x1="280" y1="82" x2="305" y2="82" marker-end="url(#arr-a)"/>
<rect class="b4" x="305" y="66" width="150" height="32" rx="7"/>
<text class="ts" x="380" y="82" text-anchor="middle" dominant-baseline="middle">一次性算完</text>
<line class="la" x1="455" y1="82" x2="480" y2="82" marker-end="url(#arr-a)"/>
<rect class="b4" x="480" y="66" width="130" height="32" rx="7"/>
<text class="ts" x="545" y="82" text-anchor="middle" dominant-baseline="middle">输出</text>
<text class="ta" x="630" y="82" dominant-baseline="middle">延迟≈批间隔</text>
<text class="ts" x="40" y="142" dominant-baseline="middle">Flink 逐条</text>
<rect class="b2" x="130" y="126" width="150" height="32" rx="7"/>
<text class="ts" x="205" y="142" text-anchor="middle" dominant-baseline="middle">来一条</text>
<line class="la" x1="280" y1="142" x2="305" y2="142" marker-end="url(#arr-a)"/>
<rect class="b2" x="305" y="126" width="150" height="32" rx="7"/>
<text class="ts" x="380" y="142" text-anchor="middle" dominant-baseline="middle">立即处理</text>
<line class="la" x1="455" y1="142" x2="480" y2="142" marker-end="url(#arr-a)"/>
<rect class="b2" x="480" y="126" width="130" height="32" rx="7"/>
<text class="ts" x="545" y="142" text-anchor="middle" dominant-baseline="middle">立即输出</text>
<text class="ta" x="630" y="142" dominant-baseline="middle">延迟≈毫秒级</text>
<rect class="bg" x="40" y="176" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="194" text-anchor="middle" dominant-baseline="middle">微批的延迟下限就是批间隔，调小批间隔会让调度开销占比急升</text>
<text class="ts" x="380" y="214" text-anchor="middle" dominant-baseline="middle">所以「Spark 也能实时」没错，但秒级以下和精细事件时间是另一回事</text>
</svg>
<figcaption>图 1：延迟差的不是实现快慢，是模型本身的下限</figcaption>
</figure>

延迟上的差距不是"谁实现得更快"，而是模型本身的下限：微批必须先攒满一个批间隔才能开算，这个间隔就是延迟的地板。把间隔调到 100ms，调度和任务启动的固定开销占比会急剧上升，吞吐反而下降。

所以「Spark 也能做实时」这句话本身没错——秒级场景它完全够用；但秒级以下的延迟要求，以及需要精细事件时间和复杂状态的场景，微批模型会很吃力。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 2：按需求而非流行度做引擎选型">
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
<figcaption>图 2：按需求而非流行度做引擎选型</figcaption>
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

四个真实需求，判一遍：

| 需求 | 延迟要求 | 有没有状态 | 判给谁 | 为什么 |
| --- | --- | --- | --- | --- |
| 风控拦截 | 200 ms | 有，按用户累积 | **Flink** | 微批到不了这个延迟 |
| 每日 GMV 报表 | 次日出 | 无 | **Spark** | 批处理吞吐性价比高得多 |
| 实时大屏 | 5 秒 | 有，窗口聚合 | **Flink** | 延迟要求落在流处理区间 |
| 重算三个月历史 | 跑完就行 | 无 | **Spark** | 有界数据，批处理更省资源 |

判据只有两条：**延迟要求**和**有没有状态**。第一行和第三行都给了 Flink，不是因为它更先进，而是因为它们落在同一个区间；第二行和第四行给 Spark，也不是因为它更成熟，而是因为批处理在有界数据上单位成本更低。

定完引擎，第三步是定共存方式。实际项目里两者几乎总是并存，关键是**让它们共用一套存储和一套口径**：

- Flink 写 ODS 和 DWD，分钟级入湖，落在 Iceberg 表上。
- Spark 读同一批 DWD 表，跑 DWS 汇总、历史回补、数据修正。
- 两边读写的是同一张表，而不是「实时一套表、离线一套表」。

这一条做到了，才算没有把 Lambda 的老问题原样搬进湖仓。

## 深化：按延迟、状态与一致性选型，而非流行度

- Flink 的实时与状态能力是结构性优势；Spark 的批与生态成熟度是结构性优势。
- 微批与逐事件的差别在低延迟与事件时间精度上最明显。
- 迁移成本主要在思维模型，而不是 API。

> [!TIP] 流批一体不等于一个引擎包打天下
> 多数生产系统是 Flink + Spark 共存，共享存储与口径。

## 进阶：迁移成本在哪：不是 API

「从 Spark Streaming 迁到 Flink」这件事，大家本能地先估 API 改写的工作量，而这恰恰是最便宜的一块：

<figure class="fig">
<svg viewBox="0 0 760 316" class="dg" role="img" aria-label="图 3：Spark 到 Flink 迁移时各部分的可移植程度">
<text class="th" x="380" y="28" text-anchor="middle">迁移时真正贵的，不是 API</text>
<rect class="b2" x="40" y="58" width="180" height="30" rx="7"/>
<text class="ts" x="130" y="73" text-anchor="middle" dominant-baseline="middle">业务逻辑与 UDF</text>
<text class="ta" x="240" y="78">大体可移植，改的是算子名</text>
<rect class="b3" x="40" y="96" width="180" height="30" rx="7"/>
<text class="ts" x="130" y="111" text-anchor="middle" dominant-baseline="middle">SQL</text>
<text class="ta" x="240" y="116">语法接近，时间函数与窗口要逐条核</text>
<rect class="b4" x="40" y="134" width="180" height="30" rx="7"/>
<text class="ts" x="130" y="149" text-anchor="middle" dominant-baseline="middle">时间语义</text>
<text class="ta" x="240" y="154">事件时间、水位、迟到策略整体重设计</text>
<rect class="b4" x="40" y="172" width="180" height="30" rx="7"/>
<text class="ts" x="130" y="187" text-anchor="middle" dominant-baseline="middle">状态</text>
<text class="ta" x="240" y="192">迁不过去，只能从历史数据重跑一遍</text>
<rect class="b4" x="40" y="210" width="180" height="30" rx="7"/>
<text class="ts" x="130" y="225" text-anchor="middle" dominant-baseline="middle">快照</text>
<text class="ta" x="240" y="230">两边的快照格式跨引擎完全不兼容</text>
<text class="ta" x="380" y="256" text-anchor="middle">前两项是工作量，后三项是必须重新来过</text>
<rect class="bg" x="40" y="264" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="282" text-anchor="middle" dominant-baseline="middle">状态迁不过去，意味着切换当天要留出重跑历史的时间窗</text>
<text class="ts" x="380" y="302" text-anchor="middle" dominant-baseline="middle">更现实的做法是两边并行跑一段，对完数再切流量</text>
</svg>
<figcaption>图 3：先估 API 改写量，恰恰是把最便宜的一块当成了全部</figcaption>
</figure>

**可移植的部分。** 业务逻辑、UDF、绝大多数转换算子，概念一一对应，改的主要是算子名和包名。SQL 层面语法也接近，但时间函数、窗口语法的写法要逐条核对。

**必须重新设计的部分。** 时间语义是最大的一块：Spark Streaming 以处理时间和微批为主，Flink 的事件时间加 Watermark 是另一套世界观。原来「按批次边界算窗口」的逻辑，在 Flink 里要重新表达成事件时间窗口加迟到策略——这不是翻译，是重写。

**根本迁不过去的部分。** 状态和快照。两边的快照格式是完全不同的东西，不存在转换工具。这意味着切换当天，**有状态作业的历史累积值必须从数据源重跑一遍**。一个累积了半年状态的作业，光这件事本身就是一个需要单独排期的项目。

所以更现实的迁移路径不是「某天切过去」，而是：

1. 新作业直接用新引擎写，旧的不动。
2. 旧作业里真正值得迁的，两边并行跑一段时间，对完数再切流量。
3. 对不上数的时候，差异几乎总是出在时间语义上——先查两边的窗口边界各自是怎么定的。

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
