---
level: 基础
tags: [流处理, 批处理, Lambda, 架构演进]
summary: 从批处理到流处理：为什么需要 Flink，Lambda 架构的痛点与流批一体的演进
---

# 从批处理到流处理：为什么需要 Flink

> [!ABSTRACT] 一句话版本
> - 批处理按「一批数据算完」工作，延迟天然是分钟级；流处理按「每条数据到来就算」工作，延迟可到毫秒级。
> - Lambda 架构用两套系统分别算实时与离线，代价是双份开发与口径容易不一致。
> - Flink 的价值：用一套引擎同时表达流与批，让「不是一个数」的问题从根上缓解。

## 一、批处理时代与它的边界

早期大数据以 Hadoop MapReduce 为代表：把数据切成分片，_map_ 再 _reduce_，算完一批再启动下一批。这种模型吞吐高、成本低，但**延迟以分钟甚至小时计**。当业务要求「用户刚下单就能看到风控结果」时，批处理无能为力。

微批（micro-batch，如 Spark Streaming）把流切成小批来降低延迟，但延迟下限受批间隔约束，且每个批仍有调度开销。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：从批到流再到流批一体的演进">
<rect class="b1" x="20" y="55" width="150" height="42" rx="9"/>
<rect class="b2" x="200" y="55" width="150" height="42" rx="9"/>
<rect class="b3" x="380" y="55" width="150" height="42" rx="9"/>
<rect class="b5" x="560" y="55" width="170" height="42" rx="9"/>
<line class="l" x1="170" y1="76" x2="200" y2="76" marker-end="url(#arr)"/>
<line class="l" x1="350" y1="76" x2="380" y2="76" marker-end="url(#arr)"/>
<line class="l" x1="530" y1="76" x2="560" y2="76" marker-end="url(#arr)"/>
<text class="ts" x="95" y="67" text-anchor="middle" dominant-baseline="middle">批处理</text>
<text class="ts" x="95" y="86" text-anchor="middle" dominant-baseline="middle">MapReduce / Hive</text>
<text class="ts" x="275" y="67" text-anchor="middle" dominant-baseline="middle">微批</text>
<text class="ts" x="275" y="86" text-anchor="middle" dominant-baseline="middle">Spark Streaming</text>
<text class="ts" x="455" y="67" text-anchor="middle" dominant-baseline="middle">流处理</text>
<text class="ts" x="455" y="86" text-anchor="middle" dominant-baseline="middle">Flink</text>
<text class="ts" x="645" y="67" text-anchor="middle" dominant-baseline="middle">流批一体</text>
<text class="ts" x="645" y="86" text-anchor="middle" dominant-baseline="middle">一套引擎/一套语义</text>
<rect class="bg" x="20" y="178" width="720" height="24" rx="7"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">延迟不断降低，代码从两套趋向一套</text>
</svg>
<figcaption>图 1：从批到流再到流批一体的演进</figcaption>
</figure>

## 二、Lambda 架构与它的痛点

为了同时满足低延迟与准确性，Kappa 之前流行 **Lambda 架构**：

- **速度层**：流式计算（如 Storm/Flink）给出近似结果，追求快。
- **批次层**：离线计算（如 Spark/Hive）给出精确结果，追求准。
- **服务层**：合并两层结果对外提供查询。

痛点非常明确：**同样的业务逻辑要写两遍**（流一遍批一遍），两套代码的口径、Bug、升级节奏都不同，线上经常出现「实时大屏和离线报表不是一个数」。这正是流批一体要解决的问题。

<figure class="fig">
<svg viewBox="0 0 760 270" class="dg" role="img" aria-label="图 2：Lambda 的双链路与 Kappa 的单链路对比">
<text class="th" x="380" y="30" text-anchor="middle">Lambda 两套代码，Kappa 一套</text>
<text class="ts" x="40" y="82" dominant-baseline="middle">Lambda</text>
<rect class="b1" x="110" y="66" width="120" height="32" rx="7"/>
<text class="ts" x="170" y="82" text-anchor="middle" dominant-baseline="middle">数据源</text>
<line class="la" x1="230" y1="76" x2="260" y2="68" marker-end="url(#arr-a)"/>
<rect class="b2" x="260" y="52" width="160" height="32" rx="7"/>
<text class="ts" x="340" y="68" text-anchor="middle" dominant-baseline="middle">速度层（流）</text>
<line class="la" x1="230" y1="88" x2="260" y2="104" marker-end="url(#arr-a)"/>
<rect class="b3" x="260" y="88" width="160" height="32" rx="7"/>
<text class="ts" x="340" y="104" text-anchor="middle" dominant-baseline="middle">批次层（批）</text>
<line class="la" x1="420" y1="68" x2="460" y2="78" marker-end="url(#arr-a)"/>
<line class="la" x1="420" y1="104" x2="460" y2="90" marker-end="url(#arr-a)"/>
<rect class="b5" x="460" y="66" width="150" height="32" rx="7"/>
<text class="ts" x="535" y="82" text-anchor="middle" dominant-baseline="middle">服务层合并</text>
<text class="ts" x="630" y="82" dominant-baseline="middle">同一逻辑写两遍</text>
<line class="ld" x1="40" y1="134" x2="720" y2="134"/>
<text class="ts" x="40" y="180" dominant-baseline="middle">Kappa</text>
<rect class="b1" x="110" y="164" width="120" height="32" rx="7"/>
<text class="ts" x="170" y="180" text-anchor="middle" dominant-baseline="middle">数据源</text>
<line class="la" x1="230" y1="180" x2="260" y2="180" marker-end="url(#arr-a)"/>
<rect class="b2" x="260" y="164" width="200" height="32" rx="7"/>
<text class="ts" x="360" y="180" text-anchor="middle" dominant-baseline="middle">一套流处理（可重放）</text>
<line class="la" x1="460" y1="180" x2="490" y2="180" marker-end="url(#arr-a)"/>
<rect class="b5" x="490" y="164" width="150" height="32" rx="7"/>
<text class="ts" x="565" y="180" text-anchor="middle" dominant-baseline="middle">统一结果</text>
<text class="ts" x="655" y="180" dominant-baseline="middle">一份逻辑</text>
<text class="ts" x="380" y="212" text-anchor="middle">历史数据靠从 Kafka / 湖表重放，走同一套代码</text>
<rect class="bg" x="40" y="226" width="680" height="42" rx="9"/>
<text class="ts" x="380" y="242" text-anchor="middle" dominant-baseline="middle">Lambda 的痛点不是慢，是「实时大屏和离线报表对不上数」</text>
<text class="ts" x="380" y="260" text-anchor="middle" dominant-baseline="middle">两套代码的口径、Bug 和升级节奏都会慢慢分叉</text>
</svg>
<figcaption>图 2：少掉的那条链路，省的不是机器，是对账的工夫</figcaption>
</figure>

Lambda 真正的成本不在多一套机器，而在**多一套需要持续对齐的逻辑**。两边的口径一开始可能一致，但只要有一次需求变更只改了其中一边，数字就开始分叉，而且往往是业务方先发现。

Kappa 的思路是去掉批次层：历史数据靠从 Kafka 或湖表**重放**，走的是和实时完全相同的那套代码。前提是数据源可回放、作业可重放到任意位点——这也是 Kafka 的 `retention.ms` 和湖表的时间旅行能力在架构上的意义。

## 三、为什么是 Flink

Flink 把数据看成**无界流**（实时）与**有界流**（批），用同一套运行时处理。关键能力：

- **真正的逐事件处理**：不是微批，延迟可到毫秒级。
- **事件时间与 Watermark**：按数据发生时间而非处理时间计算，能正确处理乱序与迟到。
- **有状态计算 + 一致性快照**：Checkpoint 让「算到一半挂了」可以精确恢复，且对外部系统做到 Exactly-Once。
- **成熟 SQL 层**：Flink SQL 让大部分需求不必写 Java/Scala 代码。

> [!NOTE] Kappa 架构
> 用一套流处理系统同时承担实时与回放（从消息队列重放历史）的角色，去掉批次层。Flink + Kafka + 数据湖是 Kappa 的现代实现基础。

## 例子：先问延迟，再问一致性，最后问成本

Lambda 的口径分叉不是一次性发生的，它是这样慢慢长出来的：

| 时间 | 发生了什么 | 两套结果的差距 |
| --- | --- | --- |
| 第 1 周 | 流、批两套代码同时上线，口径一致 | 0 |
| 第 5 周 | 业务要求「退款单不计入 GMV」，只改了批那边 | 实时偏高 |
| 第 9 周 | 有人发现实时偏高，在流那边补上同样的过滤 | 回到 0 |
| 第 14 周 | 批那边的过滤条件又加了「测试账号」 | 实时再次偏高 |
| 第 20 周 | 业务方不再相信实时大屏，只看离线报表 | 实时链路事实上废弃 |

关键不在于某一次改漏了，而在于**每一次需求变更都是一次「要记得改两遍」的考验**，而人总会漏。二十次变更里漏一次，就足够让信任崩掉；而信任一旦崩掉，实时链路就算修好了也没人看。

换成 Kappa 之后，这一列「两套结果的差距」从表里消失了——不是因为代码写得更对，而是因为**只有一份代码可以改**。

## 深化：延迟与一致性，推动架构从 Lambda 走向 Kappa

- Lambda 的双份代码是维护噩梦，根因是没有一套引擎能同时做好流与批。
- Flink 的事件时间语义让「按业务时间算」成为可能，而不必按机器处理时间妥协。
- Checkpoint 是流处理可靠性的基石，没有它就无法谈及生产级 Exactly-Once。

> [!TIP] 微批不等于流处理
> 微批仍以批为单位调度，延迟下限受批间隔限制；真正的流处理逐事件触发，语义也不同。

## 进阶：重放一次历史，到底能重放多远

Kappa 的全部赌注压在「历史可以重放」上。能重放多远，不取决于你想重放多远，而取决于链路上**保留期最短的那一段**：

<figure class="fig">
<svg viewBox="0 0 760 250" class="dg" role="img" aria-label="图 3：可重放窗口取决于链路上保留期最短的一段">
<text class="th" x="380" y="26" text-anchor="middle">能重放多远，取决于最短的那一段</text>
<text class="ts" x="170" y="48" text-anchor="middle">30 天前</text>
<text class="ts" x="700" y="48" text-anchor="middle">今天</text>
<rect class="b1" x="576" y="60" width="124" height="28" rx="7"/>
<text class="ts" x="24" y="74" dominant-baseline="middle">Kafka 保留 7 天</text>
<text class="ts" x="638" y="74" text-anchor="middle" dominant-baseline="middle">7 天</text>
<rect class="b3" x="453" y="96" width="247" height="28" rx="7"/>
<text class="ts" x="24" y="110" dominant-baseline="middle">湖表快照保留 14 天</text>
<text class="ts" x="520" y="110" text-anchor="middle" dominant-baseline="middle">14 天</text>
<rect class="b5" x="170" y="132" width="530" height="28" rx="7"/>
<text class="ts" x="24" y="146" dominant-baseline="middle">业务要求重算 30 天</text>
<text class="ts" x="330" y="146" text-anchor="middle" dominant-baseline="middle">30 天</text>
<line class="ld" x1="576" y1="54" x2="576" y2="172"/>
<text class="ta" x="576" y="188" text-anchor="middle">可重放上限 = 7 天</text>
<rect class="bg" x="40" y="200" width="680" height="44" rx="9"/>
<text class="ts" x="380" y="218" text-anchor="middle" dominant-baseline="middle">三者取最小，就是这套架构真正的能力边界</text>
<text class="ts" x="380" y="238" text-anchor="middle" dominant-baseline="middle">最怕的是到了需要重算的那一刻，才发现队列只留了 7 天</text>
</svg>
<figcaption>图 3：重放窗口是三段保留期的交集，不是你想要的那一段</figcaption>
</figure>

一个很常见的翻车现场：业务要求重算最近 30 天，湖表快照留了 14 天，看起来够一半；但 Kafka 的 `retention.ms` 只配了 7 天，于是实际能重放的只有 7 天。更糟的是，这件事往往在真正需要重算的那一刻才被发现。

重放还有时间成本。假设 7 天的数据是 42 亿条，重放作业单并行度吞吐 5 万条/秒，用 16 个并行度：

```text
42 亿 / (5 万/秒 × 16) ≈ 5250 秒 ≈ 1.5 小时
```

这 1.5 小时里，下游拿到的是「正在被重算」的中间结果。所以生产上的重放通常先写到一张影子表，算完再整体切换，而不是直接覆盖线上表。

> [!TIP] 上 Kappa 之前先量一次保留期
> 把三个数字写下来：Kafka retention、湖表快照保留期、业务要求的重算窗口。三者取最小，就是这套架构真正的能力边界——不是 PPT 上写的那个。

## 常见坑

1. 不要为了「架构先进」盲目上 Kappa：历史数据回放需要消息队列保留足够长的周期，成本高。
2. Lambda 并未完全消亡：某些对历史精确性要求极高的场景仍保留离线校正层。
3. 事件时间是业务语义，处理时间是机器时间，把两者混用会导致数据口径错误。

## 自测题

> [!QUESTION] Lambda 架构的主要痛点是什么？
> 流批两套代码导致开发与维护成本翻倍，且实时与离线结果口径容易不一致。

> [!QUESTION] Flink 为什么说支持真正的流处理？
> 它逐事件处理而非微批，延迟可到毫秒级，并具备事件时间、Watermark 与有状态一致性快照能力。

> [!QUESTION] 事件时间和处理时间有什么区别？
> 事件时间是数据实际发生的时间（来自数据本身），处理时间是机器处理它的时间。业务统计通常应按事件时间。

> [!QUESTION] Kappa 架构成立的前提是什么？
> 消息队列能保留足够长的历史并支持回放，使一套流处理系统既能处理实时数据又能重算历史。
