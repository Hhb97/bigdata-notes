---
level: 深入
tags: [Flink, 状态, StateBackend, RocksDB]
summary: Flink 状态管理：Keyed State 类型、状态后端对比与状态 TTL
---

# 状态管理：Keyed State 与状态后端

> [!ABSTRACT] 一句话版本
> - 有状态计算是流处理区别于无状态转换的核心；窗口聚合、去重、关联都依赖状态。
> - Keyed State 按 key 隔离，只能用于 keyBy 之后的流；算子状态作用范围是整个算子实例。
> - 状态后端决定状态存哪里、多快、能存多大，是性能与恢复速度的关键权衡。

## 一、状态分类

| 类型 | 作用范围 | 典型用途 |
| --- | --- | --- |
| Keyed State | 每个 key 独立 | 窗口聚合、去重、每用户状态 |
| Operator State | 每个算子子任务 | Kafka consumer offset、缓冲数据 |
| Broadcast State | 所有并行实例共享 | 规则/维表广播 |

Keyed State 的常见数据结构：`ValueState`、`ListState`、`MapState`、`ReducingState`、`AggregatingState`。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：状态从访问到持久化的链路">
<rect class="b1" x="20" y="60" width="160" height="44" rx="9"/>
<rect class="b2" x="205" y="60" width="160" height="44" rx="9"/>
<rect class="b3" x="390" y="60" width="160" height="44" rx="9"/>
<rect class="b5" x="575" y="60" width="165" height="44" rx="9"/>
<line class="l" x1="180" y1="82" x2="205" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="365" y1="82" x2="390" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="550" y1="82" x2="575" y2="82" marker-end="url(#arr)"/>
<text class="ts" x="100" y="73" text-anchor="middle" dominant-baseline="middle">Keyed Stream</text>
<text class="ts" x="100" y="92" text-anchor="middle" dominant-baseline="middle">keyBy 之后</text>
<text class="ts" x="285" y="73" text-anchor="middle" dominant-baseline="middle">状态访问</text>
<text class="ts" x="285" y="92" text-anchor="middle" dominant-baseline="middle">Value/List/Map</text>
<text class="ts" x="470" y="73" text-anchor="middle" dominant-baseline="middle">状态后端</text>
<text class="ts" x="470" y="92" text-anchor="middle" dominant-baseline="middle">HashMap/RocksDB</text>
<text class="ts" x="657" y="73" text-anchor="middle" dominant-baseline="middle">Checkpoint</text>
<text class="ts" x="657" y="92" text-anchor="middle" dominant-baseline="middle">持久化快照</text>
<rect class="bg" x="20" y="178" width="720" height="24" rx="7"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">状态后端决定存放位置，Checkpoint 决定如何持久化</text>
</svg>
<figcaption>图 1：状态从访问到持久化的链路</figcaption>
</figure>

## 二、三种状态后端对比

| 后端 | 状态存放 | 访问速度 | 状态大小 | Checkpoint 速度 |
| --- | --- | --- | --- | --- |
| HashMap | TaskManager 堆内存 | 最快 | 受内存限制 | 快（同步快照） |
| RocksDB | 本地 RocksDB（堆外） | 较慢 | 可很大 | 支持增量快照 |
| EmbeddedRocksDB（新版本） | 本地 DB | 中等 | 大 | 增量 Checkpoint |

> [!TIP] 选择线索
> 状态小、追求低延迟 → HashMap；状态大（GB~TB）、可接受稍高访问延迟 → RocksDB。Flink 1.15+ 默认使用 EmbeddedRocksDB。

<figure class="fig">
<svg viewBox="0 0 760 250" class="dg" role="img" aria-label="图 2：HashMap 与 RocksDB 两种状态后端的存放位置对比">
<text class="th" x="380" y="30" text-anchor="middle">状态放哪：堆内对象 vs 堆外本地 DB</text>
<rect class="bg" x="40" y="56" width="330" height="140" rx="10"/>
<text class="th" x="205" y="78" text-anchor="middle">HashMap</text>
<rect class="b1" x="60" y="92" width="290" height="34" rx="7"/>
<text class="ts" x="205" y="109" text-anchor="middle" dominant-baseline="middle">TaskManager JVM 堆内存</text>
<rect class="b2" x="60" y="134" width="290" height="34" rx="7"/>
<text class="ts" x="205" y="151" text-anchor="middle" dominant-baseline="middle">Java 对象，直接读写</text>
<text class="ta" x="205" y="182" text-anchor="middle">快，但受堆大小限制</text>
<rect class="bg" x="390" y="56" width="330" height="140" rx="10"/>
<text class="th" x="555" y="78" text-anchor="middle">RocksDB</text>
<rect class="b3" x="410" y="92" width="290" height="34" rx="7"/>
<text class="ts" x="555" y="109" text-anchor="middle" dominant-baseline="middle">TM 本地磁盘（堆外）</text>
<rect class="b4" x="410" y="134" width="290" height="34" rx="7"/>
<text class="ts" x="555" y="151" text-anchor="middle" dominant-baseline="middle">序列化字节，需反序列化</text>
<text class="ta" x="555" y="182" text-anchor="middle">慢些，但能到 TB 级</text>
<rect class="bg" x="40" y="206" width="680" height="42" rx="9"/>
<text class="ts" x="380" y="222" text-anchor="middle" dominant-baseline="middle">RocksDB 支持增量 Checkpoint：只传本次新增的 SST 文件，大状态恢复快得多</text>
<text class="ts" x="380" y="240" text-anchor="middle" dominant-baseline="middle">常见误配：按堆内存给 RocksDB 作业配资源，忽略了它主要吃磁盘和堆外内存</text>
</svg>
<figcaption>图 2：选后端不是选"快慢"，是选状态能长到多大</figcaption>
</figure>

两者的根本差别是**状态以什么形式存在**：HashMap 里是活的 Java 对象，读写就是一次引用访问；RocksDB 里是序列化后的字节，每次读写都要经过序列化/反序列化和一次本地磁盘访问。

这也带来一个容易配错的地方：RocksDB 作业的状态**不占堆内存**，主要消耗的是本地磁盘和堆外内存。按堆大小来估算资源，往往会把 TM 堆配得过大、本地盘配得过小。

RocksDB 还支持**增量 Checkpoint**——只上传自上次快照以来新增的 SST 文件。状态到了几百 GB 时，这个差别决定了快照能不能在间隔内完成。

## 三、状态 TTL 与清理

无限增长的状态最终会撑爆存储。TTL（Time To Live）让状态在一段时间未访问后自动过期：

- 基于**处理时间**或**事件时间**计算过期。
- TTL 清理有额外开销，RocksDB 通过 compaction 过滤过期数据。
- 启用 TTL 后要确认「过期是否影响正确性」，例如按用户去重的窗口若状态过期会导致重复计数。

## 例子：先定状态类型，再定后端，最后定 TTL

这三步决定状态计算的正确性、性能与容量边界。

## 深化：Keyed State 按 key 隔离，状态后端决定性能与规模上限

- 先判断状态是每 key 还是每算子，再选择对应的状态类型。
- HashMap 快但受内存限制，RocksDB 容量大且支持增量快照。
- TTL 是内存保护手段，但可能影响业务正确性，需审慎评估。

> [!TIP] TTL 不是数据清理的万能药
> 过期删除会改变语义，去重、关联等场景必须先确认过期是否可接受。

## 常见坑

1. 在 keyBy 之前使用 Keyed State，导致运行时异常。
2. 状态无 TTL 且 key 基数持续增长，最终 OOM 或磁盘爆满。
3. 误以为 RocksDB 状态在堆内，按堆内存估算导致资源配置错误。

## 自测题

> [!QUESTION] Keyed State 和 Operator State 的区别是什么？
> Keyed State 按 key 隔离，仅用于 keyBy 后的流；Operator State 作用于整个算子子任务，常用于记录 Kafka offset。

> [!QUESTION] HashMap 与 RocksDB 状态后端如何取舍？
> HashMap 访问快、状态受内存限制；RocksDB 容量大、支持增量快照但访问较慢。状态大或需快速恢复时选 RocksDB。

> [!QUESTION] 什么是状态 TTL？有什么风险？
> 让长时间未访问的状态自动过期以控制容量；风险是过期可能破坏去重、关联等语义的正确性。

> [!QUESTION] Broadcast State 适合什么场景？
> 规则、维表等需要被所有并行实例共享的小数据，广播到每个算子实例用于本地关联。
