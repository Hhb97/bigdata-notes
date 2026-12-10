---
level: 进阶
tags: [Flink, Connector, CDC, Kafka]
summary: Connector 生态与 CDC 接入：Source/Sink 语义与实时入湖
---

# Connector 生态与 CDC 接入

> [!ABSTRACT] 一句话版本
> - Connector 是 Flink 与外部系统的桥梁，Source 决定输入语义，Sink 决定输出一致性。
> - CDC 把数据库的变更流捕获为事件，是实时数仓的事实标准入口。
> - 选择 Connector 时要确认它支持的时间语义、一致性级别与并发能力。

## 一、常见 Connector 分类

| 类型 | 代表 | 关键能力 |
| --- | --- | --- |
| 消息 | Kafka、Pulsar | 分区、重放、事务写入 |
| 数据库 | JDBC、MySQL CDC | 维表查询、变更捕获 |
| 文件/湖 | FileSystem、Iceberg、Hudi | 批量写出、ACID 表语义 |
| 缓存/检索 | Redis、Elasticsearch | 点查更新、搜索写入 |

> [!NOTE] Source 语义差异
> Kafka Source 可精确按 offset 恢复；CDC Source 需记录 binlog 位点并配合快照阶段，才能在恢复时不丢不改。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：CDC 驱动的实时入湖链路">
<rect class="b1" x="20" y="60" width="150" height="44" rx="9"/>
<rect class="b2" x="195" y="60" width="150" height="44" rx="9"/>
<rect class="b3" x="370" y="60" width="150" height="44" rx="9"/>
<rect class="b5" x="545" y="60" width="195" height="44" rx="9"/>
<line class="l" x1="170" y1="82" x2="195" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="345" y1="82" x2="370" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="520" y1="82" x2="545" y2="82" marker-end="url(#arr)"/>
<text class="ts" x="95" y="73" text-anchor="middle" dominant-baseline="middle">业务库</text>
<text class="ts" x="95" y="92" text-anchor="middle" dominant-baseline="middle">binlog</text>
<text class="ts" x="270" y="73" text-anchor="middle" dominant-baseline="middle">CDC Source</text>
<text class="ts" x="270" y="92" text-anchor="middle" dominant-baseline="middle">快照+增量</text>
<text class="ts" x="445" y="73" text-anchor="middle" dominant-baseline="middle">Flink 计算</text>
<text class="ts" x="445" y="92" text-anchor="middle" dominant-baseline="middle">清洗/关联</text>
<text class="ts" x="642" y="73" text-anchor="middle" dominant-baseline="middle">湖/OLAP</text>
<text class="ts" x="642" y="92" text-anchor="middle" dominant-baseline="middle">upsert 写入</text>
<rect class="bg" x="20" y="178" width="720" height="24" rx="7"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">快照与增量的无缝切换是 CDC 正确性的关键</text>
</svg>
<figcaption>图 1：CDC 驱动的实时入湖链路</figcaption>
</figure>

## 二、CDC 工作流程

Debezium/Flink CDC 读取数据库 binlog，把 INSERT/UPDATE/DELETE 转成变更事件流：

1. **快照阶段**：读取全量历史数据。
2. **增量阶段**：持续读 binlog 变更。
3. **一致性切换**：保证快照与增量之间不重不漏（依赖位点与锁机制）。

接入 Flink SQL 后可直接得到一张 changelog 动态表，配合 upsert Sink 构建实时数仓 ODS 层。

<figure class="fig">
<svg viewBox="0 0 760 240" class="dg" role="img" aria-label="图 2：CDC 的快照阶段与增量阶段及其切换点">
<text class="th" x="380" y="30" text-anchor="middle">CDC 两阶段：先快照，再追 binlog</text>
<rect class="bg" x="40" y="60" width="330" height="90" rx="10"/>
<text class="th" x="205" y="80" text-anchor="middle">① 快照阶段</text>
<rect class="b1" x="60" y="94" width="290" height="30" rx="7"/>
<text class="ts" x="205" y="109" text-anchor="middle" dominant-baseline="middle">SELECT 全表，读出历史数据</text>
<text class="ts" x="205" y="138" text-anchor="middle">记下起始 binlog 位点</text>
<line class="la" x1="370" y1="105" x2="400" y2="105" marker-end="url(#arr-a)"/>
<rect class="bg" x="400" y="60" width="320" height="90" rx="10"/>
<text class="th" x="560" y="80" text-anchor="middle">② 增量阶段</text>
<rect class="b3" x="420" y="94" width="280" height="30" rx="7"/>
<text class="ts" x="560" y="109" text-anchor="middle" dominant-baseline="middle">从位点持续读 binlog 变更</text>
<text class="ts" x="560" y="138" text-anchor="middle">+I / -U / +U / -D 事件流</text>
<text class="ta" x="385" y="170" text-anchor="middle">切换点：不重不漏全靠它</text>
<rect class="bg" x="40" y="186" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="204" text-anchor="middle" dominant-baseline="middle">快照期间的新变更必须被增量阶段补上，靠位点和锁机制保证</text>
<text class="ts" x="380" y="224" text-anchor="middle" dominant-baseline="middle">恢复时也要恢复位点——否则要么重跑全量快照，要么丢掉一段变更</text>
</svg>
<figcaption>图 2：难的不是两个阶段本身，是中间那个切换点</figcaption>
</figure>

两个阶段本身都不难，难的是中间那个**切换点**：快照读到一半时数据库又发生了新的变更，这些变更既不在快照里，又早于增量的起始位点，稍不注意就会丢。实现上要么先加锁拿到一致性位点，要么用 Flink CDC 的无锁算法按 chunk 切分并校验。

恢复时也要恢复位点。位点丢了只有两个结果：重跑一次全量快照（慢且压数据库），或者从当前位点开始（中间那段变更永久丢失）。

## 三、实践注意点

- 确认数据库开启 binlog 且格式（ROW）正确。
- CDC 快照阶段对源库有压力，需在低峰执行并控制并发。
- Schema 变更（加列/改类型）要评估对下游与状态兼容性的影响。

## 例子：先确认语义，再确认一致性，最后确认运维影响

这三点决定一个 Connector 能否在生产可靠使用。

## 深化：Source 定输入语义，Sink 定输出一致性，CDC 是实时入口

- 选 Connector 先看一致性级别与并发能力，再看易用性。
- CDC 的难点在快照与增量切换的不重不漏。
- Schema 变更会沿链路传导，需纳入变更管理。

> [!TIP] CDC 不是普通消息队列
> 它承载的是数据库变更语义（含主键、更新前后镜像），消费端必须按 changelog 处理。

## 常见坑

1. 未开 ROW 格式 binlog 导致 CDC 无法解析变更。
2. 业务高峰做全量快照，拖垮源库。
3. 把 changelog 写入 append-only 表，产生重复数据。

## 自测题

> [!QUESTION] 选择 Connector 时要确认哪些能力？
> 时间语义、一致性级别、并发能力、是否支持重放，以及与下游表格式的兼容性。

> [!QUESTION] CDC 为什么需要快照与增量切换？
> 全量快照读取历史，增量读 binlog；两者必须无缝衔接才能保证不重不漏。

> [!QUESTION] CDC 对源库有什么影响？
> 全量快照阶段有读压力，需在低峰执行并控制并发；同时要求 binlog 开启且为 ROW 格式。

> [!QUESTION] Schema 变更为什么需要特别管理？
> 变更会沿链路影响 Flink 状态兼容性与下游表结构，处理不当会导致恢复失败或数据错乱。
