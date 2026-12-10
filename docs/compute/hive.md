---
level: 进阶
tags: [Hive, 离线数仓, Metastore, 分区]
summary: Hive 与离线数仓：Metastore、分区分桶、执行引擎与治理
---

# Hive 与离线数仓

> [!ABSTRACT] 一句话版本
> - Hive 在 Hadoop 上提供 SQL 抽象，Metastore 是大数据生态的元数据中枢。
> - 分区与分桶是离线数仓性能优化的基础手段。
> - 现代 Hive 常以 Tez/Spark 为执行引擎，并与湖表格式共享 Metastore。

## 一、Hive 组件与执行流程

| 组件 | 职责 |
| --- | --- |
| Metastore | 表结构、分区、位置等元数据 |
| Driver | SQL 解析、编译、优化、执行调度 |
| 执行引擎 | MapReduce / Tez / Spark |

SQL → 解析 → 逻辑计划 → 物理计划 → 提交集群执行。Metastore 是 Hive 的核心，也是其他引擎共享表元数据的入口。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：Hive 查询执行链路">
<rect class="b1" x="20" y="60" width="150" height="44" rx="9"/>
<rect class="b2" x="195" y="60" width="150" height="44" rx="9"/>
<rect class="b3" x="370" y="60" width="150" height="44" rx="9"/>
<rect class="b5" x="545" y="60" width="185" height="44" rx="9"/>
<line class="l" x1="170" y1="82" x2="195" y2="82" marker-end="url(#arr)"/>
<line class="la" x1="345" y1="82" x2="370" y2="82" marker-end="url(#arr-a)"/>
<line class="l" x1="520" y1="82" x2="545" y2="82" marker-end="url(#arr)"/>
<text class="ts" x="95" y="73" text-anchor="middle" dominant-baseline="middle">SQL</text>
<text class="ts" x="95" y="92" text-anchor="middle" dominant-baseline="middle">查询请求</text>
<text class="ts" x="270" y="73" text-anchor="middle" dominant-baseline="middle">Driver</text>
<text class="ts" x="270" y="92" text-anchor="middle" dominant-baseline="middle">编译优化</text>
<text class="ts" x="445" y="73" text-anchor="middle" dominant-baseline="middle">Metastore</text>
<text class="ts" x="445" y="92" text-anchor="middle" dominant-baseline="middle">元数据</text>
<text class="ts" x="637" y="73" text-anchor="middle" dominant-baseline="middle">执行引擎</text>
<text class="ts" x="637" y="92" text-anchor="middle" dominant-baseline="middle">Tez/Spark</text>
<rect class="bg" x="20" y="178" width="720" height="24" rx="7"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">Metastore 是元数据中枢，被多引擎共享</text>
</svg>
<figcaption>图 1：Hive 查询执行链路</figcaption>
</figure>

## 二、分区与分桶

- **分区**：按日期等业务字段把数据分目录，查询时分区裁剪减少扫描。
- **分桶**：按 hash 把数据分成固定数量文件，适合 join 与采样优化。

> [!WARNING] 分区过细
> 按高基数字段（如 userId）分区会产生海量小目录与小文件，元数据与查询性能都会被拖垮。

<figure class="fig">
<svg viewBox="0 0 760 290" class="dg" role="img" aria-label="图 2：Hive 分区分目录、分桶在目录内分文件">
<text class="th" x="380" y="30" text-anchor="middle">分区是分目录，分桶是目录内分文件</text>
<rect class="b1" x="310" y="56" width="140" height="32" rx="7"/>
<text class="ts" x="380" y="72" text-anchor="middle" dominant-baseline="middle">表 orders</text>
<line class="la" x1="380" y1="88" x2="150" y2="116" marker-end="url(#arr-a)"/>
<line class="la" x1="380" y1="88" x2="380" y2="116" marker-end="url(#arr-a)"/>
<line class="la" x1="380" y1="88" x2="610" y2="116" marker-end="url(#arr-a)"/>
<rect class="b2" x="60" y="116" width="180" height="32" rx="7"/>
<text class="ts" x="150" y="132" text-anchor="middle" dominant-baseline="middle">dt=2024-01-01</text>
<rect class="b2" x="290" y="116" width="180" height="32" rx="7"/>
<text class="ts" x="380" y="132" text-anchor="middle" dominant-baseline="middle">dt=2024-01-02</text>
<rect class="b2" x="520" y="116" width="180" height="32" rx="7"/>
<text class="ts" x="610" y="132" text-anchor="middle" dominant-baseline="middle">dt=2024-01-03</text>
<text class="ts" x="380" y="164" text-anchor="middle">① 分区：按 dt 分目录，查询时裁剪掉无关目录</text>
<line class="la" x1="380" y1="148" x2="380" y2="176" marker-end="url(#arr-a)"/>
<rect class="b3" x="200" y="176" width="110" height="30" rx="7"/>
<text class="ts" x="255" y="191" text-anchor="middle" dominant-baseline="middle">bucket 0</text>
<rect class="b3" x="325" y="176" width="110" height="30" rx="7"/>
<text class="ts" x="380" y="191" text-anchor="middle" dominant-baseline="middle">bucket 1</text>
<rect class="b3" x="450" y="176" width="110" height="30" rx="7"/>
<text class="ts" x="505" y="191" text-anchor="middle" dominant-baseline="middle">bucket 2</text>
<text class="ts" x="380" y="222" text-anchor="middle">② 分桶：按 user_id 哈希分文件，join 和采样能少扫很多</text>
<rect class="bg" x="40" y="232" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="250" text-anchor="middle" dominant-baseline="middle">分区字段基数要低（日期好，userId 灾难）——高基数会造出海量小目录</text>
<text class="ts" x="380" y="270" text-anchor="middle" dominant-baseline="middle">分桶数一旦定下就不好改，改了要重写数据</text>
</svg>
<figcaption>图 2：分区裁掉的是目录，分桶裁掉的是目录里的文件</figcaption>
</figure>

两者裁掉的东西不同：**分区裁掉的是目录**（查 1 月 2 日就只进那一个目录），**分桶裁掉的是目录里的文件**（按 user_id join 时，只需要比对编号相同的桶）。

选字段的原则也相反：分区字段要**低基数**（日期、地区），高基数会造出海量小目录；分桶字段要**高基数且分布均匀**（用户 ID），否则桶会严重不均。另外分桶数定下后不好改，改了得重写数据，设计时要按未来数据量预留。

## 三、离线数仓建模

常见维度建模：事实表（度量事件）+ 维度表（描述属性），配合星型/雪花模型。

分层：ODS → DWD → DWS → ADS，每层职责清晰、口径统一。离线数仓的难点往往不是技术，而是**口径一致性**与**数据质量**。

## 例子：Hive 提供 SQL 与元数据，数仓需要建模与治理

分清工具与体系，才能建出可维护的离线数仓。

## 深化：Metastore 是元数据中枢，分区裁剪是性能基础

- Hive 的价值是把 MapReduce 封装成 SQL，并沉淀元数据。
- 分区要按高价值过滤字段，避免高基数导致小目录爆炸。
- 离线数仓的难点在口径与质量，而非 SQL 语法。

> [!TIP] Hive 不等于数仓
> 它只是 SQL 与元数据层，数仓还需要建模规范、分层与治理。

## 常见坑

1. 按 userId 等高基数字段分区，产生海量小文件。
2. Metastore 与湖表元数据不同步，导致各引擎看到不同表结构。
3. 只堆事实表不做维度建模，查询复杂度失控。

## 自测题

> [!QUESTION] Hive 中 Metastore 的作用是什么？
> 保存表结构、分区与数据位置等元数据，是 Hive 与其他引擎共享表信息的中枢。

> [!QUESTION] 分区与分桶的区别是什么？
> 分区按业务字段分目录并支持分区裁剪；分桶按 hash 分成固定文件数，优化 join 与采样。

> [!QUESTION] 为什么分区不能按高基数字段设计？
> 会产生海量小目录与小文件，压垮元数据与查询性能。

> [!QUESTION] 离线数仓的主要难点是什么？
> 口径一致性与数据质量，而非 SQL 语法或单一技术组件。
