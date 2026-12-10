---
level: 进阶
tags: [Trino, Presto, 交互式查询, 联邦查询]
summary: Trino/Presto 交互式查询：架构、联邦查询与性能优化
---

# Trino/Presto 交互式查询

> [!ABSTRACT] 一句话版本
> - Trino 是分布式 SQL 查询引擎，主打交互式分析与多数据源联邦查询。
> - Coordinator + Worker 架构，查询被拆成 Stage 并行执行。
> - 它不存储数据，通过 Connector 读 Hive/Iceberg/Kafka/MySQL 等源。

## 一、架构与查询流程

- **Coordinator**：解析 SQL、生成与调度查询计划。
- **Worker**：执行 Task，处理数据分片。
- **Connector**：对接数据源，提供元数据与数据读取。

查询被拆成多个 Stage，Stage 间通过 exchange 交换数据。与 Spark 不同，Trino 追求**低延迟交互**，查询失败即返回错误，不做作业级容错重试。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：Trino 的协调-执行-接入三层">
<rect class="b1" x="20" y="60" width="170" height="44" rx="9"/>
<rect class="b2" x="215" y="60" width="170" height="44" rx="9"/>
<rect class="b3" x="410" y="60" width="170" height="44" rx="9"/>
<rect class="b5" x="605" y="60" width="135" height="44" rx="9"/>
<line class="l" x1="190" y1="82" x2="215" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="385" y1="82" x2="410" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="580" y1="82" x2="605" y2="82" marker-end="url(#arr)"/>
<text class="ts" x="105" y="73" text-anchor="middle" dominant-baseline="middle">Coordinator</text>
<text class="ts" x="105" y="92" text-anchor="middle" dominant-baseline="middle">解析与调度</text>
<text class="ts" x="300" y="73" text-anchor="middle" dominant-baseline="middle">Worker 集群</text>
<text class="ts" x="300" y="92" text-anchor="middle" dominant-baseline="middle">并行执行</text>
<text class="ts" x="495" y="73" text-anchor="middle" dominant-baseline="middle">Connector</text>
<text class="ts" x="495" y="92" text-anchor="middle" dominant-baseline="middle">联邦接入</text>
<text class="ts" x="672" y="73" text-anchor="middle" dominant-baseline="middle">数据源</text>
<text class="ts" x="672" y="92" text-anchor="middle" dominant-baseline="middle">Hive/DB/湖</text>
<rect class="bg" x="20" y="178" width="720" height="24" rx="7"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">不存储数据，通过 Connector 联邦查询多源</text>
</svg>
<figcaption>图 1：Trino 的协调-执行-接入三层</figcaption>
</figure>

## 二、联邦查询的价值

Trino 可在一条 SQL 中关联多个数据源（如 Hive 事实表 + MySQL 维表），避免数据搬运：

- 减少 ETL 链路与数据副本。
- 适合临时分析、数据探索与跨源核对。

> [!NOTE] 联邦不是万能
> 跨源 join 的性能受最慢数据源与网络传输限制，高频稳定查询仍应落到统一存储。

<figure class="fig">
<svg viewBox="0 0 760 300" class="dg" role="img" aria-label="图 2：Trino 用一条 SQL 关联三个不同数据源">
<text class="th" x="380" y="30" text-anchor="middle">一条 SQL 跨三个源，数据不用先搬到一起</text>
<rect class="b1" x="250" y="56" width="260" height="38" rx="8"/>
<text class="tm" x="380" y="75" text-anchor="middle" dominant-baseline="middle">SELECT * FROM hive.o JOIN mysql.u</text>
<line class="la" x1="380" y1="94" x2="380" y2="116" marker-end="url(#arr-a)"/>
<rect class="b2" x="280" y="116" width="200" height="34" rx="8"/>
<text class="ts" x="380" y="133" text-anchor="middle" dominant-baseline="middle">Trino Coordinator</text>
<line class="la" x1="330" y1="150" x2="160" y2="180" marker-end="url(#arr-a)"/>
<line class="la" x1="380" y1="150" x2="380" y2="180" marker-end="url(#arr-a)"/>
<line class="la" x1="430" y1="150" x2="600" y2="180" marker-end="url(#arr-a)"/>
<rect class="b3" x="60" y="180" width="200" height="34" rx="8"/>
<text class="ts" x="160" y="197" text-anchor="middle" dominant-baseline="middle">Hive Connector</text>
<rect class="b3" x="280" y="180" width="200" height="34" rx="8"/>
<text class="ts" x="380" y="197" text-anchor="middle" dominant-baseline="middle">MySQL Connector</text>
<rect class="b3" x="500" y="180" width="200" height="34" rx="8"/>
<text class="ts" x="600" y="197" text-anchor="middle" dominant-baseline="middle">Kafka Connector</text>
<text class="ts" x="160" y="232" text-anchor="middle">事实表，大</text>
<text class="ts" x="380" y="232" text-anchor="middle">维表，小</text>
<text class="ts" x="600" y="232" text-anchor="middle">实时流</text>
<rect class="bg" x="40" y="244" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="262" text-anchor="middle" dominant-baseline="middle">省掉了把维表 ETL 到数仓的链路，适合临时分析和跨源核对</text>
<text class="ts" x="380" y="282" text-anchor="middle" dominant-baseline="middle">但跨源 join 的速度由最慢的那个源决定，高频稳定查询还是该落到统一存储</text>
</svg>
<figcaption>图 2：省掉的是搬运，付出的是"最慢的源说了算"</figcaption>
</figure>

省下来的是**搬运**：不必为了一次关联分析，先写个 ETL 把 MySQL 维表同步到数仓。这对临时分析、数据探索和跨系统核对非常合适。

付出的代价是**速度由最慢的源决定**。Hive 侧能并行扫几百个文件，MySQL 侧却只能单连接慢慢拉，整条查询就被它拖住。所以联邦适合"偶尔查一次"，一旦某个查询变成每天跑几百遍的固定需求，还是该把数据落到统一存储里。

## 三、性能注意点

- 分区裁剪与谓词下推依赖 Connector 能力，选源时要确认下推支持。
- 合理设置查询队列与资源组，避免大查询拖垮集群。
- 少量大查询比海量小查询更可控；小文件会显著拉慢读取。

## 例子：交互式查询看延迟，联邦查询看瓶颈源

联邦查询最违反直觉的一点：**耗时由最弱的那个 connector 决定，而不是由数据量最大的那一侧。**

```sql
SELECT o.order_id, u.city, o.amount
FROM hive.dw.orders o
JOIN mysql.crm.users u ON o.user_id = u.id
WHERE o.dt = '2024-06-01'
```

两边的实际开销：

| 侧 | 数据量 | Trino 做了什么 | 耗时 |
| --- | --- | --- | --- |
| hive.dw.orders | 1 亿行 | 分区裁剪后只扫 1 个分区，列裁剪只取 3 列 | 约 20 秒 |
| mysql.crm.users | 500 万行 | **整表拉过来**，约 2 GB 走网络 | 约 3 分钟 |

MySQL 那一侧只有 500 万行，却是瓶颈。原因是 join 条件 `o.user_id = u.id` 没法下推成 MySQL 能执行的过滤——Trino 不知道该捞哪些 id，只能把整张表拉过来在自己内存里 join。

三种修复：

1. **把维表同步进湖。** 最彻底也最常见：CRM 的用户表每天同步一次到 Iceberg，查询完全在湖内完成。
2. **给 MySQL 侧加能下推的过滤。** 比如 `AND u.status = 'active'`，Trino 会把它下推成 MySQL 的 WHERE，拉取量先降一截。
3. **指望动态过滤。** Trino 的 dynamic filtering 能把 build 端的 key 集合推到 probe 端，但对外部 connector 的支持程度不一，用之前要看执行计划确认它真的生效了。

联邦查询的正确定位是**探索和临时取数**：它让你不用等数据同步就能把两个系统的数据拼起来看一眼。把它当成生产 ETL 的常规手段，就是在用网络带宽换开发便利。

## 深化：Coordinator 调度、Worker 执行、Connector 接入

- Trino 主打低延迟交互查询，与批处理引擎定位不同。
- 联邦查询减少数据搬运，但性能受最慢源限制。
- 下推能力与小文件数量直接影响查询延迟。

> [!TIP] Trino 不做作业级容错
> 查询失败需重跑，不适合超长批处理任务。

## 进阶：全内存执行，意味着什么

Trino 的执行模型是纯流水线、纯内存：数据在算子之间以 page 的形式流动，不落中间结果。这是它交互式延迟的来源——没有 Stage 边界，没有 shuffle 文件，查询启动之后数据就一直在流。

代价是**放不下就直接失败**：

<figure class="fig">
<svg viewBox="0 0 760 306" class="dg" role="img" aria-label="图 3：内存放不下时 Spark 落盘重试与 Trino 直接失败的对比">
<text class="th" x="380" y="28" text-anchor="middle">放不下的时候，两个引擎的反应不一样</text>
<rect class="b1" x="270" y="56" width="220" height="36" rx="8"/>
<text class="ts" x="380" y="74" text-anchor="middle" dominant-baseline="middle">build 端放得进内存吗</text>
<line class="la" x1="340" y1="92" x2="210" y2="124" marker-end="url(#arr-a)"/>
<line class="la" x1="420" y1="92" x2="550" y2="124" marker-end="url(#arr-a)"/>
<rect class="b3" x="80" y="128" width="240" height="40" rx="8"/>
<text class="ts" x="200" y="148" text-anchor="middle" dominant-baseline="middle">放得下，两边都很快</text>
<rect class="b4" x="440" y="128" width="240" height="40" rx="8"/>
<text class="ts" x="560" y="148" text-anchor="middle" dominant-baseline="middle">放不下</text>
<line class="la" x1="520" y1="168" x2="465" y2="182" marker-end="url(#arr-a)"/>
<line class="la" x1="600" y1="168" x2="655" y2="182" marker-end="url(#arr-a)"/>
<rect class="b2" x="380" y="186" width="170" height="56" rx="9"/>
<text class="ts" x="465" y="206" text-anchor="middle" dominant-baseline="middle">Spark</text>
<text class="ts" x="465" y="228" text-anchor="middle" dominant-baseline="middle">落盘重试，跑得完</text>
<rect class="b4" x="570" y="186" width="170" height="56" rx="9"/>
<text class="ts" x="655" y="206" text-anchor="middle" dominant-baseline="middle">Trino</text>
<text class="ts" x="655" y="228" text-anchor="middle" dominant-baseline="middle">直接失败，内存超限</text>
<text class="ta" x="200" y="202" text-anchor="middle">这是设计取舍，不是缺陷</text>
<text class="ts" x="200" y="226" text-anchor="middle">交互式查询宁可快速失败</text>
<rect class="bg" x="40" y="252" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="270" text-anchor="middle" dominant-baseline="middle">不落盘是为了保证交互式查询的延迟确定性</text>
<text class="ts" x="380" y="290" text-anchor="middle" dominant-baseline="middle">大表 join 和重型 ETL 交给 Spark，Trino 留给探索和看数</text>
</svg>
<figcaption>图 3：与其让你等二十分钟，不如十秒内告诉你这条查询不该这么写</figcaption>
</figure>

一个大表 join，build 端的哈希表超过单节点内存上限，查询立刻报内存超限并终止，不会像 Spark 那样落盘重试。

这不是缺陷，是取舍：

- Spark 面向「跑完就行」的批任务，花 20 分钟落盘重试也比失败强。
- Trino 面向「人在屏幕前等」的交互查询，与其让你等 20 分钟拿到结果，不如 10 秒内告诉你这条查询不该这么写。

实践上的分工因此很清楚：

| 场景 | 给谁 | 理由 |
| --- | --- | --- |
| 分析师即席查询、看数 | Trino | 秒级响应，联邦能力 |
| 大表 join、重型 ETL | Spark | 能落盘，跑得完 |
| 定时产出的汇总表 | Spark | 稳定性优先，延迟不敏感 |

新版本的 Trino 也支持落盘和容错执行，但开了之后延迟特性就向批处理靠拢了——**它解决的是「让 Trino 也能跑批」，而不是「让交互查询不再有内存上限」**。

## 常见坑

1. 用 Trino 跑超长 ETL 作业，失败后无法恢复。
2. 跨源 join 大数据表，网络传输成为瓶颈。
3. 忽略 Connector 下推能力，导致全表扫描。

## 自测题

> [!QUESTION] Trino 的典型架构是什么？
> Coordinator 解析与调度查询，Worker 并行执行 Task，Connector 对接多种数据源。

> [!QUESTION] 联邦查询的价值与限制是什么？
> 价值是一条 SQL 关联多源、避免数据搬运；限制是性能受最慢数据源与网络限制，不适合高频稳定大查询。

> [!QUESTION] Trino 与 Spark 的定位差异是什么？
> Trino 主打低延迟交互式查询、无作业级容错；Spark 主打高吞吐批处理与复杂计算。

> [!QUESTION] 影响 Trino 查询性能的关键因素有哪些？
> Connector 的分区裁剪与谓词下推能力、小文件数量、资源组与并发控制。
