---
level: 深入
tags: [Iceberg, Hudi, Delta Lake, ACID]
summary: 数据湖表格式对比：Iceberg、Hudi、Delta Lake 的核心机制
---

# 数据湖表格式：Iceberg、Hudi、Delta

> [!ABSTRACT] 一句话版本
> - 湖表格式在对象存储之上提供 ACID、schema 演进与时间旅行，让数据湖具备表语义。
> - 三者都通过元数据层管理文件清单，避免昂贵且非原子的目录 rename。
> - Iceberg 偏通用与引擎中立，Hudi 偏增量更新，Delta 与 Spark 生态绑定紧密。

## 一、为什么需要表格式

直接在对象存储上放 Parquet 文件有三大问题：**无 ACID**（写入中途失败留下脏数据）、**无 schema 演进**（改字段困难）、**无快照隔离**（读写互相干扰）。

表格式通过「数据文件 + 元数据文件 + 提交协议」解决这些问题的同时，保留对象存储的低成本与弹性。

<figure class="fig">
<svg viewBox="0 0 760 238" class="dg" role="img" aria-label="图 2：表格式通过原子切换快照指针实现提交与时间旅行">
<text class="th" x="380" y="30" text-anchor="middle">原子提交：读者要么看到旧快照，要么看到新快照</text>
<rect class="b1" x="50" y="62" width="150" height="44" rx="9"/>
<text class="tb" x="125" y="78" text-anchor="middle" dominant-baseline="middle">Snapshot 1</text>
<text class="ts" x="125" y="96" text-anchor="middle" dominant-baseline="middle">file A, B</text>
<line class="l" x1="200" y1="84" x2="240" y2="84" marker-end="url(#arr)"/>
<rect class="b2" x="240" y="62" width="150" height="44" rx="9"/>
<text class="tb" x="315" y="78" text-anchor="middle" dominant-baseline="middle">Snapshot 2</text>
<text class="ts" x="315" y="96" text-anchor="middle" dominant-baseline="middle">+ file C</text>
<line class="l" x1="390" y1="84" x2="430" y2="84" marker-end="url(#arr)"/>
<rect class="b3" x="430" y="62" width="150" height="44" rx="9"/>
<text class="tb" x="505" y="78" text-anchor="middle" dominant-baseline="middle">Snapshot 3</text>
<text class="ts" x="505" y="96" text-anchor="middle" dominant-baseline="middle">- B, + D</text>
<text class="ta" x="600" y="84" dominant-baseline="middle">当前版本</text>
<text class="ts" x="125" y="126" text-anchor="middle">旧快照保留</text>
<text class="ts" x="315" y="126" text-anchor="middle">旧快照保留</text>
<line class="la" x1="505" y1="144" x2="505" y2="110" marker-end="url(#arr-a)"/>
<rect class="b4" x="420" y="144" width="170" height="32" rx="7"/>
<text class="ts" x="505" y="160" text-anchor="middle" dominant-baseline="middle">元数据指针（原子切换）</text>
<rect class="bg" x="40" y="188" width="680" height="42" rx="9"/>
<text class="ts" x="380" y="204" text-anchor="middle" dominant-baseline="middle">提交就是把指针从 snapshot 2 换成 snapshot 3，这一步是原子的</text>
<text class="ts" x="380" y="222" text-anchor="middle" dominant-baseline="middle">读者在切换前后各自看到完整版本，永远不会读到写了一半的状态</text>
</svg>
<figcaption>图 2：旧快照不删，所以既能回滚，也能时间旅行</figcaption>
</figure>

核心机制只有一条：**提交 = 原子地换一次快照指针**。数据文件可以慢慢写、分批写，只要指针没切，读者看到的始终是上一个完整版本；指针一切，新版本整体生效。写到一半失败，指针没动，脏文件就是一堆没人引用的垃圾，清理掉即可。

旧快照默认保留，这同时带来两个能力：**回滚**（指针换回去）和**时间旅行**（直接读旧 snapshot）。代价是要定期做过期清理，否则元数据和孤儿文件会越积越多。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：湖表格式在数据文件与引擎之间的元数据层">
<rect class="b1" x="20" y="60" width="170" height="44" rx="9"/>
<rect class="b2" x="215" y="60" width="170" height="44" rx="9"/>
<rect class="b3" x="410" y="60" width="170" height="44" rx="9"/>
<rect class="b5" x="605" y="60" width="135" height="44" rx="9"/>
<line class="l" x1="190" y1="82" x2="215" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="385" y1="82" x2="410" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="580" y1="82" x2="605" y2="82" marker-end="url(#arr)"/>
<text class="ts" x="105" y="73" text-anchor="middle" dominant-baseline="middle">数据文件</text>
<text class="ts" x="105" y="92" text-anchor="middle" dominant-baseline="middle">Parquet/ORC</text>
<text class="ts" x="300" y="73" text-anchor="middle" dominant-baseline="middle">元数据层</text>
<text class="ts" x="300" y="92" text-anchor="middle" dominant-baseline="middle">manifest/log</text>
<text class="ts" x="495" y="73" text-anchor="middle" dominant-baseline="middle">提交协议</text>
<text class="ts" x="495" y="92" text-anchor="middle" dominant-baseline="middle">原子换快照</text>
<text class="ts" x="672" y="73" text-anchor="middle" dominant-baseline="middle">引擎</text>
<text class="ts" x="672" y="92" text-anchor="middle" dominant-baseline="middle">Flink/Spark</text>
<rect class="bg" x="20" y="178" width="720" height="24" rx="7"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">原子切换快照替代目录 rename</text>
</svg>
<figcaption>图 1：湖表格式在数据文件与引擎之间的元数据层</figcaption>
</figure>

## 二、三者对比

| 维度 | Iceberg | Hudi | Delta Lake |
| --- | --- | --- | --- |
| 元数据 | 分层 manifest + snapshot | timeline + commit 元数据 | transaction log（_delta_log） |
| 强项 | 引擎中立、分区演进、快照管理 | 增量更新、Upsert/Delete、近实时 | Spark 集成、批流统一 |
| 并发 | 乐观并发控制 | 乐观并发 + 锁 | 乐观并发控制 |
| 典型场景 | 多引擎共享湖 | CDC 更新频繁 | Spark 数仓 |

## 三、关键能力

- **时间旅行**：按 snapshot 读取历史版本，支持回滚与审计。
- **Schema 演进**：加列、改列名不重写数据。
- **分区演进**：调整分区策略无需迁移历史数据（Iceberg 强项）。
- **ACID 提交**：原子切换 snapshot，读者不会看到半写状态。

## 例子：先理解元数据层，再比较三者强项

这能避免陷入 API 细节，抓住湖仓一体的本质。

## 深化：元数据层 + 原子提交 + 快照 = 数据湖的表语义

- 三者差异在元数据组织与强项场景，本质都在解决对象存储上的表语义。
- Iceberg 的分区演进与引擎中立性突出；Hudi 擅长频繁 upsert；Delta 与 Spark 最紧密。
- 时间旅行让数据可回滚，是数据质量治理的重要抓手。

> [!TIP] 湖表格式不等于数据库
> 它提供表级 ACID 与快照，但不提供行级事务与索引，也不要当 OLTP 用。

## 常见坑

1. 把湖表当数据库做高频单行更新，性能与成本失控。
2. 直接操作底层文件绕过表格式元数据，破坏 ACID。
3. 忽略小文件 compaction，元数据膨胀拖慢查询。

## 自测题

> [!QUESTION] 为什么数据湖需要表格式？
> 对象存储缺乏 ACID、schema 演进与快照隔离；表格式用元数据层与提交协议补上这些表语义。

> [!QUESTION] Iceberg、Hudi、Delta 各自强项是什么？
> Iceberg 引擎中立与分区演进；Hudi 增量更新与 upsert；Delta 与 Spark 生态深度集成。

> [!QUESTION] 什么是时间旅行？有什么用？
> 按快照读取历史版本数据，用于回滚、审计与问题复现。

> [!QUESTION] 为什么湖表格式能规避对象存储 rename 问题？
> 它通过原子切换元数据快照来提交变更，而不是对目录做 rename。
