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

Iceberg 的一次提交，元数据是一条链：

```text
catalog 里的指针
  └─ metadata.json     表的当前状态，含快照列表
       └─ manifest list  这个快照包含哪些 manifest
            └─ manifest    各自管哪些数据文件，附带列统计
                 └─ data files  真正的 Parquet
```

读的时候自顶向下走，每一层都能剪枝：manifest list 按分区范围剪，manifest 按列统计剪，真正打开的数据文件可能只占总数的百分之几。

写的时候反过来：先把数据文件写好（这一步可以很慢，不影响任何读者），然后生成新的 manifest 和 manifest list，最后**把 catalog 里的指针从旧 metadata.json 原子地换成新的**。整个提交的原子性，就落在最后这一次指针替换上。

这条链同时解释了三件事：为什么提交耗时和文件数无关（只换指针），为什么能时间旅行（旧快照的 manifest 还在），以及为什么会有「孤儿文件」（提交失败时数据文件已经写出去了，但没人引用）——所以 Iceberg 要配 `remove_orphan_files` 定期清理。

## 深化：元数据层 + 原子提交 + 快照 = 数据湖的表语义

- 三者差异在元数据组织与强项场景，本质都在解决对象存储上的表语义。
- Iceberg 的分区演进与引擎中立性突出；Hudi 擅长频繁 upsert；Delta 与 Spark 最紧密。
- 时间旅行让数据可回滚，是数据质量治理的重要抓手。

> [!TIP] 湖表格式不等于数据库
> 它提供表级 ACID 与快照，但不提供行级事务与索引，也不要当 OLTP 用。

## 进阶：乐观并发：写的人一多，就开始互相顶掉

那次「原子地换指针」是一个 compare-and-swap：

<figure class="fig">
<svg viewBox="0 0 760 290" class="dg" role="img" aria-label="图 3：两个写者在快照指针上的乐观并发与重试">
<text class="th" x="380" y="28" text-anchor="middle">提交是一次 CAS：谁先换掉指针，谁就赢</text>
<rect class="b1" x="30" y="62" width="200" height="34" rx="8"/>
<text class="ts" x="130" y="79" text-anchor="middle" dominant-baseline="middle">作业 A 读到 snapshot 7</text>
<rect class="b3" x="30" y="108" width="200" height="34" rx="8"/>
<text class="ts" x="130" y="125" text-anchor="middle" dominant-baseline="middle">作业 B 读到 snapshot 7</text>
<line class="la" x1="230" y1="79" x2="286" y2="92" marker-end="url(#arr-a)"/>
<line class="la" x1="230" y1="125" x2="286" y2="114" marker-end="url(#arr-a)"/>
<rect class="b5" x="290" y="70" width="180" height="64" rx="9"/>
<text class="ts" x="380" y="92" text-anchor="middle" dominant-baseline="middle">CAS：期望还是 7</text>
<text class="ts" x="380" y="114" text-anchor="middle" dominant-baseline="middle">成功则写成 8</text>
<line class="l" x1="470" y1="92" x2="516" y2="79" marker-end="url(#arr)"/>
<line class="l" x1="470" y1="114" x2="516" y2="125" marker-end="url(#arr)"/>
<rect class="b2" x="520" y="62" width="210" height="34" rx="8"/>
<text class="ts" x="625" y="79" text-anchor="middle" dominant-baseline="middle">A 成功，snapshot = 8</text>
<rect class="b4" x="520" y="108" width="210" height="34" rx="8"/>
<text class="ts" x="625" y="125" text-anchor="middle" dominant-baseline="middle">B 失败，期望值已变</text>
<line class="la" x1="625" y1="142" x2="560" y2="150" marker-end="url(#arr-a)"/>
<rect class="bg" x="290" y="152" width="380" height="46" rx="9"/>
<text class="ts" x="480" y="170" text-anchor="middle" dominant-baseline="middle">B 重读 snapshot 8，重算冲突，再提交</text>
<text class="ts" x="480" y="190" text-anchor="middle" dominant-baseline="middle">默认最多重试 4 次，撑不住就直接报错</text>
<text class="ta" x="380" y="222" text-anchor="middle">提交耗时 × 并发写者数 大于提交间隔，就开始雪崩</text>
<rect class="bg" x="40" y="236" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="254" text-anchor="middle" dominant-baseline="middle">10 个作业各自每分钟提交一次，就是每分钟 10 次 CAS</text>
<text class="ts" x="380" y="274" text-anchor="middle" dominant-baseline="middle">降冲突要减少写者或拉长间隔，而不是加大重试次数</text>
</svg>
<figcaption>图 3：单写者时毫无存在感的机制，多写者时会互相顶掉</figcaption>
</figure>

作业读到当前快照是 7，算完之后尝试把指针从 7 换成 8。如果这期间别人已经换成了 8，CAS 失败，它必须重读、重新生成元数据、再试一次。

单写者的时候这套机制毫无存在感。多写者就不一样了，把数字代进去：

```text
10 个 Flink 作业写同一张表
每个作业每 1 分钟 commit 一次
→ 每分钟 10 次提交，平均间隔 6 秒
```

只要一次 commit 的耗时明显小于 6 秒，大家错峰就过去了。但 commit 耗时会随表的 manifest 数量增长——表越大、小文件越多，读写元数据越慢。等它涨到 6 秒以上，冲突就开始常态化：重试本身又占用时间，进一步推高耗时，形成正反馈。默认重试次数只有 4，撑不住就直接报错。

解法的方向是**减少写者或拉长间隔**，不是加大重试次数：

- 区分操作类型：纯追加的提交冲突后重试通常能很快合并通过，真正难受的是 overwrite、delete 这类要做校验的提交——把它们错开排期，别和流式写入挤在一起。
- 多个作业写同一张表时，让它们各自写不重叠的分区，减少校验范围。
- 把 commit 间隔从 1 分钟拉到 5 分钟，用延迟换提交频率。
- 定期 compaction 和过期快照，控制 manifest 数量，让单次 commit 一直很快。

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
