---
level: 深入
tags: [Flink, Checkpoint, Barrier, 一致性快照]
summary: Checkpoint 与 Barrier 快照机制：对齐、非对齐、增量与失败处理
---

# Checkpoint 与 Barrier 快照机制

> [!ABSTRACT] 一句话版本
> - Checkpoint 是 Flink 可靠性基石：定期对全作业状态做一致性快照。
> - Barrier 注入 Source 并随数据流流动，算子收到屏障时保存状态，实现全局一致快照。
> - 对齐 Barrier 保证 Exactly-Once，非对齐降低反压下的 Checkpoint 时间但状态更大。

## 一、Barrier 快照流程

1. CheckpointCoordinator 向所有 Source 注入 Barrier。
2. Barrier 随数据向下游流动，多输入算子需要等待各输入的 Barrier 都到达（**对齐**）。
3. 算子在 Barrier 对齐后把当前状态写入状态后端。
4. 所有算子完成后，Checkpoint 元数据写入持久化存储（如 HDFS/S3）。

> [!NOTE] 为什么 Barrier 能保证一致性
> Barrier 把数据流切成「快照前」与「快照后」两部分；算子只在所有输入的 Barrier 对齐后才快照，确保同一次快照包含同一时刻的全网状态。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：Barrier 随数据流推进，触发一致性快照">
<rect class="b1" x="25" y="60" width="150" height="44" rx="9"/>
<rect class="b2" x="200" y="60" width="150" height="44" rx="9"/>
<rect class="b3" x="375" y="60" width="150" height="44" rx="9"/>
<rect class="b5" x="550" y="60" width="185" height="44" rx="9"/>
<line class="l" x1="175" y1="82" x2="200" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="350" y1="82" x2="375" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="525" y1="82" x2="550" y2="82" marker-end="url(#arr)"/>
<text class="ts" x="100" y="73" text-anchor="middle" dominant-baseline="middle">Source</text>
<text class="ts" x="100" y="92" text-anchor="middle" dominant-baseline="middle">注入 Barrier</text>
<text class="ts" x="275" y="73" text-anchor="middle" dominant-baseline="middle">算子 A</text>
<text class="ts" x="275" y="92" text-anchor="middle" dominant-baseline="middle">对齐 Barrier</text>
<text class="ts" x="450" y="73" text-anchor="middle" dominant-baseline="middle">状态快照</text>
<text class="ts" x="450" y="92" text-anchor="middle" dominant-baseline="middle">写入后端</text>
<text class="ts" x="642" y="73" text-anchor="middle" dominant-baseline="middle">元数据</text>
<text class="ts" x="642" y="92" text-anchor="middle" dominant-baseline="middle">持久化存储</text>
<rect class="bg" x="20" y="178" width="720" height="24" rx="7"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">所有算子的同一次快照构成全局一致状态</text>
</svg>
<figcaption>图 1：Barrier 随数据流推进，触发一致性快照</figcaption>
</figure>

## 二、对齐与非对齐

| 模式 | 做法 | 优点 | 代价 |
| --- | --- | --- | --- |
| 对齐 Exactly-Once | 等多输入 Barrier 全部到达 | 状态小、语义强 | 反压时对齐时间长 |
| 非对齐 Exactly-Once | 缓存先到通道的数据，不等齐 | 反压下更快完成 | 状态包含缓存数据，体积大 |
| At-Least-Once | 不等齐，可能重复处理 | 最快 | 可能重复，不能保证精确一次

## 三、关键参数与失败处理

- `checkpointInterval`：太短开销大，太长恢复慢；通常几十秒到几分钟。
- `checkpointTimeout`：超时未完成的 Checkpoint 被丢弃。
- `minPauseBetweenCheckpoints`：避免 Checkpoint 过于密集影响正常处理。
- `maxConcurrentCheckpoints`：一般设为 1，避免快照之间互相拖慢。

失败时 Flink 会回滚到最近一次**成功**的 Checkpoint，并重放该 Checkpoint 之后的数据。

## 例子：Barrier 是机制，对齐是语义，参数是权衡

理解这三层，才能调出既稳定又高效的 Checkpoint 配置。

## 深化：Barrier 切分数据流，对齐保证一致，快照落到持久存储

- Exactly-Once 的代价是对齐等待，反压严重时考虑非对齐模式。
- Checkpoint 间隔是恢复速度与运行时开销的权衡。
- 失败回滚后会重放数据，因此下游必须能处理重复或参与两阶段提交。

> [!TIP] Checkpoint 成功不等于数据零重复
> 只有配合支持事务的下游与两阶段提交，端到端才能做到 Exactly-Once。

## 常见坑

1. 把 Checkpoint 间隔设得极短（如 1 秒），正常处理被快照拖慢。
2. Checkpoint 元数据存在本地磁盘，JM 挂掉后无法恢复。
3. 反压严重时仍用对齐模式，导致 Checkpoint 长期超时。

## 自测题

> [!QUESTION] Barrier 如何保证快照一致性？
> Barrier 随数据流推进并把数据分为快照前后两段，多输入算子等所有 Barrier 对齐后再快照，保证同一次快照覆盖同一时刻的全网状态。

> [!QUESTION] 对齐与非对齐 Checkpoint 如何取舍？
> 对齐语义强、状态小，但反压时等待久；非对齐在反压下完成更快，但状态包含缓存数据、体积更大。

> [!QUESTION] Checkpoint 间隔如何设置？
> 在恢复速度（短间隔好）与运行时开销（长间隔好）之间权衡，通常几十秒到几分钟，并配合最小间隔与超时参数。

> [!QUESTION] Checkpoint 失败后会发生什么？
> 回滚到最近一次成功的 Checkpoint，并重放其后的数据；下游需能处理重复或参与两阶段提交。
