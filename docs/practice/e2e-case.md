---
level: 深入
tags: [Exactly-Once, 实战案例, 两阶段提交, 幂等]
summary: 端到端 Exactly-Once 实战案例：从 CDC 到 Kafka 再到湖表
---

# 端到端 Exactly-Once 实战案例

> [!ABSTRACT] 一句话版本
> - 案例把 CDC、Flink 两阶段提交、Kafka 事务与湖表 upsert 串成一条链路。
> - 每一段的一致性职责不同，任何一环缺失都会破坏端到端语义。
> - 故障演练是验证一致性的唯一可靠手段。

## 一、案例链路与目标

链路：MySQL（binlog） → Flink CDC → Flink 清洗聚合 → Kafka（事务 Sink）→ Flink 消费 → Iceberg（upsert）。

目标：作业故障重启后，下游看到的结果与「从未故障」一致，既不丢也不重。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：端到端一致性链路，每段各司其职">
<rect class="b1" x="25" y="60" width="140" height="44" rx="9"/>
<rect class="b2" x="190" y="60" width="140" height="44" rx="9"/>
<rect class="b3" x="355" y="60" width="140" height="44" rx="9"/>
<rect class="b5" x="520" y="60" width="140" height="44" rx="9"/>
<rect class="b1" x="685" y="60" width="65" height="44" rx="9"/>
<line class="l" x1="165" y1="82" x2="190" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="330" y1="82" x2="355" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="495" y1="82" x2="520" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="660" y1="82" x2="685" y2="82" marker-end="url(#arr)"/>
<text class="ts" x="95" y="73" text-anchor="middle" dominant-baseline="middle">MySQL</text>
<text class="ts" x="95" y="92" text-anchor="middle" dominant-baseline="middle">binlog</text>
<text class="ts" x="260" y="73" text-anchor="middle" dominant-baseline="middle">CDC</text>
<text class="ts" x="260" y="92" text-anchor="middle" dominant-baseline="middle">位点入状态</text>
<text class="ts" x="425" y="73" text-anchor="middle" dominant-baseline="middle">Flink</text>
<text class="ts" x="425" y="92" text-anchor="middle" dominant-baseline="middle">Checkpoint</text>
<text class="ts" x="590" y="73" text-anchor="middle" dominant-baseline="middle">Kafka</text>
<text class="ts" x="590" y="92" text-anchor="middle" dominant-baseline="middle">事务提交</text>
<text class="ts" x="717" y="73" text-anchor="middle" dominant-baseline="middle">湖表</text>
<text class="ts" x="717" y="92" text-anchor="middle" dominant-baseline="middle">upsert</text>
<rect class="bg" x="20" y="178" width="720" height="24" rx="7"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">任一段缺失机制，端到端语义即被破坏</text>
</svg>
<figcaption>图 1：端到端一致性链路，每段各司其职</figcaption>
</figure>

## 二、每段的一致性职责

| 段 | 职责 | 机制 |
| --- | --- | --- |
| CDC → Flink | 位点不丢不重 | 快照与 binlog 位点纳入状态 |
| Flink 内部 | 算子状态一致 | Checkpoint + Barrier |
| Flink → Kafka | 写入原子 | Kafka 事务 + 2PC |
| Kafka → Iceberg | 结果不重复 | upsert 主键 + 快照提交 |

> [!NOTE] 故障场景
> 若在 Checkpoint 完成后、Kafka 事务提交前崩溃：恢复后 Flink 会识别未完成事务并回滚，重放数据后重新提交，避免重复。

<figure class="fig">
<svg viewBox="0 0 760 250" class="dg" role="img" aria-label="图 2：两阶段提交过程中三个崩溃时间点的恢复行为">
<text class="th" x="380" y="30" text-anchor="middle">在哪一刻崩溃，决定了恢复怎么做</text>
<rect class="b1" x="40" y="62" width="150" height="36" rx="8"/>
<text class="ts" x="115" y="80" text-anchor="middle" dominant-baseline="middle">写 Kafka 事务</text>
<line class="l" x1="190" y1="80" x2="215" y2="80" marker-end="url(#arr)"/>
<rect class="b2" x="215" y="62" width="150" height="36" rx="8"/>
<text class="ts" x="290" y="80" text-anchor="middle" dominant-baseline="middle">Checkpoint 完成</text>
<line class="l" x1="365" y1="80" x2="390" y2="80" marker-end="url(#arr)"/>
<rect class="b3" x="390" y="62" width="150" height="36" rx="8"/>
<text class="ts" x="465" y="80" text-anchor="middle" dominant-baseline="middle">提交事务</text>
<line class="l" x1="540" y1="80" x2="565" y2="80" marker-end="url(#arr)"/>
<rect class="b5" x="565" y="62" width="155" height="36" rx="8"/>
<text class="ts" x="642" y="80" text-anchor="middle" dominant-baseline="middle">下游可见</text>
<line class="ld" x1="205" y1="98" x2="205" y2="128"/>
<rect class="b4" x="120" y="128" width="170" height="30" rx="7"/>
<text class="ts" x="205" y="143" text-anchor="middle" dominant-baseline="middle">① 崩在这</text>
<text class="ts" x="205" y="174" text-anchor="middle">事务未提交，回滚即可</text>
<line class="ld" x1="380" y1="98" x2="380" y2="128"/>
<rect class="b4" x="300" y="128" width="170" height="30" rx="7"/>
<text class="ts" x="385" y="143" text-anchor="middle" dominant-baseline="middle">② 崩在这</text>
<text class="ts" x="385" y="174" text-anchor="middle">重放后重新提交</text>
<line class="ld" x1="555" y1="98" x2="555" y2="128"/>
<rect class="b4" x="480" y="128" width="170" height="30" rx="7"/>
<text class="ts" x="565" y="143" text-anchor="middle" dominant-baseline="middle">③ 崩在这</text>
<text class="ts" x="565" y="174" text-anchor="middle">已提交，不会重复</text>
<rect class="bg" x="40" y="194" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="212" text-anchor="middle" dominant-baseline="middle">关键是 Flink 用 Checkpoint id 识别未完成事务：恢复时先清理再重放</text>
<text class="ts" x="380" y="232" text-anchor="middle" dominant-baseline="middle">未提交的事务数据对下游始终不可见，所以三种情况都不会产生重复</text>
</svg>
<figcaption>图 2：三个时间点崩，恢复动作不同，但结果都是不重不漏</figcaption>
</figure>

把崩溃时间点摆在时间轴上，三种情况的恢复动作各不相同，但结果一致：

- **①** Checkpoint 都没完成：事务还没被确认，恢复时回滚掉即可，数据从上一次 Checkpoint 重放。
- **②** Checkpoint 完成但事务未提交：Flink 按 Checkpoint id 找到这个"悬挂"事务，清理后重放并重新提交。
- **③** 事务已提交：数据已对下游可见，恢复后不会再写一遍。

支撑这三条的是同一个事实：**未提交的事务数据对下游始终不可见**。所以无论崩在哪，下游要么看到完整结果，要么什么也看不到。

## 三、验收方法

1. 正常运行写入一批数据，记录下游结果。
2. 人为杀 TM 制造故障，等待恢复。
3. 再次写入同批数据，对比下游结果是否一致。
4. 检查是否有重复主键、丢失记录、悬挂事务。

## 例子：先画每段职责，再做故障注入验收

这是把 Exactly-Once 从概念落到生产的唯一路径。

## 深化：每一段都有明确的一致性职责，缺一环则全链失守

- CDC 位点、算子状态、Kafka 事务、湖表 upsert 共同构成端到端语义。
- 故障注入与结果比对是验收一致性的唯一可靠方式。
- 悬挂事务清理是 2PC 的关键细节。

> [!TIP] 链路越长越难保证
> 每增加一段外部系统，就增加一个一致性责任点，设计时要刻意缩短链路。

## 常见坑

1. 只在 Flink 开 Checkpoint，就宣称整条链路 Exactly-Once。
2. 下游是 append-only 表，重复写入无法覆盖。
3. 未做故障演练，真实故障时才发现语义被破坏。

## 自测题

> [!QUESTION] 端到端 Exactly-Once 需要哪些环节配合？
> CDC 位点入状态、Flink Checkpoint、Kafka 事务两阶段提交、下游 upsert 主键表。

> [!QUESTION] Checkpoint 后、事务提交前崩溃会怎样？
> 恢复后 Flink 识别未完成事务并回滚，重放后重新提交，避免重复写入。

> [!QUESTION] 如何验收端到端一致性？
> 故障注入（杀 TM）后比对下游结果，检查重复主键、丢失记录与悬挂事务。

> [!QUESTION] 为什么链路越短越好？
> 每增加一个外部系统就增加一个一致性责任点，链路越长越难保证全局语义。
