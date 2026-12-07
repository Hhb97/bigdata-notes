---
level: 进阶
tags: [Flink, Savepoint, 恢复, 状态兼容]
summary: Savepoint 与故障恢复实践：与 Checkpoint 的区别、升级兼容与演练
---

# Savepoint 与故障恢复实践

> [!ABSTRACT] 一句话版本
> - Savepoint 是用户主动触发的、可移植的状态快照；Checkpoint 是系统自动的故障恢复快照。
> - Savepoint 用于升级、迁移、扩缩容；Checkpoint 用于自动容错。
> - 状态兼容性是升级的隐形陷阱：改状态结构可能导致无法从旧快照恢复。

## 一、Savepoint 与 Checkpoint 对比

| 维度 | Checkpoint | Savepoint |
| --- | --- | --- |
| 触发者 | 系统自动 | 用户手动 |
| 目的 | 故障恢复 | 升级/迁移/扩容 |
| 格式 | 可增量、格式可能变 | 标准格式、可移植 |
| 保留策略 | 自动清理 | 长期保留（需手动清理） |
| 恢复后 | 作业继续 | 可从新版本启动 |

> [!TIP] 实践建议
> 每次版本升级、并行度调整前先手动做 Savepoint，升级失败可回滚到原版本与状态。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：Savepoint 支撑升级与迁移的标准流程">
<rect class="b1" x="25" y="60" width="150" height="42" rx="9"/>
<rect class="b2" x="200" y="60" width="150" height="42" rx="9"/>
<rect class="b3" x="375" y="60" width="150" height="42" rx="9"/>
<rect class="b5" x="550" y="60" width="185" height="42" rx="9"/>
<line class="l" x1="175" y1="81" x2="200" y2="81" marker-end="url(#arr)"/>
<line class="l" x1="350" y1="81" x2="375" y2="81" marker-end="url(#arr)"/>
<line class="l" x1="525" y1="81" x2="550" y2="81" marker-end="url(#arr)"/>
<text class="ts" x="100" y="72" text-anchor="middle" dominant-baseline="middle">触发 Savepoint</text>
<text class="ts" x="100" y="91" text-anchor="middle" dominant-baseline="middle">手动/升级前</text>
<text class="ts" x="275" y="72" text-anchor="middle" dominant-baseline="middle">持久化</text>
<text class="ts" x="275" y="91" text-anchor="middle" dominant-baseline="middle">标准格式</text>
<text class="ts" x="450" y="72" text-anchor="middle" dominant-baseline="middle">升级/改并行度</text>
<text class="ts" x="450" y="91" text-anchor="middle" dominant-baseline="middle">新版本启动</text>
<text class="ts" x="642" y="72" text-anchor="middle" dominant-baseline="middle">从 Savepoint 恢复</text>
<text class="ts" x="642" y="91" text-anchor="middle" dominant-baseline="middle">继续处理</text>
<rect class="bg" x="20" y="178" width="720" height="24" rx="7"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">先做快照再变更，失败可回退到旧版本与状态</text>
</svg>
<figcaption>图 1：Savepoint 支撑升级与迁移的标准流程</figcaption>
</figure>

## 二、状态兼容性

从 Savepoint 恢复时，Flink 按算子 UID 匹配状态。因此：

- 给关键算子显式设置 **UID**，避免因算子顺序变化导致状态错配。
- 修改状态结构（字段增删、类型变化）会破坏兼容性；可用 `uid` + 自定义序列化器或迁移代码处理。
- 无法兼容时，可用 `--allowNonRestoredState` 跳过不匹配状态，但会丢数据语义，需谨慎。

## 三、故障恢复演练

恢复能力必须演练才能可信：

1. 制造故障（杀 TM、断网、重启集群）。
2. 观察是否从最近 Checkpoint 恢复、恢复耗时多久。
3. 核对恢复后数据是否与预期一致（有无重复/丢失）。
4. 记录恢复时间，作为 SLO 依据。

> [!WARNING] 恢复不是免费的
> 大状态作业的恢复可能耗时数分钟；恢复期间消费延迟会累积，需评估对下游的影响。

## 例子：变更前做快照，算子上设 UID，恢复要演练

这三条是生产级 Flink 作业可维护性的基本要求。

## 深化：Savepoint 用于变更，Checkpoint 用于容错，UID 是兼容性的锚

- 每次升级前做 Savepoint 是低成本的保险。
- 显式 UID 让状态匹配不依赖算子顺序，是长期可维护的关键。
- 恢复能力必须定期演练，否则 SLO 只是纸面承诺。

> [!TIP] Checkpoint 不能替代 Savepoint
> Checkpoint 自动清理且格式可能随版本变化，不适合作为长期升级快照。

## 常见坑

1. 改了算子顺序导致状态错配，恢复后数据异常。
2. 升级前没做 Savepoint，失败后无法回退状态。
3. 用 allowNonRestoredState 跳过不兼容状态却未评估数据丢失。

## 自测题

> [!QUESTION] Savepoint 和 Checkpoint 有什么区别？
> Checkpoint 系统自动触发、用于故障恢复、可增量；Savepoint 用户手动触发、格式标准可移植、用于升级迁移。

> [!QUESTION] 为什么算子要设置显式 UID？
> 恢复时按 UID 匹配状态；显式 UID 避免因算子顺序或结构变化导致状态错配。

> [!QUESTION] 状态结构变化后如何恢复？
> 优先设计兼容的序列化结构；不兼容时需迁移代码或跳过状态，后者会丢语义需谨慎。

> [!QUESTION] 为什么要做故障恢复演练？
> 验证恢复流程可用、数据一致并测量恢复耗时，避免真实故障时才发现能力不足。
