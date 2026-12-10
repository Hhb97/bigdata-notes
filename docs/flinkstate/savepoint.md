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
<svg viewBox="0 0 760 220" class="dg" role="img" aria-label="图 1：用 Savepoint 做版本升级与回退的流程">
<text class="th" x="380" y="30" text-anchor="middle">版本升级：Savepoint 是唯一安全的回退点</text>
<rect class="b1" x="30" y="62" width="130" height="44" rx="9"/>
<text class="tb" x="95" y="78" text-anchor="middle" dominant-baseline="middle">① 停止作业</text>
<text class="ts" x="95" y="96" text-anchor="middle" dominant-baseline="middle">带 Savepoint</text>
<line class="l" x1="160" y1="84" x2="185" y2="84" marker-end="url(#arr)"/>
<rect class="b2" x="185" y="62" width="130" height="44" rx="9"/>
<text class="tb" x="250" y="78" text-anchor="middle" dominant-baseline="middle">② 改代码</text>
<text class="ts" x="250" y="96" text-anchor="middle" dominant-baseline="middle">保留 UID</text>
<line class="l" x1="315" y1="84" x2="340" y2="84" marker-end="url(#arr)"/>
<rect class="b3" x="340" y="62" width="130" height="44" rx="9"/>
<text class="tb" x="405" y="78" text-anchor="middle" dominant-baseline="middle">③ 从 SP 启动</text>
<text class="ts" x="405" y="96" text-anchor="middle" dominant-baseline="middle">按 UID 匹配状态</text>
<line class="l" x1="470" y1="84" x2="495" y2="84" marker-end="url(#arr)"/>
<rect class="b5" x="495" y="62" width="110" height="44" rx="9"/>
<text class="tb" x="550" y="78" text-anchor="middle" dominant-baseline="middle">④ 验证</text>
<text class="ts" x="550" y="96" text-anchor="middle" dominant-baseline="middle">看指标</text>
<line class="l" x1="605" y1="84" x2="630" y2="84" marker-end="url(#arr)"/>
<rect class="b4" x="630" y="62" width="100" height="44" rx="9"/>
<text class="tb" x="680" y="78" text-anchor="middle" dominant-baseline="middle">⑤ 清理</text>
<text class="ts" x="680" y="96" text-anchor="middle" dominant-baseline="middle">删旧 SP</text>
<line class="ld" x1="550" y1="110" x2="550" y2="134"/>
<line class="ld" x1="550" y1="134" x2="95" y2="134"/>
<line class="la" x1="95" y1="134" x2="95" y2="112" marker-end="url(#arr-a)"/>
<text class="ts" x="322" y="148" text-anchor="middle">失败就用同一个 Savepoint 回滚到旧版本</text>
<rect class="bg" x="40" y="162" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="180" text-anchor="middle" dominant-baseline="middle">没设 UID 时 Flink 按算子位置自动生成，改一行代码就可能错配整个状态</text>
<text class="ts" x="380" y="200" text-anchor="middle" dominant-baseline="middle">--allowNonRestoredState 能跳过不匹配的状态，但那等于默默丢掉它们</text>
</svg>
<figcaption>图 1：升级能不能回退，取决于升级前那一步做没做</figcaption>
</figure>

关键在于**第一步**：升级前那次 `stop-with-savepoint` 决定了后面还有没有退路。省掉它，新版本一旦有问题，旧状态就找不回来了——Checkpoint 虽然也在，但它会被自动清理，格式也不保证跨版本可读。

验证通过之前不要删旧 Savepoint；它是整个升级流程里唯一的回滚凭据。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 2：Savepoint 支撑升级与迁移的标准流程">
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
<figcaption>图 2：Savepoint 支撑升级与迁移的标准流程</figcaption>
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

一次标准的升级，三条命令：

```text
# 1. 停之前先存一份
flink savepoint JOB_ID s3://bucket/savepoints

# 2. 停止作业
flink cancel JOB_ID

# 3. 用新包从 savepoint 起
flink run -s s3://bucket/savepoints/savepoint-xxx new-job.jar
```

更推荐的是把前两步合成一条：

```text
flink stop --savepointPath s3://bucket/savepoints JOB_ID
```

区别在于 `stop-with-savepoint` 会先让 Source 停止读取、把在途数据排空、再做快照，得到的是一个**干净的边界**；而 `savepoint` 加 `cancel` 之间有个窗口，这段时间的数据要靠 Checkpoint 语义去兜。

第三步最容易出事。如果新包在 map 和 reduce 之间插了一个 filter，而这些算子都没设 `uid()`，Flink 自动生成的算子 ID 会因为拓扑变化而改变，恢复时匹配不上旧状态。这时有两种结局：

- 不加 `--allowNonRestoredState`：作业**起不来**，报状态无法映射。这其实是好结局，它拦住了你。
- 加了 `--allowNonRestoredState`：作业**起来了**，但 reduce 的状态是空的，所有累计值从零开始。线上表现是指标突然掉到 0，而日志里只有一行 WARN。

## 深化：Savepoint 用于变更，Checkpoint 用于容错，UID 是兼容性的锚

- 每次升级前做 Savepoint 是低成本的保险。
- 显式 UID 让状态匹配不依赖算子顺序，是长期可维护的关键。
- 恢复能力必须定期演练，否则 SLO 只是纸面承诺。

> [!TIP] Checkpoint 不能替代 Savepoint
> Checkpoint 自动清理且格式可能随版本变化，不适合作为长期升级快照。

## 进阶：没设 uid 的那天，状态去哪了

Flink 恢复状态时，是按**算子 ID** 把 savepoint 里的状态匹配回新作业的算子的：

<figure class="fig">
<svg viewBox="0 0 760 296" class="dg" role="img" aria-label="图 3：插入算子导致自动生成的算子 ID 变化，状态匹配不上">
<text class="th" x="380" y="28" text-anchor="middle">改一行代码，自动生成的算子 ID 全变了</text>
<text class="ts" x="24" y="80" dominant-baseline="middle">升级前</text>
<rect class="b1" x="80" y="62" width="130" height="36" rx="8"/>
<text class="ts" x="145" y="74" text-anchor="middle" dominant-baseline="middle">source</text>
<text class="ts" x="145" y="90" text-anchor="middle" dominant-baseline="middle">ID a1b2</text>
<rect class="b1" x="230" y="62" width="130" height="36" rx="8"/>
<text class="ts" x="295" y="74" text-anchor="middle" dominant-baseline="middle">map</text>
<text class="ts" x="295" y="90" text-anchor="middle" dominant-baseline="middle">ID c3d4</text>
<rect class="b1" x="380" y="62" width="130" height="36" rx="8"/>
<text class="ts" x="445" y="74" text-anchor="middle" dominant-baseline="middle">reduce</text>
<text class="ts" x="445" y="90" text-anchor="middle" dominant-baseline="middle">ID e5f6</text>
<rect class="b1" x="530" y="62" width="130" height="36" rx="8"/>
<text class="ts" x="595" y="74" text-anchor="middle" dominant-baseline="middle">sink</text>
<text class="ts" x="595" y="90" text-anchor="middle" dominant-baseline="middle">ID g7h8</text>
<line class="ld" x1="24" y1="118" x2="736" y2="118"/>
<text class="ts" x="24" y="160" dominant-baseline="middle">升级后</text>
<rect class="b1" x="80" y="142" width="104" height="36" rx="8"/>
<text class="ts" x="132" y="154" text-anchor="middle" dominant-baseline="middle">source</text>
<text class="ts" x="132" y="170" text-anchor="middle" dominant-baseline="middle">ID x9y8</text>
<rect class="b4" x="194" y="142" width="104" height="36" rx="8"/>
<text class="ts" x="246" y="154" text-anchor="middle" dominant-baseline="middle">filter 新增</text>
<text class="ts" x="246" y="170" text-anchor="middle" dominant-baseline="middle">ID m2n3</text>
<rect class="b1" x="308" y="142" width="104" height="36" rx="8"/>
<text class="ts" x="360" y="154" text-anchor="middle" dominant-baseline="middle">map</text>
<text class="ts" x="360" y="170" text-anchor="middle" dominant-baseline="middle">ID p4q5</text>
<rect class="b1" x="422" y="142" width="104" height="36" rx="8"/>
<text class="ts" x="474" y="154" text-anchor="middle" dominant-baseline="middle">reduce</text>
<text class="ts" x="474" y="170" text-anchor="middle" dominant-baseline="middle">ID r6s7</text>
<rect class="b1" x="536" y="142" width="104" height="36" rx="8"/>
<text class="ts" x="588" y="154" text-anchor="middle" dominant-baseline="middle">sink</text>
<text class="ts" x="588" y="170" text-anchor="middle" dominant-baseline="middle">ID t8u9</text>
<text class="ta" x="380" y="200" text-anchor="middle">插入一个算子，后面所有算子的自动 ID 都变了</text>
<text class="ta" x="380" y="226" text-anchor="middle">恢复时匹配不上，状态被当成新算子从零开始</text>
<rect class="bg" x="40" y="240" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="258" text-anchor="middle" dominant-baseline="middle">显式写 uid 之后，算子 ID 由你决定，插算子也不影响匹配</text>
<text class="ts" x="380" y="278" text-anchor="middle" dominant-baseline="middle">allowNonRestoredState 能让作业起来，但它是在默许状态丢失</text>
</svg>
<figcaption>图 3：uid 是状态的身份证，改掉它等于换个人去取行李</figcaption>
</figure>

这个 ID 的来源只有两种：

1. 你显式写了 `uid("order-reduce")`，ID 就是它，和拓扑无关。
2. 你没写，Flink 根据算子在作业图里的位置和上下游关系生成一个 hash。

第二种的问题在于「位置」会变。插入一个算子、改变链路、甚至调换两个 `map` 的顺序，都会让后面算子的自动 hash 改掉。状态还好端端地躺在 savepoint 里，只是没人认领了。

所以生产作业的规矩很简单：**所有有状态的算子都显式设 `uid()`，并且一旦设了就不要改**。uid 是状态的身份证，改 uid 等于换个人去取行李。

还有两件容易一起漏掉的事：

- **状态的数据结构也要兼容。** uid 对上了，但 `ValueState` 里的类型换了、字段类型变了，恢复一样会失败。用 Avro 或 POJO 这类支持 schema 演进的类型，比退化成 Kryo 稳得多。
- **演练要在升级之前做，不是出事之后。** 定期拿生产 savepoint 在预发环境起一次作业，是唯一能提前发现这些问题的办法。真到了要回滚的那一刻才第一次试，基本来不及。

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
