---
level: 深入
tags: [Flink, Exactly-Once, 两阶段提交, 幂等]
summary: Flink 端到端 Exactly-Once：Checkpoint 与两阶段提交的协作
---

# Exactly-Once 与两阶段提交

> [!ABSTRACT] 一句话版本
> - Flink 内部 Exactly-Once 由 Checkpoint 保证；端到端还需要上下游配合。
> - 端到端靠两阶段提交（2PC）或幂等写入实现，两者对下游要求不同。
> - Kafka、数据库、文件系统对 Exactly-Once 的支持方式各不相同。

## 一、三个层次的一致性

| 层次 | 保证范围 | 实现方式 |
| --- | --- | --- |
| 内部 | Flink 算子状态 | Checkpoint + Barrier |
| 端到端 | Source → Flink → Sink | 2PC 或幂等写入 |
| 读取侧 | 下游看到的数据 | 事务可见性 / 幂等覆盖 |

只说「Flink 支持 Exactly-Once」是不完整的，必须说明**哪个环节**。

<figure class="fig">
<svg viewBox="0 0 760 215" class="dg" role="img" aria-label="图 1：端到端精确一次需要 Source、Flink、Sink 三段同时成立">
<text class="th" x="380" y="30" text-anchor="middle">端到端精确一次：三段都成立才成立</text>
<rect class="b1" x="40" y="60" width="200" height="80" rx="9"/>
<text class="th" x="140" y="84" text-anchor="middle">① Source</text>
<text class="ts" x="140" y="108" text-anchor="middle" dominant-baseline="middle">可重放</text>
<text class="ts" x="140" y="128" text-anchor="middle" dominant-baseline="middle">Kafka offset 可回退</text>
<line class="la" x1="240" y1="100" x2="280" y2="100" marker-end="url(#arr-a)"/>
<rect class="b2" x="280" y="60" width="200" height="80" rx="9"/>
<text class="th" x="380" y="84" text-anchor="middle">② Flink</text>
<text class="ts" x="380" y="108" text-anchor="middle" dominant-baseline="middle">状态一致</text>
<text class="ts" x="380" y="128" text-anchor="middle" dominant-baseline="middle">Checkpoint + Barrier</text>
<line class="la" x1="480" y1="100" x2="520" y2="100" marker-end="url(#arr-a)"/>
<rect class="b3" x="520" y="60" width="200" height="80" rx="9"/>
<text class="th" x="620" y="84" text-anchor="middle">③ Sink</text>
<text class="ts" x="620" y="108" text-anchor="middle" dominant-baseline="middle">写入不重复</text>
<text class="ts" x="620" y="128" text-anchor="middle" dominant-baseline="middle">2PC 或幂等 upsert</text>
<rect class="bg" x="40" y="156" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="174" text-anchor="middle" dominant-baseline="middle">任何一段缺失，端到端都不成立——最常见的是 Sink 没做事务或幂等</text>
<text class="ts" x="380" y="194" text-anchor="middle" dominant-baseline="middle">说「Flink 支持 Exactly-Once」时，一定要说清是哪一段</text>
</svg>
<figcaption>图 1：这是一条链，不是一个开关</figcaption>
</figure>

这是一条链，不是一个开关。三段各自要满足的条件不同：

- **Source 可重放**：恢复时能从指定位置重新读取，Kafka 的 offset 回退是典型实现；读完就丢的 Source（如普通 socket）做不到。
- **Flink 状态一致**：靠 Checkpoint + Barrier，这一段是 Flink 自己负责的。
- **Sink 不重复**：靠两阶段提交或幂等写入，需要下游存储配合。

实践中最常缺的是第三段——Flink 侧配了 Exactly-Once，Sink 却是普通的 append 写入，恢复后照样产生重复。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 2：两阶段提交与 Checkpoint 的协作">
<rect class="b1" x="25" y="60" width="150" height="44" rx="9"/>
<rect class="b2" x="200" y="60" width="150" height="44" rx="9"/>
<rect class="b3" x="375" y="60" width="150" height="44" rx="9"/>
<rect class="b5" x="550" y="60" width="185" height="44" rx="9"/>
<line class="l" x1="175" y1="82" x2="200" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="350" y1="82" x2="375" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="525" y1="82" x2="550" y2="82" marker-end="url(#arr)"/>
<text class="ts" x="100" y="73" text-anchor="middle" dominant-baseline="middle">预提交</text>
<text class="ts" x="100" y="92" text-anchor="middle" dominant-baseline="middle">写事务未提交</text>
<text class="ts" x="275" y="73" text-anchor="middle" dominant-baseline="middle">Checkpoint</text>
<text class="ts" x="275" y="92" text-anchor="middle" dominant-baseline="middle">快照完成</text>
<text class="ts" x="450" y="73" text-anchor="middle" dominant-baseline="middle">提交通知</text>
<text class="ts" x="450" y="92" text-anchor="middle" dominant-baseline="middle">JM 确认</text>
<text class="ts" x="642" y="73" text-anchor="middle" dominant-baseline="middle">数据可见</text>
<text class="ts" x="642" y="92" text-anchor="middle" dominant-baseline="middle">下游读取</text>
<rect class="bg" x="20" y="178" width="720" height="24" rx="7"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">事务提交必须以 Checkpoint 成功为前提</text>
</svg>
<figcaption>图 2：两阶段提交与 Checkpoint 的协作</figcaption>
</figure>

## 二、两阶段提交流程

以 Kafka Sink 为例：

1. **预提交**：数据写入 Kafka 事务但未提交，事务与 Checkpoint id 关联。
2. **Checkpoint 完成**：JM 确认快照成功后，通知 Sink 提交事务。
3. **提交**：事务提交，数据对下游可见；失败则回滚未提交事务。

> [!NOTE] 为什么重放不会产生重复
> 恢复时从 Checkpoint 之后重放，旧事务可能已写入但未提交；Flink 用 Checkpoint id 识别并清理这些未完成事务，未提交的数据对下游始终不可见，因此不会重复。

## 三、两种实现路径对比

| 方式 | 原理 | 适用下游 | 代价 |
| --- | --- | --- | --- |
| 两阶段提交 | 事务 + Checkpoint 协调 | Kafka、支持事务的数据库 | 延迟增加，下游需支持事务 |
| 幂等写入 | 重复写同一 key 结果相同 | Redis、支持 upsert 的存储 | 需业务可幂等设计 |

幂等写入更简单，但要求结果可覆盖；追加型日志场景通常必须用 2PC。

## 例子：先明确一致性范围，再选择实现路径

同一个作业，三个 Sink，能做到的一致性完全不同：

| Sink | 有没有事务 | 能不能幂等 | 实际能做到 |
| --- | --- | --- | --- |
| Kafka | 有，事务 + 两阶段提交 | — | **端到端 Exactly-Once** |
| MySQL 结果表 | 有，但不跨 Checkpoint | 有，按主键 upsert | **Exactly-Once（靠幂等）** |
| 第三方 HTTP 接口 | 无 | 无，接口不接受幂等键 | 只能 At-Least-Once |

第三行是真实场景里最常见的：**不是方案选错了，是下游根本不具备条件**。这时诚实的做法是把「可能重复」写进接口契约、让下游去重，而不是在 Flink 侧假装做到了精确一次。

选了 Kafka 事务之后，还有一组参数必须一起算。假设 `checkpointInterval = 60s`，容忍 3 次连续失败：

```text
最坏情况下事务要活着：60s × 3 + 恢复时间（约 90s）≈ 270s
所以 transaction.timeout.ms 必须大于 270s
```

而 broker 端有个上限 `transaction.max.timeout.ms`，默认就是 15 分钟。Flink 侧配得比它大会被 broker 拒绝；配得比实际恢复时间小，则会在恢复时发现事务已经被 broker abort 掉。**两边都要对一遍，这是最容易漏的一步。**

## 深化：内部靠 Checkpoint，端到端靠 2PC 或幂等，缺一不可

- 讨论 Exactly-Once 时必须明确范围：算子内部、端到端还是读取侧。
- 2PC 增加延迟，但对追加型数据最可靠；幂等更轻，但要求语义允许覆盖。
- 恢复时的悬挂事务清理是 2PC 正确性的关键细节。

> [!TIP] 幂等不等于 Exactly-Once
> 幂等是「重复写结果相同」，从外部看等价，但内部可能仍处理多次。

## 进阶：事务活多久，决定了你能恢复多慢

两阶段提交的事务不是瞬时的，它要跨越一整个 Checkpoint 周期：

<figure class="fig">
<svg viewBox="0 0 760 280" class="dg" role="img" aria-label="图 3：事务存活时间与 broker 最长事务时间的冲突">
<text class="th" x="380" y="28" text-anchor="middle">事务活多久，决定了你能恢复多慢</text>
<text class="ts" x="120" y="72" text-anchor="middle">Checkpoint N</text>
<text class="ts" x="300" y="72" text-anchor="middle">Checkpoint N+1</text>
<text class="ts" x="640" y="72" text-anchor="middle">恢复完成</text>
<rect class="b3" x="120" y="86" width="180" height="28" rx="7"/>
<text class="ts" x="210" y="100" text-anchor="middle" dominant-baseline="middle">事务 1：开启到提交</text>
<rect class="b4" x="300" y="122" width="340" height="28" rx="7"/>
<text class="ts" x="470" y="136" text-anchor="middle" dominant-baseline="middle">事务 2：开启后遇到故障，恢复才提交</text>
<rect class="bg" x="300" y="158" width="260" height="24" rx="7"/>
<text class="ts" x="430" y="170" text-anchor="middle" dominant-baseline="middle">broker 允许的最长事务时间</text>
<line class="ld" x1="560" y1="80" x2="560" y2="190"/>
<text class="ta" x="380" y="208" text-anchor="middle">超过这条线，broker 会直接 abort，这段数据就没了</text>
<rect class="bg" x="40" y="222" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="240" text-anchor="middle" dominant-baseline="middle">下界：Checkpoint 间隔 × 可容忍失败次数 + 恢复时间</text>
<text class="ts" x="380" y="260" text-anchor="middle" dominant-baseline="middle">上界：broker 的 transaction.max.timeout.ms，默认 15 分钟</text>
</svg>
<figcaption>图 3：事务超时要从两头夹，算出来下界大于上界就是架构不成立</figcaption>
</figure>

事务在 Checkpoint N 开始时打开，一直到 Checkpoint N+1 完成（pre-commit 之后收到 `notifyCheckpointComplete`）才提交。正常情况下这段时间大约就是一个 Checkpoint 间隔。

出故障时就不一样了。作业在事务打开之后挂掉，这个事务会一直悬在 broker 上，直到作业恢复完成才有人去提交或回滚。如果恢复花的时间超过了 `transaction.max.timeout.ms`，broker 会**主动 abort** 这个事务——那批数据就没了，而作业自己并不会报错，它以为自己提交成功了。

所以这条约束要从两头夹：

- 下界：`transaction.timeout.ms` ≥ Checkpoint 间隔 × 可容忍失败次数 + 恢复时间。
- 上界：`transaction.timeout.ms` ≤ broker 的 `transaction.max.timeout.ms`，默认 15 分钟。

如果算出来下界大于上界，说明架构上就不成立，得往回改：缩短 Checkpoint 间隔、减小状态让恢复更快，或者干脆放弃两阶段提交改走幂等写入。

> [!TIP] 恢复时的悬挂事务
> Flink 的 Kafka Sink 靠 `transactionalIdPrefix` 识别自己的事务。改了这个前缀再启动，旧作业留下的未提交事务就没人认领，会一直悬着直到 broker 超时。换前缀之前要先确认旧事务已经结清。

## 常见坑

1. 只开 Checkpoint 就宣称端到端 Exactly-Once，忽略下游是否支持事务。
2. 在不支持事务的存储上强行套 2PC，导致数据悬挂或丢失。
3. 幂等写入用了非幂等业务键，重复执行产生重复数据。

## 自测题

> [!QUESTION] Flink 的 Exactly-Once 分哪几个层次？
> 算子内部（Checkpoint）、端到端（2PC/幂等）、读取侧（事务可见性）。讨论时必须指明层次。

> [!QUESTION] 两阶段提交为什么依赖 Checkpoint？
> 只有 Checkpoint 成功才提交事务；失败则回滚，从而保证快照状态与外部写入一致。

> [!QUESTION] 幂等写入与 2PC 如何取舍？
> 2PC 可靠但增加延迟、要求下游支持事务；幂等更轻但要求业务结果可覆盖。

> [!QUESTION] 恢复时为什么要清理悬挂事务？
> 重放可能让旧事务处于未提交状态，若不清理会造成数据悬挂或重复提交。
