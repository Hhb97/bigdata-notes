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
<svg viewBox="0 0 760 215" class="dg" role="img" aria-label="图 2：端到端精确一次需要 Source、Flink、Sink 三段同时成立">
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
<figcaption>图 2：这是一条链，不是一个开关</figcaption>
</figure>

这是一条链，不是一个开关。三段各自要满足的条件不同：

- **Source 可重放**：恢复时能从指定位置重新读取，Kafka 的 offset 回退是典型实现；读完就丢的 Source（如普通 socket）做不到。
- **Flink 状态一致**：靠 Checkpoint + Barrier，这一段是 Flink 自己负责的。
- **Sink 不重复**：靠两阶段提交或幂等写入，需要下游存储配合。

实践中最常缺的是第三段——Flink 侧配了 Exactly-Once，Sink 却是普通的 append 写入，恢复后照样产生重复。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：两阶段提交与 Checkpoint 的协作">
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
<figcaption>图 1：两阶段提交与 Checkpoint 的协作</figcaption>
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

这是所有端到端一致性讨论的前提，也是面试中最容易被追问的点。

## 深化：内部靠 Checkpoint，端到端靠 2PC 或幂等，缺一不可

- 讨论 Exactly-Once 时必须明确范围：算子内部、端到端还是读取侧。
- 2PC 增加延迟，但对追加型数据最可靠；幂等更轻，但要求语义允许覆盖。
- 恢复时的悬挂事务清理是 2PC 正确性的关键细节。

> [!TIP] 幂等不等于 Exactly-Once
> 幂等是「重复写结果相同」，从外部看等价，但内部可能仍处理多次。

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
