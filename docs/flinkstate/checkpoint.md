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
| At-Least-Once | 不等齐，可能重复处理 | 最快 | 可能重复，不能保证精确一次 |

<figure class="fig">
<svg viewBox="0 0 760 260" class="dg" role="img" aria-label="图 2：对齐与非对齐 Checkpoint 在多输入通道下的差别">
<text class="th" x="380" y="30" text-anchor="middle">Barrier 对齐：先到的通道要等</text>
<text class="ts" x="40" y="105" dominant-baseline="middle">对齐</text>
<rect class="b1" x="90" y="76" width="130" height="28" rx="6"/>
<text class="ts" x="155" y="90" text-anchor="middle" dominant-baseline="middle">输入1 Barrier 到</text>
<rect class="b4" x="90" y="110" width="130" height="28" rx="6"/>
<text class="ts" x="155" y="124" text-anchor="middle" dominant-baseline="middle">输入2 还没到</text>
<line class="la" x1="220" y1="90" x2="270" y2="96" marker-end="url(#arr-a)"/>
<line class="la" x1="220" y1="124" x2="270" y2="110" marker-end="url(#arr-a)"/>
<rect class="b2" x="270" y="83" width="140" height="38" rx="7"/>
<text class="ts" x="340" y="102" text-anchor="middle" dominant-baseline="middle">阻塞输入1，等齐</text>
<line class="la" x1="410" y1="102" x2="450" y2="102" marker-end="url(#arr-a)"/>
<rect class="b3" x="450" y="83" width="130" height="38" rx="7"/>
<text class="ts" x="515" y="102" text-anchor="middle" dominant-baseline="middle">快照</text>
<text class="ta" x="600" y="95" dominant-baseline="middle">状态小</text>
<text class="ts" x="600" y="113" dominant-baseline="middle">反压时等很久</text>
<text class="ts" x="40" y="175" dominant-baseline="middle">非对齐</text>
<rect class="b1" x="90" y="146" width="130" height="28" rx="6"/>
<text class="ts" x="155" y="160" text-anchor="middle" dominant-baseline="middle">输入1 Barrier 到</text>
<rect class="b4" x="90" y="180" width="130" height="28" rx="6"/>
<text class="ts" x="155" y="194" text-anchor="middle" dominant-baseline="middle">输入2 还没到</text>
<line class="la" x1="220" y1="160" x2="270" y2="166" marker-end="url(#arr-a)"/>
<line class="la" x1="220" y1="194" x2="270" y2="180" marker-end="url(#arr-a)"/>
<rect class="b5" x="270" y="153" width="140" height="38" rx="7"/>
<text class="ts" x="340" y="172" text-anchor="middle" dominant-baseline="middle">缓存在途数据</text>
<line class="la" x1="410" y1="172" x2="450" y2="172" marker-end="url(#arr-a)"/>
<rect class="b3" x="450" y="153" width="130" height="38" rx="7"/>
<text class="ts" x="515" y="172" text-anchor="middle" dominant-baseline="middle">立刻快照</text>
<text class="ta" x="600" y="165" dominant-baseline="middle">反压下更快</text>
<text class="ts" x="600" y="183" dominant-baseline="middle">状态含缓存，更大</text>
<rect class="bg" x="40" y="216" width="680" height="42" rx="9"/>
<text class="ts" x="380" y="232" text-anchor="middle" dominant-baseline="middle">对齐让快照只含「算子状态」；非对齐把「在途数据」也存进快照</text>
<text class="ts" x="380" y="250" text-anchor="middle" dominant-baseline="middle">所以反压严重时开非对齐能让 Checkpoint 成功，代价是快照变大、恢复变慢</text>
</svg>
<figcaption>图 2：非对齐不是"更好"，是用快照体积换完成率</figcaption>
</figure>

对齐的代价出现在**反压**时：某个输入通道变慢，Barrier 迟迟不到，先到的通道就一直被阻塞，Checkpoint 时间被拉长甚至超时失败。

非对齐的做法是不等了——把「已经越过 Barrier 但还没处理」的在途数据一并存进快照。快照因此变大、恢复变慢，但能在反压下顺利完成。

> [!TIP] 什么时候开非对齐
> 反压导致 Checkpoint 频繁超时，且已经确认瓶颈短期内解决不了时再开。它治的是「快照做不完」，不治反压本身。

## 三、关键参数与失败处理

- `checkpointInterval`：太短开销大，太长恢复慢；通常几十秒到几分钟。
- `checkpointTimeout`：超时未完成的 Checkpoint 被丢弃。
- `minPauseBetweenCheckpoints`：避免 Checkpoint 过于密集影响正常处理。
- `maxConcurrentCheckpoints`：一般设为 1，避免快照之间互相拖慢。

失败时 Flink 会回滚到最近一次**成功**的 Checkpoint，并重放该 Checkpoint 之后的数据。

## 例子：Barrier 是机制，对齐是语义，参数是权衡

一组看起来很正常的参数，算一下它的实际行为：

```text
checkpointInterval          = 60s
minPauseBetweenCheckpoints  = 30s
checkpointTimeout           = 120s
tolerableFailureNumber      = 3
```

UI 上看到一次 Checkpoint 实际耗时 45 秒，拆开是：Start Delay 2s + Alignment 3s + Sync 2s + Async 38s。

关键推论：**实际间隔不是 60 秒**。`minPause` 要求上一次结束到下一次开始至少隔 30 秒，于是

```text
实际间隔 = max(interval, duration + minPause)
         = max(60, 45 + 30) = 75s
```

配了 60 秒，实际是 75 秒一次。按「60 秒一次」去估算故障后的重放量，会少估四分之一。

再看超时：45 秒离 120 秒还有余量，但 Async 那 38 秒是随状态增长的。状态翻三倍，Async 就可能到 110 秒，离超时只差一步；连续失败 3 次（`tolerableFailureNumber`）作业就会被判失败并重启。所以真正该盯的指标不是「这次成没成」，而是 **Async 耗时的增长趋势**。

## 深化：Barrier 切分数据流，对齐保证一致，快照落到持久存储

- Exactly-Once 的代价是对齐等待，反压严重时考虑非对齐模式。
- Checkpoint 间隔是恢复速度与运行时开销的权衡。
- 失败回滚后会重放数据，因此下游必须能处理重复或参与两阶段提交。

> [!TIP] Checkpoint 成功不等于数据零重复
> 只有配合支持事务的下游与两阶段提交，端到端才能做到 Exactly-Once。

## 进阶：Checkpoint 慢，四段里只有一段是你想的那个

Flink UI 的 Checkpoint 详情页把一次快照拆成四段，每一段慢对应完全不同的原因：

<figure class="fig">
<svg viewBox="0 0 760 310" class="dg" role="img" aria-label="图 3：Checkpoint 四个阶段各自变慢时对应的原因">
<text class="th" x="380" y="28" text-anchor="middle">Checkpoint 慢，先看哪一段长</text>
<rect class="b1" x="30" y="58" width="190" height="36" rx="8"/>
<text class="ts" x="125" y="76" text-anchor="middle" dominant-baseline="middle">Start Delay</text>
<text class="ta" x="240" y="81">barrier 排在数据后面 —— 典型反压</text>
<rect class="b2" x="30" y="102" width="190" height="36" rx="8"/>
<text class="ts" x="125" y="120" text-anchor="middle" dominant-baseline="middle">Alignment</text>
<text class="ta" x="240" y="125">多路输入进度差得多 —— 倾斜或某路慢</text>
<rect class="b3" x="30" y="146" width="190" height="36" rx="8"/>
<text class="ts" x="125" y="164" text-anchor="middle" dominant-baseline="middle">Sync</text>
<text class="ta" x="240" y="169">同步快照阶段长 —— 自定义状态或 timer 多</text>
<rect class="b5" x="30" y="190" width="190" height="36" rx="8"/>
<text class="ts" x="125" y="208" text-anchor="middle" dominant-baseline="middle">Async</text>
<text class="ta" x="240" y="213">状态上传慢 —— 状态太大或带宽不够</text>
<text class="ta" x="380" y="248" text-anchor="middle">四段对应四类原因，只调 timeout 一段都治不了</text>
<rect class="bg" x="40" y="262" width="680" height="44" rx="9"/>
<text class="ts" x="380" y="280" text-anchor="middle" dominant-baseline="middle">该盯的不是「这次成没成」，是 Async 耗时的增长趋势</text>
<text class="ts" x="380" y="300" text-anchor="middle" dominant-baseline="middle">它贴着 timeout 爬上来的那天，作业就会连续失败然后重启</text>
</svg>
<figcaption>图 3：四段的解法完全不重叠，调超时相当于把体温计调高</figcaption>
</figure>

**Start Delay 长**说明 barrier 从进入算子到被处理之间等了很久。barrier 是跟在数据后面排队的，算子忙不过来时它就排在队尾——这一段长，几乎等同于说「这里有反压」。调 Checkpoint 参数没用，要去找瓶颈算子。

**Alignment 长**说明多个输入通道的进度差得多：某一路数据多、某一路慢，快的那路要缓冲着等慢的那路。这通常是数据倾斜，或者上游某个并行实例被拖住了。非对齐 Checkpoint 可以绕开这一段，代价是把 in-flight 数据也写进快照，快照会变大。

**Sync 长**是算子同步阶段的活：刷写缓冲、处理 timer、执行自定义的 `snapshotState()`。大量 timer，或者在 `snapshotState()` 里做重活，这一段就会鼓起来。

**Async 长**是状态上传：状态太大，或者远端存储带宽不够、小文件太多。增量 Checkpoint 能减少每次的上传量，但减不了第一次。

把这四段分开看，是因为**它们的解法完全不重叠**。只调 `checkpointTimeout` 相当于把体温计调高，哪一段都不治。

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
