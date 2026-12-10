---
level: 深入
tags: [Flink, 反压, 并行度, 性能调优]
summary: Flink 并行度、反压与性能调优：定位瓶颈的系统方法
---

# 并行度、反压与性能调优

> [!ABSTRACT] 一句话版本
> - 并行度决定算子并发能力；不是越大越好，受 Slot、下游吞吐与数据倾斜约束。
> - 反压是下游处理慢导致上游被阻塞的现象，本质是整个链路的最慢环节。
> - 调优前先定位瓶颈：看反压、繁忙度、GC、状态大小，再动手调参。

## 一、并行度设计

并行度受三层约束：

1. **集群层**：总 Slot 数决定上限。
2. **算子层**：Source 并行度受分区数限制（如 Kafka 分区数）。
3. **数据层**：keyBy 后的热点 key 会让部分子任务成为瓶颈，加并行度无效。

> [!TIP] Source 并行度
> Kafka Source 并行度通常不超过分区数，否则部分并行实例空闲。需要更高并发时先增加分区数。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：沿数据流逐段定位反压源头">
<rect class="b1" x="20" y="60" width="150" height="44" rx="9"/>
<rect class="b2" x="195" y="60" width="150" height="44" rx="9"/>
<rect class="b3" x="370" y="60" width="150" height="44" rx="9"/>
<rect class="b5" x="545" y="60" width="195" height="44" rx="9"/>
<line class="l" x1="170" y1="82" x2="195" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="345" y1="82" x2="370" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="520" y1="82" x2="545" y2="82" marker-end="url(#arr)"/>
<text class="ts" x="95" y="73" text-anchor="middle" dominant-baseline="middle">Source</text>
<text class="ts" x="95" y="92" text-anchor="middle" dominant-baseline="middle">看分区数</text>
<text class="ts" x="270" y="73" text-anchor="middle" dominant-baseline="middle">map/filter</text>
<text class="ts" x="270" y="92" text-anchor="middle" dominant-baseline="middle">看 CPU</text>
<text class="ts" x="445" y="73" text-anchor="middle" dominant-baseline="middle">keyBy 聚合</text>
<text class="ts" x="445" y="92" text-anchor="middle" dominant-baseline="middle">看倾斜</text>
<text class="ts" x="642" y="73" text-anchor="middle" dominant-baseline="middle">Sink</text>
<text class="ts" x="642" y="92" text-anchor="middle" dominant-baseline="middle">看下游写入</text>
<rect class="bg" x="20" y="178" width="720" height="24" rx="7"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">反压源头是最慢的算子，优化它比全局调参更有效</text>
</svg>
<figcaption>图 1：沿数据流逐段定位反压源头</figcaption>
</figure>

## 二、反压的定位与处理

反压（backpressure）表示下游无法及时消费，上游被阻塞。定位方法：

- Web UI 的 BackPressure 视图，看哪个算子处于 HIGH 忙。
- 观察各算子的 busyTimeMsPerSecond，找出最忙的子任务。
- 检查是否存在数据倾斜（某些子任务处理量远超其他）。

处理手段：提升瓶颈算子并行度、优化热点 key（加盐/两阶段聚合）、优化状态访问、扩容资源。

<figure class="fig">
<svg viewBox="0 0 760 240" class="dg" role="img" aria-label="图 2：反压从下游向上游传播，瓶颈在最忙的算子">
<text class="th" x="380" y="30" text-anchor="middle">反压从下游往上游传，根因在最下游那个忙的</text>
<rect class="b2" x="40" y="66" width="150" height="44" rx="9"/>
<text class="tb" x="115" y="82" text-anchor="middle" dominant-baseline="middle">Source</text>
<text class="ts" x="115" y="100" text-anchor="middle" dominant-baseline="middle">busy 30%</text>
<line class="l" x1="190" y1="88" x2="215" y2="88" marker-end="url(#arr)"/>
<rect class="b2" x="215" y="66" width="150" height="44" rx="9"/>
<text class="tb" x="290" y="82" text-anchor="middle" dominant-baseline="middle">map</text>
<text class="ts" x="290" y="100" text-anchor="middle" dominant-baseline="middle">busy 40%</text>
<line class="l" x1="365" y1="88" x2="390" y2="88" marker-end="url(#arr)"/>
<rect class="b4" x="390" y="66" width="150" height="44" rx="9"/>
<text class="tb" x="465" y="82" text-anchor="middle" dominant-baseline="middle">window</text>
<text class="ts" x="465" y="100" text-anchor="middle" dominant-baseline="middle">busy 95%</text>
<line class="l" x1="540" y1="88" x2="565" y2="88" marker-end="url(#arr)"/>
<rect class="b1" x="565" y="66" width="155" height="44" rx="9"/>
<text class="tb" x="642" y="82" text-anchor="middle" dominant-baseline="middle">Sink</text>
<text class="ts" x="642" y="100" text-anchor="middle" dominant-baseline="middle">busy 20%</text>
<line class="la" x1="465" y1="122" x2="115" y2="122" marker-end="url(#arr-a)"/>
<text class="ts" x="290" y="140" text-anchor="middle">反压沿这个方向传播</text>
<text class="ta" x="465" y="156" text-anchor="middle">瓶颈在这里</text>
<rect class="bg" x="40" y="176" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="194" text-anchor="middle" dominant-baseline="middle">Web UI 看到 Source 反压「高」，但该改的是 window，不是 Source</text>
<text class="ts" x="380" y="214" text-anchor="middle" dominant-baseline="middle">找 busyTimeMsPerSecond 最高的那个算子，那才是真瓶颈</text>
</svg>
<figcaption>图 2：报警的是上游，该治的是下游</figcaption>
</figure>

**反压是从下游往上游传的，所以报警的位置和该治的位置不是同一个。** 图里 window 算子 busy 95% 处理不过来，它的输入缓冲被占满，上游 map 写不进去也被阻塞，再往上 Source 也停了——Web UI 上 Source 显示反压「高」，但改 Source 的并行度毫无用处。

定位的正确顺序是：沿着链路往下游找，**第一个 `busyTimeMsPerSecond` 接近 1000 而下游不反压的算子**，就是真正的瓶颈。

## 三、常见性能问题与对策

| 现象 | 可能原因 | 对策 |
| --- | --- | --- |
| Checkpoint 频繁超时 | 反压严重、状态过大 | 优化瓶颈、非对齐 Checkpoint、增量快照 |
| 延迟逐步升高 | 状态膨胀、GC 压力大 | TTL、RocksDB 调优、堆外内存 |
| 部分子任务特别慢 | 数据倾斜 | key 加盐、两阶段聚合 |
| 吞吐上不去 | Source 分区不足、串行段 | 增加分区、消除不必要的链断开 |

## 例子：沿数据流找最慢算子，优先处理倾斜与下游 IO

反压的定位不靠猜，Flink UI 上两个指标就够了：`busyTimeMsPerSecond`（一秒里有多少毫秒在干活）和 `backPressuredTimeMsPerSecond`（一秒里有多少毫秒在被下游堵着）。

一个真实作业的读数：

| 算子 | busyTime | backPressuredTime | 判读 |
| --- | --- | --- | --- |
| Source | 120 | 870 | 被下游顶住，自己很闲 |
| map 解析 | 150 | 840 | 同上 |
| **查维表** | **980** | **10** | **瓶颈在这里** |
| sink 写 ClickHouse | 200 | 0 | 很闲 |

规律很简单：**沿着数据流往下找，第一个「busy 高、backPressured 低」的算子就是瓶颈**。它上游的所有算子都在被它堵着，它下游的所有算子都在挨饿。

找到之后先算一笔账。查维表是同步调用，单次 RT 5 ms，并行度 8：

```text
吞吐上限 = 8 / 0.005 s = 1600 条/秒
```

而上游进来 2 万条/秒，差了 12 倍——这种差距下，调 Checkpoint 参数一点用都没有。

三种改法：

1. **加并行度**：8 调到 64，上限到 1.28 万条/秒。线性见效，但要 64 个 Slot，数据库也要扛 64 条并发连接。
2. **改异步 IO**：`AsyncDataStream.unorderedWait`，capacity 配 100，一个并行实例同时压 100 个在途请求。上限一下到十万级，而 Slot 数不变。
3. **加缓存**：维表命中率 90% 的话，真正打到数据库的请求直接降一个数量级。

多数情况下 2 和 3 一起上，1 根本用不着。这就是「先找最慢环节，再调对应参数」的价值：**同样的效果，一个要 64 倍资源，一个不要**。

## 深化：先找最慢环节，再调对应参数，别全局盲调

- 反压是现象，根因通常是某个算子慢或数据倾斜。
- 并行度受分区数与热点 key 限制，盲目加大会浪费资源。
- Checkpoint 超时往往是反压的连锁反应，先解决瓶颈。

> [!TIP] 反压不等于 CPU 高
> 反压也可能来自 IO 等待（写库慢、网络慢），此时 CPU 可能很低。

## 进阶：并行度不是越大越好，它有三个天花板

加并行度是最容易想到的办法，也最容易白加：

<figure class="fig">
<svg viewBox="0 0 760 280" class="dg" role="img" aria-label="图 3：并行度的三个天花板">
<text class="th" x="380" y="28" text-anchor="middle">加并行度之前，先看撞到的是哪个天花板</text>
<rect class="b1" x="40" y="62" width="200" height="34" rx="8"/>
<text class="ts" x="140" y="79" text-anchor="middle" dominant-baseline="middle">Source 的分区数</text>
<text class="ta" x="260" y="84">48 个分区，再多的实例只能空转</text>
<rect class="b3" x="40" y="108" width="200" height="34" rx="8"/>
<text class="ts" x="140" y="125" text-anchor="middle" dominant-baseline="middle">热点 key 的数量</text>
<text class="ta" x="260" y="130">一个 key 只能落一个子任务，加人分不走</text>
<rect class="b4" x="40" y="154" width="200" height="34" rx="8"/>
<text class="ts" x="140" y="171" text-anchor="middle" dominant-baseline="middle">下游能接的连接数</text>
<text class="ta" x="260" y="176">每个实例一条连接，数据库先被打爆</text>
<text class="ta" x="380" y="212" text-anchor="middle">有效并行度 = 三个天花板里最低的那个</text>
<rect class="bg" x="40" y="226" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="244" text-anchor="middle" dominant-baseline="middle">超过它再加并行度，只会多占 Slot，吞吐一点不涨</text>
<text class="ts" x="380" y="264" text-anchor="middle" dominant-baseline="middle">真要突破，得先改分区数、打散热点，或者给下游加连接池</text>
</svg>
<figcaption>图 3：扩容之前先回答一个问题——现在撞的是哪一个</figcaption>
</figure>

**一、Source 的分区数。** Kafka 48 个分区，Source 并行度配 64，多出来的 16 个实例一条数据都读不到，纯占 Slot。而且它们还会让 Watermark 出问题——没有数据的实例不推进水位，整个作业的时间都会被它们拖住，除非配了 `withIdleness`。

**二、热点 key 的数量。** `keyBy` 之后，同一个 key 的所有数据必然落在同一个子任务上。如果 80% 的流量集中在一个 key 上，并行度从 8 加到 80，那个倒霉的子任务还是要处理 80% 的数据。这时加并行度不但没用，还让另外 79 个实例闲着占资源。

**三、下游能接的连接数。** 每个 Sink 子任务通常持有自己的连接。并行度 200 意味着数据库上 200 条连接，而很多生产库的连接数上限本来就只有几百——瓶颈于是从 Flink 转移到了数据库，而且是以数据库被打爆的形式转移的。

所以扩容前先回答：现在撞的是哪一个？

- 撞分区数 → 先扩分区（注意会打乱 key 的归属）。
- 撞热点 key → 加盐打散做两阶段聚合，或者把热点单独旁路。
- 撞连接数 → 用连接池、批量写入，或者在 Sink 前先 keyBy 收敛并发。

这三条都处理完还不够快，加并行度才会真正见效。

## 常见坑

1. 看到延迟高就全局加并行度，忽略热点 key 与下游瓶颈。
2. Source 并行度设得远超 Kafka 分区数，资源浪费。
3. Checkpoint 超时就调大 timeout，不解决根本反压。

## 自测题

> [!QUESTION] 反压的本质是什么？如何定位？
> 下游处理慢导致上游阻塞，根因是链路最慢环节。通过 BackPressure 视图与 busyTimeMsPerSecond 找到忙的算子，并检查数据倾斜。

> [!QUESTION] 为什么并行度不是越大越好？
> 受总 Slot、Source 分区数与热点 key 限制；超过分区数的并行实例空闲，热点 key 场景下加并行度无效。

> [!QUESTION] 数据倾斜有什么典型解法？
> 对热点 key 加盐打散后两阶段聚合，或单独的旁路处理热点数据。

> [!QUESTION] Checkpoint 频繁超时通常说明什么？
> 常说明反压严重或状态过大；应优先解决瓶颈算子、使用非对齐或增量 Checkpoint，而不是单纯增大超时。
