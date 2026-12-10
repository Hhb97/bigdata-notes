---
level: 进阶
tags: [Flink, DataStream, 算子, 算子链]
summary: DataStream API 与算子链：转换算子、keyBy 语义、算子链合并与禁用场景
---

# DataStream API 与算子链

> [!ABSTRACT] 一句话版本
> - DataStream 是 Flink 最核心的编程抽象：对无界或有界流做转换，得到新的流。
> - keyBy 按 key 分区，是状态计算与窗口的前提；它是数据重分区，不是聚合。
> - 算子链把上下游合并进同一 Task，降低开销，但会改变故障恢复粒度。

## 一、常见算子分类

| 类别 | 算子 | 特点 |
| --- | --- | --- |
| 基础转换 | map、flatMap、filter | 逐条处理，one-to-one |
| 重分区 | keyBy、rebalance、broadcast、union | 改变数据分布 |
| 聚合 | keyBy + sum/reduce/aggregate | 基于 key 的有状态计算 |
| 窗口 | window、windowAll | 把无界流切成有界桶 |
| 连接 | connect、join、coGroup | 多路流合并处理 |
| 侧输出 | sideOutput | 把主流拆成多路 |

> [!TIP] 常见误区
> `keyBy` 只做分区不做聚合；真正的聚合发生在 `sum`/`reduce` 等有状态算子中。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：算子链在 keyBy 处被打断">
<rect class="b1" x="20" y="60" width="130" height="40" rx="9"/>
<rect class="b2" x="175" y="60" width="130" height="40" rx="9"/>
<rect class="b3" x="330" y="60" width="130" height="40" rx="9"/>
<rect class="b5" x="485" y="60" width="130" height="40" rx="9"/>
<rect class="b1" x="640" y="60" width="100" height="40" rx="9"/>
<line class="l" x1="150" y1="80" x2="175" y2="80" marker-end="url(#arr)"/>
<line class="l" x1="305" y1="80" x2="330" y2="80" marker-end="url(#arr)"/>
<line class="l" x1="460" y1="80" x2="485" y2="80" marker-end="url(#arr)"/>
<line class="l" x1="615" y1="80" x2="640" y2="80" marker-end="url(#arr)"/>
<text class="ts" x="85" y="71" text-anchor="middle" dominant-baseline="middle">Source</text>
<text class="ts" x="85" y="90" text-anchor="middle" dominant-baseline="middle">并行度 2</text>
<text class="ts" x="240" y="71" text-anchor="middle" dominant-baseline="middle">map</text>
<text class="ts" x="240" y="90" text-anchor="middle" dominant-baseline="middle">链内合并</text>
<text class="ts" x="395" y="71" text-anchor="middle" dominant-baseline="middle">keyBy</text>
<text class="ts" x="395" y="90" text-anchor="middle" dominant-baseline="middle">shuffle 边界</text>
<text class="ts" x="550" y="71" text-anchor="middle" dominant-baseline="middle">window</text>
<text class="ts" x="550" y="90" text-anchor="middle" dominant-baseline="middle">有状态</text>
<text class="ts" x="690" y="71" text-anchor="middle" dominant-baseline="middle">Sink</text>
<text class="ts" x="690" y="90" text-anchor="middle" dominant-baseline="middle">输出</text>
<rect class="bg" x="20" y="178" width="720" height="24" rx="7"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">keyBy 产生网络 shuffle，是算子链的自然边界</text>
</svg>
<figcaption>图 1：算子链在 keyBy 处被打断</figcaption>
</figure>

## 二、算子链何时形成

形成算子链需要同时满足：上下游并行度相同、数据转发模式为 one-to-one（forward）、链未被显式禁用、算子在同一 Slot 共享组。

`keyBy` 会产生 shuffle，因此会**打断算子链**——它是网络数据交换的边界。理解这一点，就能解释为什么很多性能问题出在 keyBy 之后。

<figure class="fig">
<svg viewBox="0 0 760 250" class="dg" role="img" aria-label="图 2：forward 一对一直连与 keyBy 全连接 shuffle 的对比">
<text class="th" x="380" y="30" text-anchor="middle">forward 一对一直连，keyBy 全连接 shuffle</text>
<text class="th" x="195" y="62" text-anchor="middle">forward</text>
<rect class="b1" x="60" y="80" width="110" height="34" rx="7"/>
<text class="ts" x="115" y="97" text-anchor="middle" dominant-baseline="middle">map-1</text>
<rect class="b1" x="60" y="140" width="110" height="34" rx="7"/>
<text class="ts" x="115" y="157" text-anchor="middle" dominant-baseline="middle">map-2</text>
<line class="la" x1="170" y1="97" x2="230" y2="97" marker-end="url(#arr-a)"/>
<line class="la" x1="170" y1="157" x2="230" y2="157" marker-end="url(#arr-a)"/>
<rect class="b2" x="230" y="80" width="110" height="34" rx="7"/>
<text class="ts" x="285" y="97" text-anchor="middle" dominant-baseline="middle">filter-1</text>
<rect class="b2" x="230" y="140" width="110" height="34" rx="7"/>
<text class="ts" x="285" y="157" text-anchor="middle" dominant-baseline="middle">filter-2</text>
<text class="ts" x="195" y="190" text-anchor="middle">本地转发，无网络</text>
<line class="ld" x1="385" y1="50" x2="385" y2="196"/>
<text class="th" x="565" y="62" text-anchor="middle">keyBy</text>
<rect class="b1" x="430" y="80" width="110" height="34" rx="7"/>
<text class="ts" x="485" y="97" text-anchor="middle" dominant-baseline="middle">map-1</text>
<rect class="b1" x="430" y="140" width="110" height="34" rx="7"/>
<text class="ts" x="485" y="157" text-anchor="middle" dominant-baseline="middle">map-2</text>
<line class="la" x1="540" y1="97" x2="600" y2="97" marker-end="url(#arr-a)"/>
<line class="la" x1="540" y1="97" x2="600" y2="157" marker-end="url(#arr-a)"/>
<line class="la" x1="540" y1="157" x2="600" y2="97" marker-end="url(#arr-a)"/>
<line class="la" x1="540" y1="157" x2="600" y2="157" marker-end="url(#arr-a)"/>
<rect class="b3" x="600" y="80" width="110" height="34" rx="7"/>
<text class="ts" x="655" y="97" text-anchor="middle" dominant-baseline="middle">agg-1</text>
<rect class="b3" x="600" y="140" width="110" height="34" rx="7"/>
<text class="ts" x="655" y="157" text-anchor="middle" dominant-baseline="middle">agg-2</text>
<text class="ts" x="565" y="190" text-anchor="middle">跨网络交换，链被打断</text>
<rect class="bg" x="40" y="204" width="680" height="42" rx="9"/>
<text class="ts" x="380" y="220" text-anchor="middle" dominant-baseline="middle">keyBy 只做重分区，不做聚合——聚合发生在后面的 sum/reduce/aggregate</text>
<text class="ts" x="380" y="238" text-anchor="middle" dominant-baseline="middle">性能问题常出在 keyBy 之后：数据倾斜、网络开销都从这里开始</text>
</svg>
<figcaption>图 2：左边链得起来，右边链不起来——差别只在数据要不要过网络</figcaption>
</figure>

左右两边的差别只有一个：**数据要不要过网络**。forward 模式下，上游第 1 个子任务的数据只流向下游第 1 个子任务，在同一线程里直接传对象引用，所以能合并成链；keyBy 之后每个上游子任务都要把数据按 key 的哈希分发给所有下游子任务，必须序列化、走网络缓冲区。

数据倾斜、反压、序列化开销这几类问题，几乎都集中在 shuffle 边界上。

## 三、什么时候禁用算子链

- 某个算子极重，想独占 Slot 或单独设置并行度。
- 需要把某段逻辑隔离，便于观测其指标与反压。
- 排查问题时想拆分链路定位瓶颈。

用 `disableChaining()`、`startNewChain()` 或全局配置控制。禁用会增加线程与网络开销，不要默认全禁。

## 例子：先判数据分布，再看并行度，最后决定是否成链

把一段很常见的代码画成物理形态：

```text
env.addSource(kafka).setParallelism(6)    // source
   .map(parse).setParallelism(6)          // map
   .keyBy(e -> e.userId)
   .reduce(merge).setParallelism(6)       // reduce
   .filter(x -> x.amount > 0)             // filter，并行度继承 6
   .addSink(ch).setParallelism(2)         // sink
```

逐个边界判断：

| 边界 | 并行度 | 转发方式 | 结果 |
| --- | --- | --- | --- |
| source → map | 6 → 6 | forward | 成链 |
| map → reduce | 6 → 6 | **keyBy（hash 分区）** | 断链，要按 key 重分布 |
| reduce → filter | 6 → 6 | forward | 成链 |
| filter → sink | 6 → 2 | rebalance | 断链，并行度不同 |

成链的结果是三个 Task：`source+map`、`reduce+filter`、`sink`。有两处断链，就有两处序列化与网络传输。

最常见的误判是以为「并行度都是 6 就一定成链」。`keyBy` 的存在和并行度无关——它必须把相同 key 的记录送到同一个子任务，这是**语义要求**，并行度再怎么对齐也省不掉这次 shuffle。

## 深化：keyBy 是分区不是聚合，算子链受并行度与转发模式约束

- 先问「这一步是否改变数据分布」，再决定它是链内还是链间。
- 链能降低序列化与调度开销，但过长的链会让反压传播更难定位。
- 禁用链是排查手段，不是默认优化手段。

> [!TIP] 并行度不同一定不成链
> 算子链要求上下游并行度一致；并行度变化必然引入重分区，链被打断。

## 进阶：断链一次，要付出什么

成链和不成链，差的不是一点点开销：

<figure class="fig">
<svg viewBox="0 0 760 260" class="dg" role="img" aria-label="图 3：算子成链与断链时每条记录经过的路径对比">
<text class="th" x="380" y="28" text-anchor="middle">链断在哪里，序列化就出现在哪里</text>
<text class="ts" x="24" y="80" dominant-baseline="middle">成链</text>
<rect class="b1" x="90" y="62" width="120" height="36" rx="8"/>
<text class="ts" x="150" y="80" text-anchor="middle" dominant-baseline="middle">map</text>
<text class="ts" x="255" y="68" text-anchor="middle">方法调用</text>
<line class="l" x1="212" y1="84" x2="298" y2="84" marker-end="url(#arr)"/>
<rect class="b3" x="300" y="62" width="120" height="36" rx="8"/>
<text class="ts" x="360" y="80" text-anchor="middle" dominant-baseline="middle">filter</text>
<text class="ta" x="560" y="80" text-anchor="middle">同一线程内传引用，0 次序列化</text>
<line class="ld" x1="24" y1="112" x2="736" y2="112"/>
<text class="ts" x="24" y="160" dominant-baseline="middle">未成链</text>
<rect class="b1" x="90" y="142" width="100" height="36" rx="8"/>
<text class="ts" x="140" y="160" text-anchor="middle" dominant-baseline="middle">map</text>
<line class="l" x1="190" y1="160" x2="210" y2="160" marker-end="url(#arr)"/>
<rect class="b2" x="210" y="142" width="96" height="36" rx="8"/>
<text class="ts" x="258" y="160" text-anchor="middle" dominant-baseline="middle">序列化</text>
<line class="l" x1="306" y1="160" x2="326" y2="160" marker-end="url(#arr)"/>
<rect class="b4" x="326" y="142" width="110" height="36" rx="8"/>
<text class="ts" x="381" y="160" text-anchor="middle" dominant-baseline="middle">网络 buffer</text>
<line class="l" x1="436" y1="160" x2="456" y2="160" marker-end="url(#arr)"/>
<rect class="b2" x="456" y="142" width="108" height="36" rx="8"/>
<text class="ts" x="510" y="160" text-anchor="middle" dominant-baseline="middle">反序列化</text>
<line class="l" x1="564" y1="160" x2="584" y2="160" marker-end="url(#arr)"/>
<rect class="b3" x="584" y="142" width="100" height="36" rx="8"/>
<text class="ts" x="634" y="160" text-anchor="middle" dominant-baseline="middle">filter</text>
<text class="ta" x="380" y="196" text-anchor="middle">每条记录都要走一遍，跨 TM 时还要过网络</text>
<rect class="bg" x="40" y="210" width="680" height="44" rx="9"/>
<text class="ts" x="380" y="228" text-anchor="middle" dominant-baseline="middle">keyBy、rebalance、并行度不同，这三种情况都会断链</text>
<text class="ts" x="380" y="248" text-anchor="middle" dominant-baseline="middle">断链不等于错，但每断一次都要为序列化和网络各付一次钱</text>
</svg>
<figcaption>图 3：成链是方法调用，断链是一整套序列化加网络</figcaption>
</figure>

成链时上下游是**同一个线程里的方法调用**，对象直接传引用，没有序列化、没有拷贝、没有网络。断链之后每条记录都要走完整的一套：序列化成字节、写进网络 buffer、（可能跨机器）传输、再反序列化成对象。

这解释了两件事。第一，为什么 `disableChaining()` 要慎用——它换来的是「这个算子能单独看指标」，付出的是整条流的序列化成本。第二，为什么序列化器选型重要：POJO 和 Tuple 有专用序列化器，退化成 Kryo 的类型会慢好几倍，但这个代价只在断链的边界上才付，链内部完全感知不到。

反过来说，如果某个算子确实很重（比如要调外部接口），把它单独拆出来反而是对的：这时它的处理时间远大于序列化开销，而单独成 Task 之后它可以独立扩并行度。**判断标准是两边的量级，不是「链越长越好」。**

## 常见坑

1. 误把 keyBy 当成聚合，导致结果不符合预期。
2. 为了「看起来清晰」禁用所有算子链，性能显著下降。
3. 在 keyBy 后用非 keyed 状态，导致状态无法按 key 隔离。

## 自测题

> [!QUESTION] keyBy 和 sum/reduce 的区别是什么？
> keyBy 只按 key 重分区，不改数据形态；sum/reduce 才是基于 key 的有状态聚合计算。

> [!QUESTION] 算子链形成的条件有哪些？
> 上下游并行度相同、one-to-one 转发、未显式禁用、Slot 共享组一致。

> [!QUESTION] 为什么 keyBy 会打断算子链？
> keyBy 产生跨任务的 shuffle，数据需要经过网络交换，无法在链内本地转发。

> [!QUESTION] 什么时候应该禁用算子链？
> 某算子很重需独占资源、需要单独观测指标、或排查反压需要拆分链路时。
