---
level: 深入
tags: [Flink, 窗口, 触发器, 迟到数据]
summary: Flink 窗口、触发器与允许延迟：滚动/滑动/会话窗口与增量计算
---

# 窗口、触发器与允许延迟

> [!ABSTRACT] 一句话版本
> - 窗口把无界流切成有界桶，是流上聚合的核心抽象。
> - 滚动窗口不重叠、滑动窗口重叠、会话窗口按活跃间隔切分。
> - 触发器决定何时输出，允许延迟决定输出后还能不能修正。

## 一、三类窗口对比

| 窗口 | 划分方式 | 特点 | 场景 |
| --- | --- | --- | --- |
| 滚动 Tumbling | 固定长度、不重叠 | 每个元素属于一个窗口 | 每分钟 PV |
| 滑动 Sliding | 固定长度、有重叠 | 一个元素可属多个窗口 | 最近 5 分钟每 1 分钟统计 |
| 会话 Session | 按空闲 gap 切分 | 长度不固定 | 用户行为会话分析 |

**全局窗口（GlobalWindow）**需要自定义触发器才会输出，是 CEP 等场景的基础。

<figure class="fig">
<svg viewBox="0 0 760 280" class="dg" role="img" aria-label="图 2：滚动、滑动与会话窗口对同一条流的不同切分">
<text class="th" x="380" y="30" text-anchor="middle">同一条流，三种窗口切出来的桶不一样</text>
<text class="ts" x="40" y="66" dominant-baseline="middle">滚动 5min</text>
<rect class="b1" x="150" y="52" width="140" height="28" rx="7"/>
<text class="ts" x="220" y="66" text-anchor="middle" dominant-baseline="middle">[0,5)</text>
<rect class="b1" x="295" y="52" width="140" height="28" rx="7"/>
<text class="ts" x="365" y="66" text-anchor="middle" dominant-baseline="middle">[5,10)</text>
<rect class="b1" x="440" y="52" width="140" height="28" rx="7"/>
<text class="ts" x="510" y="66" text-anchor="middle" dominant-baseline="middle">[10,15)</text>
<text class="ts" x="595" y="66" dominant-baseline="middle">不重叠，元素只属一个</text>
<text class="ts" x="40" y="131" dominant-baseline="middle">滑动 5/1min</text>
<rect class="b3" x="150" y="96" width="140" height="22" rx="6"/>
<text class="ts" x="220" y="107" text-anchor="middle" dominant-baseline="middle">[0,5)</text>
<rect class="b3" x="208" y="120" width="140" height="22" rx="6"/>
<text class="ts" x="278" y="131" text-anchor="middle" dominant-baseline="middle">[2,7)</text>
<rect class="b3" x="266" y="144" width="140" height="22" rx="6"/>
<text class="ts" x="336" y="155" text-anchor="middle" dominant-baseline="middle">[4,9)</text>
<text class="ts" x="440" y="131" dominant-baseline="middle">重叠，一个元素属多个窗口</text>
<text class="ts" x="40" y="197" dominant-baseline="middle">会话 gap=2min</text>
<rect class="b5" x="150" y="182" width="120" height="30" rx="7"/>
<text class="ts" x="210" y="197" text-anchor="middle" dominant-baseline="middle">会话 A</text>
<text class="ts" x="305" y="178" text-anchor="middle">gap</text>
<line class="ld" x1="275" y1="197" x2="335" y2="197"/>
<rect class="b5" x="340" y="182" width="170" height="30" rx="7"/>
<text class="ts" x="425" y="197" text-anchor="middle" dominant-baseline="middle">会话 B</text>
<text class="ts" x="530" y="197" dominant-baseline="middle">长度由活跃间隔决定</text>
<rect class="bg" x="40" y="222" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="240" text-anchor="middle" dominant-baseline="middle">滑动步长越小，窗口数越多——计算量与重叠度成正比</text>
<text class="ts" x="380" y="260" text-anchor="middle" dominant-baseline="middle">会话窗口长度不固定，状态何时清理取决于数据，容量更难预估</text>
</svg>
<figcaption>图 2：滑动窗口的那三条错开的条，就是"一个元素属于多个窗口"</figcaption>
</figure>

图里滑动窗口那三条错开的条，就是「一个元素属于多个窗口」的直观样子：窗口长度 5 分钟、步长 1 分钟时，每条数据会被放进 5 个窗口，计算量和状态都是滚动窗口的 5 倍。

会话窗口的麻烦在于**长度由数据决定**：一个一直活跃的用户，会话可能持续数小时不关闭，状态也就一直留着。做容量评估时要按最坏情况估，不能按平均会话长度。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：窗口计算的四个组件">
<rect class="b1" x="20" y="60" width="140" height="40" rx="9"/>
<rect class="b2" x="185" y="60" width="140" height="40" rx="9"/>
<rect class="b3" x="350" y="60" width="140" height="40" rx="9"/>
<rect class="b5" x="515" y="60" width="140" height="40" rx="9"/>
<rect class="b1" x="680" y="60" width="60" height="40" rx="9"/>
<line class="l" x1="160" y1="80" x2="185" y2="80" marker-end="url(#arr)"/>
<line class="l" x1="325" y1="80" x2="350" y2="80" marker-end="url(#arr)"/>
<line class="l" x1="490" y1="80" x2="515" y2="80" marker-end="url(#arr)"/>
<line class="l" x1="655" y1="80" x2="680" y2="80" marker-end="url(#arr)"/>
<text class="ts" x="90" y="71" text-anchor="middle" dominant-baseline="middle">数据流</text>
<text class="ts" x="90" y="90" text-anchor="middle" dominant-baseline="middle">持续到达</text>
<text class="ts" x="255" y="71" text-anchor="middle" dominant-baseline="middle">Assigner</text>
<text class="ts" x="255" y="90" text-anchor="middle" dominant-baseline="middle">分配窗口</text>
<text class="ts" x="420" y="71" text-anchor="middle" dominant-baseline="middle">Trigger</text>
<text class="ts" x="420" y="90" text-anchor="middle" dominant-baseline="middle">判断触发</text>
<text class="ts" x="585" y="71" text-anchor="middle" dominant-baseline="middle">函数</text>
<text class="ts" x="585" y="90" text-anchor="middle" dominant-baseline="middle">增量聚合</text>
<text class="ts" x="710" y="71" text-anchor="middle" dominant-baseline="middle">Sink</text>
<text class="ts" x="710" y="90" text-anchor="middle" dominant-baseline="middle">输出</text>
<rect class="bg" x="20" y="178" width="720" height="24" rx="7"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">Assigner 决定归属，Trigger 决定时机，函数决定结果</text>
</svg>
<figcaption>图 1：窗口计算的四个组件</figcaption>
</figure>

## 二、窗口的组成部分

一个完整的窗口计算包含：

1. **WindowAssigner**：决定元素进哪个窗口。
2. **Trigger**：决定窗口何时触发计算（如 `EventTimeTrigger`）。
3. **Evictor**（可选）：触发前移除部分元素，如保留最后 N 条。
4. **窗口函数**：增量聚合（`reduce`/`aggregate`）或全量处理（`process`）。

> [!TIP] 优先增量聚合
> `aggregate` 只保留聚合状态，内存占用低；`process` 保留全部元素，适合需要访问明细的逻辑。能用增量就别用全量。

## 三、触发器与自定义

触发器返回三种结果：`CONTINUE`（继续等待）、`FIRE`（输出结果但保留窗口）、`PURGE`（输出结果并清理窗口）。

典型用法：`ProcessingTimeTrigger` + `EventTimeTrigger` 组合，实现「准时按事件时间输出，超时按处理时间兜底」。自定义触发器能实现「达到 N 条就提前输出」这类业务需求。

## 例子：窗口是流上聚合的核心抽象，理解组件比记住 API 更重要

算一次状态，比记十个 API 管用。场景：按用户统计最近 1 小时成交额，每分钟输出一次。

```text
.keyBy(userId)
.window(SlidingEventTimeWindows.of(Time.hours(1), Time.minutes(1)))
```

滑动窗口的关键数字是 **size / slide = 60 分钟 / 1 分钟 = 60**：每一条数据同时属于 60 个窗口，也就是要被写进 60 份窗口状态。

假设活跃用户 10 万，每个 key 在一个窗口里的累加器是 100 字节：

```text
单窗口状态 = 10 万 × 100 B     = 10 MB
总状态     = 10 MB × 60 个窗口 = 600 MB
```

600 MB 还能接受。但如果换成 `ProcessWindowFunction` 缓存原始元素，假设每个用户每小时 50 条、每条 200 字节：

```text
单窗口状态 = 10 万 × 50 × 200 B = 1 GB
总状态     = 1 GB × 60 个窗口   = 60 GB
```

从 600 MB 到 60 GB，差了一百倍，而业务需求一字没变。差别只在于用的是增量聚合还是全量缓存。

## 深化：Assigner 定归属，Trigger 定时机，函数定结果

- 窗口不是「等数据满了再算」，而是由触发器在合适时机输出。
- 增量聚合状态小、性能好，是首选；全量处理用于必须看明细的场景。
- 允许延迟让窗口结果可修正，但代价是状态保留更久。

> [!TIP] 滑动窗口元素会重复归属
> 同一个元素会进入多个重叠窗口，计算量与窗口重叠度成正比。

## 进阶：增量聚合与全量缓存，状态差一百倍

上面那两个数字的来源，画出来是这样：

<figure class="fig">
<svg viewBox="0 0 760 300" class="dg" role="img" aria-label="图 3：增量聚合与全量缓存两种窗口函数的状态占用对比">
<text class="th" x="380" y="28" text-anchor="middle">同一个窗口，两种函数，状态差一百倍</text>
<rect class="bg" x="30" y="52" width="340" height="150" rx="10"/>
<text class="th" x="200" y="74" text-anchor="middle">增量：ReduceFunction</text>
<rect class="b1" x="55" y="96" width="40" height="26" rx="6"/>
<text class="ts" x="75" y="109" text-anchor="middle" dominant-baseline="middle">e1</text>
<rect class="b1" x="105" y="96" width="40" height="26" rx="6"/>
<text class="ts" x="125" y="109" text-anchor="middle" dominant-baseline="middle">e2</text>
<rect class="b1" x="155" y="96" width="40" height="26" rx="6"/>
<text class="ts" x="175" y="109" text-anchor="middle" dominant-baseline="middle">e3</text>
<line class="la" x1="198" y1="109" x2="236" y2="109" marker-end="url(#arr-a)"/>
<rect class="b3" x="240" y="92" width="110" height="34" rx="7"/>
<text class="ts" x="295" y="109" text-anchor="middle" dominant-baseline="middle">只留 1 个值</text>
<text class="ts" x="200" y="152" text-anchor="middle">每来一条就合并，窗口里只留一个值</text>
<text class="ts" x="200" y="178" text-anchor="middle">状态约等于 key 数 × 1 个累加器</text>
<rect class="bg" x="390" y="52" width="340" height="150" rx="10"/>
<text class="th" x="560" y="74" text-anchor="middle">全量：ProcessWindowFunction</text>
<rect class="b4" x="415" y="92" width="290" height="34" rx="7"/>
<text class="ts" x="560" y="109" text-anchor="middle" dominant-baseline="middle">缓存全部元素，直到窗口触发</text>
<text class="ts" x="560" y="152" text-anchor="middle">窗口没触发之前，一条都不能丢</text>
<text class="ts" x="560" y="178" text-anchor="middle">状态约等于 key 数 × 窗口内元素数</text>
<text class="ta" x="380" y="222" text-anchor="middle">滑动窗口再乘一次：size / slide = 60，状态直接乘 60</text>
<rect class="bg" x="40" y="240" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="258" text-anchor="middle" dominant-baseline="middle">600 MB 和 60 GB 的区别，只在于用增量聚合还是全量缓存</text>
<text class="ts" x="380" y="278" text-anchor="middle" dominant-baseline="middle">两者可以组合：reduce 负责合并，窗口函数只拿聚合结果和元信息</text>
</svg>
<figcaption>图 3：业务需求一模一样，状态差一百倍</figcaption>
</figure>

`ReduceFunction` / `AggregateFunction` 是**增量**的：每来一条就和已有的累加器合并，窗口状态里永远只有一个值。`ProcessWindowFunction` 是**全量**的：它要在触发时拿到窗口里的所有元素，所以 Flink 必须把它们全部缓存下来。

真实需求常常是「既要增量的状态开销，又要全量函数的上下文（窗口起止时间、key）」。Flink 给了组合写法：

```text
.window(...)
.reduce(new MyReduce(), new MyProcessWindowFunction())
```

这样 `reduce` 负责增量合并，`ProcessWindowFunction` 只在触发时拿到**一个已经聚合好的值**，外加窗口元信息。状态开销是增量的，表达能力是全量的。

什么时候真的躲不掉全量缓存？需要窗口内元素的**顺序或完整集合**时：求中位数、取最后 N 条、做窗口内的会话路径分析。这类需求要么接受状态开销，要么换思路——比如用 t-digest 之类的近似算法求分位数，把线性增长的缓存换成常数大小的草图。

## 常见坑

1. 用全量 process 窗口函数做简单 SUM，导致状态膨胀。
2. 滑动步长设得过小，窗口数量暴增、计算成本成倍上升。
3. 以为 Trigger 触发后窗口状态就清理了，实际 FIRE 会保留状态。

## 自测题

> [!QUESTION] 滚动、滑动、会话窗口的区别是什么？
> 滚动窗口固定且不重叠；滑动窗口固定且重叠，一个元素可属多个窗口；会话窗口按活跃间隔切分，长度不固定。

> [!QUESTION] 窗口由哪些组件构成？
> WindowAssigner、Trigger、可选 Evictor 与窗口函数。

> [!QUESTION] 为什么优先使用增量聚合函数？
> 它只保留聚合状态，内存占用低、性能好；全量函数保留所有元素，适合需要明细的场景。

> [!QUESTION] Trigger 的 FIRE 和 PURGE 有什么区别？
> FIRE 输出结果但保留窗口状态，可后续修正；PURGE 输出后清理窗口状态。
