---
level: 深入
tags: [Flink, 事件时间, Watermark, 乱序]
summary: Flink 时间语义与 Watermark：事件时间、处理时间、摄入时间与乱序数据处理
---

# 时间语义与 Watermark 深入

> [!ABSTRACT] 一句话版本
> - 事件时间是数据发生的时间，处理时间是机器处理它的时间；业务统计通常必须按事件时间。
> - Watermark 是「事件时间推进到某处」的声明，用来判断窗口何时可以触发计算。
> - Watermark 是启发式的：设置过小会误判迟到，过大会增加延迟。

## 一、三种时间语义

| 时间 | 含义 | 适用场景 |
| --- | --- | --- |
| 处理时间 Processing Time | 机器当前时间 | 对延迟极敏感、可接受非确定性 |
| 摄入时间 Ingestion Time | 进入 Flink 的时间 | 事件时间不可用的折中 |
| 事件时间 Event Time | 数据里携带的业务时间 | 精确统计、乱序与回放场景 |

事件时间是唯一能「重放历史得到相同结果」的语义，是生产系统的首选。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：Watermark 推进与窗口触发的关系">
<rect class="b1" x="20" y="60" width="180" height="44" rx="9"/>
<rect class="b2" x="225" y="60" width="180" height="44" rx="9"/>
<rect class="b3" x="430" y="60" width="180" height="44" rx="9"/>
<rect class="b5" x="635" y="60" width="105" height="44" rx="9"/>
<line class="l" x1="200" y1="82" x2="225" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="405" y1="82" x2="430" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="610" y1="82" x2="635" y2="82" marker-end="url(#arr)"/>
<text class="ts" x="110" y="73" text-anchor="middle" dominant-baseline="middle">事件时间 10:00</text>
<text class="ts" x="110" y="92" text-anchor="middle" dominant-baseline="middle">乱序到达</text>
<text class="ts" x="315" y="73" text-anchor="middle" dominant-baseline="middle">事件时间 10:03</text>
<text class="ts" x="315" y="92" text-anchor="middle" dominant-baseline="middle">后到先算</text>
<text class="ts" x="520" y="73" text-anchor="middle" dominant-baseline="middle">Watermark</text>
<text class="ts" x="520" y="92" text-anchor="middle" dominant-baseline="middle">推进到 10:05</text>
<text class="ts" x="687" y="73" text-anchor="middle" dominant-baseline="middle">窗口触发</text>
<text class="ts" x="687" y="92" text-anchor="middle" dominant-baseline="middle">输出结果</text>
<rect class="bg" x="20" y="178" width="720" height="24" rx="7"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">Watermark 越过窗口结束时间 → 窗口计算并输出</text>
</svg>
<figcaption>图 1：Watermark 推进与窗口触发的关系</figcaption>
</figure>

## 二、Watermark 如何工作

Watermark 是一条特殊记录，表示「事件时间已推进到 T，早于 T 的数据理论上都已到达」。窗口在 Watermark 超过其结束时间时触发计算。

**有序流**：Watermark = 当前最大事件时间 − 固定延迟。

**乱序流**：用 `BoundedOutOfOrdernessWatermarks` 设定最大乱序容忍度。容忍度越大，结果越准，但输出延迟越高——这是典型的准确性与延迟权衡。

> [!NOTE] 多并行度 Watermark 对齐
> 每个子任务独立产生 Watermark，算子按「最小 Watermark」推进整体时间，避免快流把慢流数据误判为迟到。

## 三、迟到数据的处理

即使有 Watermark，仍可能有迟到数据：

- **允许延迟（allowedLateness）**：窗口第一次触发后继续等待迟到数据，每次到来重新触发计算并更新结果。
- **侧输出流（sideOutputLateData）**：把实在太晚的数据单独输出，供人工或补偿任务处理。
- **无界迟到**：超过允许延迟的数据默认被丢弃，必须监控其量级。

> [!WARNING] 状态保留代价
> allowedLateness 越大，窗口状态保留越久，内存压力越大。设置前要估算「最大迟到时间 × 数据量」。

<figure class="fig">
<svg viewBox="0 0 760 240" class="dg" role="img" aria-label="图 2：Watermark 之后到达的数据的三种归宿">
<text class="th" x="380" y="32" text-anchor="middle">Watermark 之后到的数据，去哪了</text>
<text class="ta" x="380" y="62" text-anchor="middle">Watermark 推进到窗口结束时间 → 窗口触发输出</text>
<line class="ld" x1="60" y1="72" x2="700" y2="72"/>
<rect class="b2" x="40" y="90" width="215" height="80" rx="9"/>
<text class="th" x="147" y="112" text-anchor="middle">① 正常到达</text>
<text class="ts" x="147" y="136" text-anchor="middle" dominant-baseline="middle">Watermark 之前</text>
<text class="ts" x="147" y="154" text-anchor="middle" dominant-baseline="middle">直接进窗口参与计算</text>
<rect class="b4" x="272" y="90" width="215" height="80" rx="9"/>
<text class="th" x="380" y="112" text-anchor="middle">② 轻度迟到</text>
<text class="ts" x="380" y="136" text-anchor="middle" dominant-baseline="middle">allowedLateness 内</text>
<text class="ts" x="380" y="154" text-anchor="middle" dominant-baseline="middle">窗口重新触发，修正结果</text>
<rect class="b5" x="504" y="90" width="216" height="80" rx="9"/>
<text class="th" x="612" y="112" text-anchor="middle">③ 严重迟到</text>
<text class="ts" x="612" y="136" text-anchor="middle" dominant-baseline="middle">超过 allowedLateness</text>
<text class="ts" x="612" y="154" text-anchor="middle" dominant-baseline="middle">侧输出或默认丢弃</text>
<rect class="bg" x="40" y="186" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="204" text-anchor="middle" dominant-baseline="middle">乱序容忍度调大 → 更准但更慢；allowedLateness 调大 → 状态留更久</text>
<text class="ts" x="380" y="224" text-anchor="middle" dominant-baseline="middle">③ 的量级必须监控：长期丢弃数据而不自知，是最危险的情况</text>
</svg>
<figcaption>图 2：迟到不是一种情况，是三种——第三种默认静默丢弃</figcaption>
</figure>

把迟到拆成三档来看，调参就有了着力点：乱序容忍度管的是第一档能覆盖多少，allowedLateness 管的是第二档能挽回多少，侧输出管的是第三档别悄悄消失。

**第三档的量级必须有监控。** 默认行为是直接丢弃且不报错，一旦上游延迟变大，数据会持续无声流失，等业务发现对不上账时已经很难追溯。

## 例子：先定业务时间语义，再调 Watermark 与迟到策略

设一个 10 秒滚动窗口，`maxOutOfOrderness = 5s`，`allowedLateness = 60s`，再配一个侧输出。窗口 `[12:00:00, 12:00:10)` 会这样对待四条数据：

| 事件时间 | 到达时的 Watermark | 发生了什么 |
| --- | --- | --- |
| 12:00:03 | 12:00:02 | 正常进窗口 |
| 12:00:07 | 12:00:12 | 窗口已触发过一次；仍在 allowedLateness 内，**窗口重新触发，下游收到更新后的结果** |
| 12:00:08 | 12:01:30 | 超过 allowedLateness，窗口状态已清理，**进侧输出流** |
| 12:00:09 | 12:00:09 | 正常进窗口，Watermark 还没过 12:00:10 |

三个参数各管一段，别混着调：

- `maxOutOfOrderness` 决定**窗口什么时候第一次触发**：越大越晚触发，延迟越高，但第一次的结果越完整。
- `allowedLateness` 决定**窗口状态留多久**：越大越能接住迟到数据，但状态占用时间也越长。
- 侧输出决定**兜底怎么处理**：通常是写一张修正表，而不是直接丢掉。

一个实用的定法：先用历史数据量一下乱序程度的 P99，拿它定 `maxOutOfOrderness`；`allowedLateness` 按业务能接受的「结果多久之后不再变」来定；侧输出永远要配，因为总有数据会迟到得离谱——没配侧输出，这些数据就是静悄悄地消失。

## 深化：事件时间是业务语义，Watermark 是推进声明，允许延迟是兜底

- 先确定业务按什么时间统计，再设计 Watermark 策略。
- 乱序容忍度是准确性与延迟的旋钮，没有万能值。
- 多并行度下按最小 Watermark 推进，避免误判迟到。

> [!TIP] Watermark 不是数据
> 它是时间推进的信号，不携带业务数据，用于触发窗口与定时器。

## 进阶：Watermark 卡住不动，先查那个没数据的分区

生产上最常见的 Watermark 故障不是「推进太快」，而是**根本不推进**：窗口一直不触发，下游一个结果都没有。原因几乎总是同一个机制：

<figure class="fig">
<svg viewBox="0 0 760 294" class="dg" role="img" aria-label="图 3：下游 Watermark 取所有上游的最小值，空闲分区会让它停住">
<text class="th" x="380" y="28" text-anchor="middle">下游取上游的最小值，包括那个没数据的</text>
<rect class="b1" x="40" y="56" width="200" height="30" rx="7"/>
<text class="ts" x="140" y="71" text-anchor="middle" dominant-baseline="middle">分区 0 · 水位 12:00:10</text>
<rect class="b1" x="40" y="94" width="200" height="30" rx="7"/>
<text class="ts" x="140" y="109" text-anchor="middle" dominant-baseline="middle">分区 1 · 水位 12:00:09</text>
<rect class="b4" x="40" y="132" width="200" height="30" rx="7"/>
<text class="ts" x="140" y="147" text-anchor="middle" dominant-baseline="middle">分区 2 · 没有数据</text>
<rect class="b1" x="40" y="170" width="200" height="30" rx="7"/>
<text class="ts" x="140" y="185" text-anchor="middle" dominant-baseline="middle">分区 3 · 水位 12:00:11</text>
<line class="la" x1="240" y1="71" x2="452" y2="112" marker-end="url(#arr-a)"/>
<line class="la" x1="240" y1="109" x2="452" y2="124" marker-end="url(#arr-a)"/>
<line class="la" x1="240" y1="147" x2="452" y2="140" marker-end="url(#arr-a)"/>
<line class="la" x1="240" y1="185" x2="452" y2="152" marker-end="url(#arr-a)"/>
<rect class="b5" x="456" y="96" width="274" height="76" rx="9"/>
<text class="ts" x="593" y="122" text-anchor="middle" dominant-baseline="middle">下游水位 = min（全部上游）</text>
<text class="ts" x="593" y="148" text-anchor="middle" dominant-baseline="middle">有一路不推进，整体就卡住</text>
<text class="ta" x="380" y="222" text-anchor="middle">解法：withIdleness 把长期无数据的分区标记为空闲</text>
<rect class="bg" x="40" y="238" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="256" text-anchor="middle" dominant-baseline="middle">空闲分区暂时退出 min 计算，一旦恢复发送数据又会重新参与</text>
<text class="ts" x="380" y="276" text-anchor="middle" dominant-baseline="middle">窗口迟迟不触发时，先查有没有建了却没流量的分区</text>
</svg>
<figcaption>图 3：时间冻结的元凶，往往是那个一直没数据的分区</figcaption>
</figure>

多并行度算子的 Watermark 是**取所有上游输入的最小值**。这是正确性要求：只要还有一路可能发来更早的数据，就不能声明「这个时间点已经过去了」。但它同时意味着，只要有一路长期不发数据，整个作业的时间就冻结在那里。

典型的触发场景有三类：

1. **分区数多于实际有流量的分区**，比如建了 12 个分区但只有 3 个在写。
2. **夜间低峰某些分区彻底没数据**，白天好好的作业，半夜就是不出结果。
3. **按地域或业务线分 topic**，某一路的业务还没上线。

解法是 `WatermarkStrategy.withIdleness(Duration.ofMinutes(1))`：超过这个时长没数据的分区被标记为空闲，暂时退出 min 计算；它一旦恢复发送数据，又会重新参与。

> [!TIP] 空闲检测不是免费的
> 一个分区被标记空闲之后，如果它随后发来很早的数据，这些数据就可能已经算迟到了。所以 idleness 的时长要明显大于该分区正常的数据间隔，否则是在用正确性换推进速度。

## 常见坑

1. 用处理时间统计跨天数据，作业重启或回放时结果不一致。
2. Watermark 容忍度设得远大于实际乱序，导致输出延迟居高不下。
3. allowedLateness 设得过大且数据量高，窗口状态撑爆内存。
4. 忽略空闲 Source 分区，导致 Watermark 被卡住、窗口永远不触发。

## 自测题

> [!QUESTION] 事件时间与处理时间的核心区别是什么？
> 事件时间是数据自带的业务发生时间，处理时间是机器处理时间；前者能保证回放一致性，后者不能。

> [!QUESTION] Watermark 的作用是什么？
> 声明事件时间推进到某点，让系统判断窗口何时可以触发计算，是处理乱序的核心机制。

> [!QUESTION] 乱序容忍度调大有什么代价？
> 结果更准确但输出延迟更高；同时状态保留时间变长，内存压力上升。

> [!QUESTION] 如何处理超过允许延迟的数据？
> 通过侧输出流单独收集，交给补偿流程处理；并监控迟到量级，避免长期丢弃数据。
