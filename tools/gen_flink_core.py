#!/usr/bin/env python3
"""Flink 核心机制：架构、DataStream、时间语义与窗口，共 4 篇。"""
from pagegen import write, fig

# 页内第二张图：手写 SVG（pagegen.fig 只支持单行方块流程图）。
# 注意 <figure> 内部不能有空行，check.py 会校验。
FIG_GRAPH_LAYERS = '''<figure class="fig">
<svg viewBox="0 0 760 260" class="dg" role="img" aria-label="图 2：StreamGraph 到物理执行图的四层演化">
<text class="th" x="380" y="30" text-anchor="middle">四层图：代码怎么变成分布式任务</text>
<text class="ts" x="40" y="71" dominant-baseline="middle">StreamGraph</text>
<rect class="b1" x="150" y="56" width="110" height="30" rx="7"/>
<text class="ts" x="205" y="71" text-anchor="middle" dominant-baseline="middle">Source</text>
<line class="l" x1="260" y1="71" x2="275" y2="71" marker-end="url(#arr)"/>
<rect class="b1" x="275" y="56" width="110" height="30" rx="7"/>
<text class="ts" x="330" y="71" text-anchor="middle" dominant-baseline="middle">map</text>
<line class="l" x1="385" y1="71" x2="400" y2="71" marker-end="url(#arr)"/>
<rect class="b1" x="400" y="56" width="110" height="30" rx="7"/>
<text class="ts" x="455" y="71" text-anchor="middle" dominant-baseline="middle">keyBy</text>
<line class="l" x1="510" y1="71" x2="525" y2="71" marker-end="url(#arr)"/>
<rect class="b1" x="525" y="56" width="110" height="30" rx="7"/>
<text class="ts" x="580" y="71" text-anchor="middle" dominant-baseline="middle">Sink</text>
<text class="ta" x="650" y="71" dominant-baseline="middle">原始 DAG</text>
<text class="ts" x="40" y="121" dominant-baseline="middle">JobGraph</text>
<rect class="b2" x="150" y="106" width="235" height="30" rx="7"/>
<text class="ts" x="267" y="121" text-anchor="middle" dominant-baseline="middle">Source → map（算子链合并）</text>
<line class="l" x1="385" y1="121" x2="400" y2="121" marker-end="url(#arr)"/>
<rect class="b2" x="400" y="106" width="110" height="30" rx="7"/>
<text class="ts" x="455" y="121" text-anchor="middle" dominant-baseline="middle">keyBy</text>
<line class="l" x1="510" y1="121" x2="525" y2="121" marker-end="url(#arr)"/>
<rect class="b2" x="525" y="106" width="110" height="30" rx="7"/>
<text class="ts" x="580" y="121" text-anchor="middle" dominant-baseline="middle">Sink</text>
<text class="ta" x="650" y="121" dominant-baseline="middle">提交单位</text>
<text class="ts" x="40" y="171" dominant-baseline="middle">ExecutionGraph</text>
<rect class="b3" x="150" y="156" width="110" height="30" rx="7"/>
<text class="ts" x="205" y="171" text-anchor="middle" dominant-baseline="middle">链-1</text>
<rect class="b3" x="275" y="156" width="110" height="30" rx="7"/>
<text class="ts" x="330" y="171" text-anchor="middle" dominant-baseline="middle">链-2</text>
<rect class="b3" x="400" y="156" width="110" height="30" rx="7"/>
<text class="ts" x="455" y="171" text-anchor="middle" dominant-baseline="middle">keyBy-1</text>
<rect class="b3" x="525" y="156" width="110" height="30" rx="7"/>
<text class="ts" x="580" y="171" text-anchor="middle" dominant-baseline="middle">keyBy-2</text>
<text class="ta" x="650" y="171" dominant-baseline="middle">按并行度展开</text>
<rect class="bg" x="40" y="200" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="218" text-anchor="middle" dominant-baseline="middle">并行度 2 时，每个算子展开成 2 个子任务；keyBy 处产生全连接 shuffle</text>
<text class="ts" x="380" y="238" text-anchor="middle" dominant-baseline="middle">物理执行图是它在 TM 上的实际部署，Flink 不再单独呈现</text>
</svg>
<figcaption>图 2：算子链在第二层合并，并行化在第三层展开</figcaption>
</figure>'''

FIG_KEYBY_SHUFFLE = '''<figure class="fig">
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
</figure>'''

FIG_LATE_DATA = '''<figure class="fig">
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
</figure>'''

FIG_WINDOW_TYPES = '''<figure class="fig">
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
</figure>'''

def gen():
    write(
        'flinkcore/architecture', '进阶', ['Flink', '架构', 'JobManager', 'TaskManager'],
        'Flink 整体架构：Client、JobManager、TaskManager 分工与作业提交执行流程',
        'Flink 整体架构：JobManager 与 TaskManager',
        ['Flink 是主从架构：JobManager 负责调度与协调，TaskManager 负责执行具体任务。',
         '理解「并行度 → 算子子任务 → Task Slot → TM」的映射，是看懂资源与性能的前提。',
         '作业提交后先生成执行图，再按 Slot 共享策略把子任务打包到容器里执行。'],
        [
            ('## 一、核心角色与职责', '''
| 角色 | 职责 | 关键点 |
| --- | --- | --- |
| Client | 提交作业、生成 JobGraph | 不参与实际执行，提交后可断开 |
| JobManager | 调度、Checkpoint 协调、故障恢复 | 包含 Scheduler 与 CheckpointCoordinator |
| TaskManager | 执行子任务、管理 Slot、缓存数据 | 每个 TM 是一个 JVM 进程 |
| Slot | TM 内的固定资源分片 | 决定并发上限；slot sharing 让算子链共享 Slot |

**JobManager 高可用**：生产环境必须用 HA（ZK 或 K8s），否则 JM 挂掉会导致作业失败。'''),
            ('## 二、从 API 到执行的四层图', '''
Flink 内部有清晰的图演化链路：

1. **StreamGraph**：用户 API 调用的原始 DAG。
2. **JobGraph**：做算子链（operator chaining）合并后的图，是提交给 JM 的单位。
3. **ExecutionGraph**：并行化后的物理执行计划，含每个并行子任务。
4. **物理执行图**：实际运行在 TM 上的任务与数据交换。

> [!NOTE] 算子链
> 上下游算子如果并行度相同、均为 one-to-one 转发、且没有被禁用链，就会被合并进同一个 Task，减少线程切换与网络序列化开销。

''' + FIG_GRAPH_LAYERS + '''

每一层只做一件事：第二层做**算子链合并**（把能本地转发的算子打包），第三层做**并行化展开**（按并行度把每个算子变成 N 个子任务）。

物理执行图不是一个独立的数据结构，它是 ExecutionGraph 在 TaskManager 上的实际部署形态，Flink 内部并不单独构造它。'''),
            ('## 三、Slot 共享与资源计算', '''
一个 TM 的 slot 数代表它能并行执行的子任务槽位。开启 slot sharing（默认）后，不同算子的子任务可以共享同一个 slot，使集群资源利用率更高。

资源估算的经验公式：**所需 Slot 数 ≈ 作业最大并行度**（在 slot sharing 开启时）。关闭 sharing 时，Slot 需求等于所有算子并行度之和，会急剧膨胀，只适用于隔离要求极高的场景。'''),
        ],
        fig([(25,55,130,40,'Client','生成 JobGraph','b1'),(180,55,150,40,'JobManager','调度/Checkpoint','b2'),(355,55,160,40,'TaskManager 1','Slot × N','b3'),(540,55,175,40,'TaskManager 2','Slot × N','b5')],
            [(155,75,180,75,'l'),(330,75,355,75,'l'),(330,90,540,90,'la')],
            '图 1：Flink 主从架构与作业提交路径',
            foot='StreamGraph → JobGraph → ExecutionGraph → 物理执行图'),
        ('并行度决定并发，Slot 决定容量，算子链决定打包',
         ['JM 负责协调，TM 负责干活；JM 高可用是生产必选项。',
          '四层图是理解「写的代码怎么变成分布式任务」的主线。',
          '默认开启 slot sharing，所需 Slot 数约等于最大并行度。'],
         ('并行度不是 Slot 数', '并行度是算子级别的并发度，Slot 是 TM 的资源槽；二者通过 slot sharing 关联但不相等。')),
        [
            '把 JobManager 当单点部署，HA 未开启，JM 故障导致作业整体失败。',
            '盲目关闭 slot sharing，导致 Slot 需求暴增、资源严重浪费。',
            '误以为 Client 提交后必须保持连接，实际提交完成后可断开。',
        ],
        [
            ('Flink 中 JobManager 和 TaskManager 各负责什么？', 'JM 负责调度、Checkpoint 协调与故障恢复；TM 负责执行子任务、管理 Slot 并在算子间交换数据。'),
            ('从 API 到物理执行经过哪些图？', 'StreamGraph → JobGraph（算子链合并）→ ExecutionGraph（并行化）→ 物理执行图。'),
            ('为什么默认开启 slot sharing？', '让不同算子的子任务共享 Slot，提高资源利用率；关闭时 Slot 需求等于所有算子并行度之和。'),
            ('为什么说 JM 高可用是生产必选？', 'JM 持有调度与 Checkpoint 协调状态，单点故障会导致作业失败；HA 可让备 JM 接管恢复。'),
        ],
        ('图演化与 Slot 共享是理解架构的两把钥匙',
         '前者解释代码如何变成分布式任务，后者解释并发与资源如何对应。'))

    write(
        'flinkcore/datastream', '进阶', ['Flink', 'DataStream', '算子', '算子链'],
        'DataStream API 与算子链：转换算子、keyBy 语义、算子链合并与禁用场景',
        'DataStream API 与算子链',
        ['DataStream 是 Flink 最核心的编程抽象：对无界或有界流做转换，得到新的流。',
         'keyBy 按 key 分区，是状态计算与窗口的前提；它是数据重分区，不是聚合。',
         '算子链把上下游合并进同一 Task，降低开销，但会改变故障恢复粒度。'],
        [
            ('## 一、常见算子分类', '''
| 类别 | 算子 | 特点 |
| --- | --- | --- |
| 基础转换 | map、flatMap、filter | 逐条处理，one-to-one |
| 重分区 | keyBy、rebalance、broadcast、union | 改变数据分布 |
| 聚合 | keyBy + sum/reduce/aggregate | 基于 key 的有状态计算 |
| 窗口 | window、windowAll | 把无界流切成有界桶 |
| 连接 | connect、join、coGroup | 多路流合并处理 |
| 侧输出 | sideOutput | 把主流拆成多路 |

> [!TIP] 常见误区
> `keyBy` 只做分区不做聚合；真正的聚合发生在 `sum`/`reduce` 等有状态算子中。'''),
            ('## 二、算子链何时形成', '''
形成算子链需要同时满足：上下游并行度相同、数据转发模式为 one-to-one（forward）、链未被显式禁用、算子在同一 Slot 共享组。

`keyBy` 会产生 shuffle，因此会**打断算子链**——它是网络数据交换的边界。理解这一点，就能解释为什么很多性能问题出在 keyBy 之后。

''' + FIG_KEYBY_SHUFFLE + '''

左右两边的差别只有一个：**数据要不要过网络**。forward 模式下，上游第 1 个子任务的数据只流向下游第 1 个子任务，在同一线程里直接传对象引用，所以能合并成链；keyBy 之后每个上游子任务都要把数据按 key 的哈希分发给所有下游子任务，必须序列化、走网络缓冲区。

数据倾斜、反压、序列化开销这几类问题，几乎都集中在 shuffle 边界上。'''),
            ('## 三、什么时候禁用算子链', '''
- 某个算子极重，想独占 Slot 或单独设置并行度。
- 需要把某段逻辑隔离，便于观测其指标与反压。
- 排查问题时想拆分链路定位瓶颈。

用 `disableChaining()`、`startNewChain()` 或全局配置控制。禁用会增加线程与网络开销，不要默认全禁。'''),
        ],
        fig([(20,60,130,40,'Source','并行度 2','b1'),(175,60,130,40,'map','链内合并','b2'),(330,60,130,40,'keyBy','shuffle 边界','b3'),(485,60,130,40,'window','有状态','b5'),(640,60,100,40,'Sink','输出','b1')],
            [(150,80,175,80,'l'),(305,80,330,80,'l'),(460,80,485,80,'l'),(615,80,640,80,'l')],
            '图 1：算子链在 keyBy 处被打断',
            foot='keyBy 产生网络 shuffle，是算子链的自然边界'),
        ('keyBy 是分区不是聚合，算子链受并行度与转发模式约束',
         ['先问「这一步是否改变数据分布」，再决定它是链内还是链间。',
          '链能降低序列化与调度开销，但过长的链会让反压传播更难定位。',
          '禁用链是排查手段，不是默认优化手段。'],
         ('并行度不同一定不成链', '算子链要求上下游并行度一致；并行度变化必然引入重分区，链被打断。')),
        [
            '误把 keyBy 当成聚合，导致结果不符合预期。',
            '为了「看起来清晰」禁用所有算子链，性能显著下降。',
            '在 keyBy 后用非 keyed 状态，导致状态无法按 key 隔离。',
        ],
        [
            ('keyBy 和 sum/reduce 的区别是什么？', 'keyBy 只按 key 重分区，不改数据形态；sum/reduce 才是基于 key 的有状态聚合计算。'),
            ('算子链形成的条件有哪些？', '上下游并行度相同、one-to-one 转发、未显式禁用、Slot 共享组一致。'),
            ('为什么 keyBy 会打断算子链？', 'keyBy 产生跨任务的 shuffle，数据需要经过网络交换，无法在链内本地转发。'),
            ('什么时候应该禁用算子链？', '某算子很重需独占资源、需要单独观测指标、或排查反压需要拆分链路时。'),
        ],
        ('先判数据分布，再看并行度，最后决定是否成链',
         '这三点决定了一个 DataStream 作业的物理形态与性能特征。'))

    write(
        'flinkcore/time-watermark', '深入', ['Flink', '事件时间', 'Watermark', '乱序'],
        'Flink 时间语义与 Watermark：事件时间、处理时间、摄入时间与乱序数据处理',
        '时间语义与 Watermark 深入',
        ['事件时间是数据发生的时间，处理时间是机器处理它的时间；业务统计通常必须按事件时间。',
         'Watermark 是「事件时间推进到某处」的声明，用来判断窗口何时可以触发计算。',
         'Watermark 是启发式的：设置过小会误判迟到，过大会增加延迟。'],
        [
            ('## 一、三种时间语义', '''
| 时间 | 含义 | 适用场景 |
| --- | --- | --- |
| 处理时间 Processing Time | 机器当前时间 | 对延迟极敏感、可接受非确定性 |
| 摄入时间 Ingestion Time | 进入 Flink 的时间 | 事件时间不可用的折中 |
| 事件时间 Event Time | 数据里携带的业务时间 | 精确统计、乱序与回放场景 |

事件时间是唯一能「重放历史得到相同结果」的语义，是生产系统的首选。'''),
            ('## 二、Watermark 如何工作', '''
Watermark 是一条特殊记录，表示「事件时间已推进到 T，早于 T 的数据理论上都已到达」。窗口在 Watermark 超过其结束时间时触发计算。

**有序流**：Watermark = 当前最大事件时间 − 固定延迟。

**乱序流**：用 `BoundedOutOfOrdernessWatermarks` 设定最大乱序容忍度。容忍度越大，结果越准，但输出延迟越高——这是典型的准确性与延迟权衡。

> [!NOTE] 多并行度 Watermark 对齐
> 每个子任务独立产生 Watermark，算子按「最小 Watermark」推进整体时间，避免快流把慢流数据误判为迟到。'''),
            ('## 三、迟到数据的处理', '''
即使有 Watermark，仍可能有迟到数据：

- **允许延迟（allowedLateness）**：窗口第一次触发后继续等待迟到数据，每次到来重新触发计算并更新结果。
- **侧输出流（sideOutputLateData）**：把实在太晚的数据单独输出，供人工或补偿任务处理。
- **无界迟到**：超过允许延迟的数据默认被丢弃，必须监控其量级。

> [!WARNING] 状态保留代价
> allowedLateness 越大，窗口状态保留越久，内存压力越大。设置前要估算「最大迟到时间 × 数据量」。

''' + FIG_LATE_DATA + '''

把迟到拆成三档来看，调参就有了着力点：乱序容忍度管的是第一档能覆盖多少，allowedLateness 管的是第二档能挽回多少，侧输出管的是第三档别悄悄消失。

**第三档的量级必须有监控。** 默认行为是直接丢弃且不报错，一旦上游延迟变大，数据会持续无声流失，等业务发现对不上账时已经很难追溯。'''),
        ],
        fig([(20,60,180,44,'事件时间 10:00','乱序到达','b1'),(225,60,180,44,'事件时间 10:03','后到先算','b2'),(430,60,180,44,'Watermark','推进到 10:05','b3'),(635,60,105,44,'窗口触发','输出结果','b5')],
            [(200,82,225,82,'l'),(405,82,430,82,'l'),(610,82,635,82,'l')],
            '图 1：Watermark 推进与窗口触发的关系',
            foot='Watermark 越过窗口结束时间 → 窗口计算并输出'),
        ('事件时间是业务语义，Watermark 是推进声明，允许延迟是兜底',
         ['先确定业务按什么时间统计，再设计 Watermark 策略。',
          '乱序容忍度是准确性与延迟的旋钮，没有万能值。',
          '多并行度下按最小 Watermark 推进，避免误判迟到。'],
         ('Watermark 不是数据', '它是时间推进的信号，不携带业务数据，用于触发窗口与定时器。')),
        [
            '用处理时间统计跨天数据，作业重启或回放时结果不一致。',
            'Watermark 容忍度设得远大于实际乱序，导致输出延迟居高不下。',
            'allowedLateness 设得过大且数据量高，窗口状态撑爆内存。',
            '忽略空闲 Source 分区，导致 Watermark 被卡住、窗口永远不触发。',
        ],
        [
            ('事件时间与处理时间的核心区别是什么？', '事件时间是数据自带的业务发生时间，处理时间是机器处理时间；前者能保证回放一致性，后者不能。'),
            ('Watermark 的作用是什么？', '声明事件时间推进到某点，让系统判断窗口何时可以触发计算，是处理乱序的核心机制。'),
            ('乱序容忍度调大有什么代价？', '结果更准确但输出延迟更高；同时状态保留时间变长，内存压力上升。'),
            ('如何处理超过允许延迟的数据？', '通过侧输出流单独收集，交给补偿流程处理；并监控迟到量级，避免长期丢弃数据。'),
        ],
        ('先定业务时间语义，再调 Watermark 与迟到策略',
         '三者构成一个完整的事件时间方案，缺一不可。'))

    write(
        'flinkcore/window', '深入', ['Flink', '窗口', '触发器', '迟到数据'],
        'Flink 窗口、触发器与允许延迟：滚动/滑动/会话窗口与增量计算',
        '窗口、触发器与允许延迟',
        ['窗口把无界流切成有界桶，是流上聚合的核心抽象。',
         '滚动窗口不重叠、滑动窗口重叠、会话窗口按活跃间隔切分。',
         '触发器决定何时输出，允许延迟决定输出后还能不能修正。'],
        [
            ('## 一、三类窗口对比', '''
| 窗口 | 划分方式 | 特点 | 场景 |
| --- | --- | --- | --- |
| 滚动 Tumbling | 固定长度、不重叠 | 每个元素属于一个窗口 | 每分钟 PV |
| 滑动 Sliding | 固定长度、有重叠 | 一个元素可属多个窗口 | 最近 5 分钟每 1 分钟统计 |
| 会话 Session | 按空闲 gap 切分 | 长度不固定 | 用户行为会话分析 |

**全局窗口（GlobalWindow）**需要自定义触发器才会输出，是 CEP 等场景的基础。

''' + FIG_WINDOW_TYPES + '''

图里滑动窗口那三条错开的条，就是「一个元素属于多个窗口」的直观样子：窗口长度 5 分钟、步长 1 分钟时，每条数据会被放进 5 个窗口，计算量和状态都是滚动窗口的 5 倍。

会话窗口的麻烦在于**长度由数据决定**：一个一直活跃的用户，会话可能持续数小时不关闭，状态也就一直留着。做容量评估时要按最坏情况估，不能按平均会话长度。'''),
            ('## 二、窗口的组成部分', '''
一个完整的窗口计算包含：

1. **WindowAssigner**：决定元素进哪个窗口。
2. **Trigger**：决定窗口何时触发计算（如 `EventTimeTrigger`）。
3. **Evictor**（可选）：触发前移除部分元素，如保留最后 N 条。
4. **窗口函数**：增量聚合（`reduce`/`aggregate`）或全量处理（`process`）。

> [!TIP] 优先增量聚合
> `aggregate` 只保留聚合状态，内存占用低；`process` 保留全部元素，适合需要访问明细的逻辑。能用增量就别用全量。'''),
            ('## 三、触发器与自定义', '''
触发器返回三种结果：`CONTINUE`（继续等待）、`FIRE`（输出结果但保留窗口）、`PURGE`（输出结果并清理窗口）。

典型用法：`ProcessingTimeTrigger` + `EventTimeTrigger` 组合，实现「准时按事件时间输出，超时按处理时间兜底」。自定义触发器能实现「达到 N 条就提前输出」这类业务需求。'''),
        ],
        fig([(20,60,140,40,'数据流','持续到达','b1'),(185,60,140,40,'Assigner','分配窗口','b2'),(350,60,140,40,'Trigger','判断触发','b3'),(515,60,140,40,'函数','增量聚合','b5'),(680,60,60,40,'Sink','输出','b1')],
            [(160,80,185,80,'l'),(325,80,350,80,'l'),(490,80,515,80,'l'),(655,80,680,80,'l')],
            '图 1：窗口计算的四个组件',
            foot='Assigner 决定归属，Trigger 决定时机，函数决定结果'),
        ('Assigner 定归属，Trigger 定时机，函数定结果',
         ['窗口不是「等数据满了再算」，而是由触发器在合适时机输出。',
          '增量聚合状态小、性能好，是首选；全量处理用于必须看明细的场景。',
          '允许延迟让窗口结果可修正，但代价是状态保留更久。'],
         ('滑动窗口元素会重复归属', '同一个元素会进入多个重叠窗口，计算量与窗口重叠度成正比。')),
        [
            '用全量 process 窗口函数做简单 SUM，导致状态膨胀。',
            '滑动步长设得过小，窗口数量暴增、计算成本成倍上升。',
            '以为 Trigger 触发后窗口状态就清理了，实际 FIRE 会保留状态。',
        ],
        [
            ('滚动、滑动、会话窗口的区别是什么？', '滚动窗口固定且不重叠；滑动窗口固定且重叠，一个元素可属多个窗口；会话窗口按活跃间隔切分，长度不固定。'),
            ('窗口由哪些组件构成？', 'WindowAssigner、Trigger、可选 Evictor 与窗口函数。'),
            ('为什么优先使用增量聚合函数？', '它只保留聚合状态，内存占用低、性能好；全量函数保留所有元素，适合需要明细的场景。'),
            ('Trigger 的 FIRE 和 PURGE 有什么区别？', 'FIRE 输出结果但保留窗口状态，可后续修正；PURGE 输出后清理窗口状态。'),
        ],
        ('窗口是流上聚合的核心抽象，理解组件比记住 API 更重要',
         'assigner、trigger、函数三者各自决定一个关键问题。'))

if __name__ == '__main__':
    gen()
    print('gen_flink_core done')
