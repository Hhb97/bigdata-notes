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

FIG_JM_FAILOVER = '''<figure class="fig">
<svg viewBox="0 0 760 250" class="dg" role="img" aria-label="图 3：JobManager 故障恢复的时间线与各段耗时">
<text class="th" x="380" y="26" text-anchor="middle">JM 挂掉之后，时间都花在哪</text>
<line class="l" x1="50" y1="130" x2="710" y2="130" marker-end="url(#arr)"/>
<line class="ld" x1="70" y1="122" x2="70" y2="138"/>
<line class="ld" x1="190" y1="122" x2="190" y2="138"/>
<line class="ld" x1="310" y1="122" x2="310" y2="138"/>
<line class="ld" x1="430" y1="122" x2="430" y2="138"/>
<line class="ld" x1="550" y1="122" x2="550" y2="138"/>
<line class="ld" x1="670" y1="122" x2="670" y2="138"/>
<text class="ts" x="70" y="100" text-anchor="middle">JM 挂掉</text>
<text class="ts" x="190" y="100" text-anchor="middle">心跳超时</text>
<text class="ts" x="310" y="100" text-anchor="middle">选出新 JM</text>
<text class="ts" x="430" y="100" text-anchor="middle">申请 Slot</text>
<text class="ts" x="550" y="100" text-anchor="middle">状态下载完</text>
<text class="ts" x="670" y="100" text-anchor="middle">追上积压</text>
<text class="ts" x="70" y="156" text-anchor="middle">0s</text>
<text class="ts" x="190" y="156" text-anchor="middle">50s</text>
<text class="ts" x="310" y="156" text-anchor="middle">52s</text>
<text class="ts" x="430" y="156" text-anchor="middle">57s</text>
<text class="ts" x="550" y="156" text-anchor="middle">87s</text>
<text class="ts" x="670" y="156" text-anchor="middle">视积压而定</text>
<text class="ta" x="130" y="180" text-anchor="middle">这 50 秒只是在等心跳超时</text>
<rect class="bg" x="40" y="196" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="214" text-anchor="middle" dominant-baseline="middle">默认心跳超时 50 秒，是整个恢复过程里最大的一段，而它只是在等发现</text>
<text class="ts" x="380" y="234" text-anchor="middle" dominant-baseline="middle">调小能更快发现，但太小会在 GC 或网络抖动时误判，把好好的 TM 踢掉</text>
</svg>
<figcaption>图 3：恢复时间的大头不是重启，是发现故障和追回积压</figcaption>
</figure>'''

FIG_CHAIN_COST = '''<figure class="fig">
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
</figure>'''

FIG_WM_MIN = '''<figure class="fig">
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
</figure>'''

FIG_WINDOW_STATE = '''<figure class="fig">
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
         '''
一个作业的 Slot 账本，手算一遍就清楚了。假设作业是：

```text
source(p=6) -> map(p=6) -> keyBy -> window(p=12) -> sink(p=4)
```

先看成链：

| 边界 | 并行度 | 转发方式 | 能否成链 |
| --- | --- | --- | --- |
| source → map | 6 → 6 | forward | 能，合并成一个 Task |
| map → window | 6 → 12 | keyBy（hash） | 不能，并行度不同且要跨网络重分布 |
| window → sink | 12 → 4 | rebalance | 不能，并行度不同 |

于是物理上是三组 Task：`source+map` 六个、`window` 十二个、`sink` 四个，共 22 个子任务。

再看 Slot：开启 slot sharing（默认）时，一个 slot 能放下「每个算子各一个子任务」，所以**需要的 slot 数 = 最大并行度 = 12**。按一个 TM 配 4 个 slot 算，3 个 TM 就够了。

关掉 sharing 呢？6 + 12 + 4 = 22 个 slot，需要 6 个 TM——资源翻一倍，换来的只是算子之间的物理隔离。除非某个算子有明确的隔离诉求（比如它会吃掉整台机器的内存），否则这笔钱不值得花。'''),
        ('JM 挂掉之后，那几十秒都花在哪',
         '''
「JM 高可用是生产必选项」这句话，看过恢复时间的分解才有体感：

''' + FIG_JM_FAILOVER + '''

最反直觉的是第一段：**故障发生到被发现，默认要等 50 秒**（`heartbeat.timeout` 默认 50000 毫秒）。这段时间里作业其实已经不工作了，但谁都不知道。真正的选主和重新调度加起来反而只有几秒。

第二大段是状态下载。状态越大这一段越长；RocksDB 增量 Checkpoint 能减少上传量，但恢复时仍要把需要的 SST 文件拉到本地。

最后一段最容易被低估：**追积压**。作业停了 90 秒，上游就堆了 90 秒的数据，恢复后要用高于正常流量的吞吐把它追回来。如果作业平时就跑在 80% 水位上，追积压会很慢甚至追不上——这才是「平时留出 30% 余量」的现实理由，而不是什么保守习惯。

所以缩短恢复时间有三个方向，优先级依次是：调小心跳超时（但别调到会把一次 Full GC 误判成宕机的程度）、控制状态大小、给作业留出追数据的吞吐余量。'''))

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
         '''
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

最常见的误判是以为「并行度都是 6 就一定成链」。`keyBy` 的存在和并行度无关——它必须把相同 key 的记录送到同一个子任务，这是**语义要求**，并行度再怎么对齐也省不掉这次 shuffle。'''),
        ('断链一次，要付出什么',
         '''
成链和不成链，差的不是一点点开销：

''' + FIG_CHAIN_COST + '''

成链时上下游是**同一个线程里的方法调用**，对象直接传引用，没有序列化、没有拷贝、没有网络。断链之后每条记录都要走完整的一套：序列化成字节、写进网络 buffer、（可能跨机器）传输、再反序列化成对象。

这解释了两件事。第一，为什么 `disableChaining()` 要慎用——它换来的是「这个算子能单独看指标」，付出的是整条流的序列化成本。第二，为什么序列化器选型重要：POJO 和 Tuple 有专用序列化器，退化成 Kryo 的类型会慢好几倍，但这个代价只在断链的边界上才付，链内部完全感知不到。

反过来说，如果某个算子确实很重（比如要调外部接口），把它单独拆出来反而是对的：这时它的处理时间远大于序列化开销，而单独成 Task 之后它可以独立扩并行度。**判断标准是两边的量级，不是「链越长越好」。**'''))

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
         '''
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

一个实用的定法：先用历史数据量一下乱序程度的 P99，拿它定 `maxOutOfOrderness`；`allowedLateness` 按业务能接受的「结果多久之后不再变」来定；侧输出永远要配，因为总有数据会迟到得离谱——没配侧输出，这些数据就是静悄悄地消失。'''),
        ('Watermark 卡住不动，先查那个没数据的分区',
         '''
生产上最常见的 Watermark 故障不是「推进太快」，而是**根本不推进**：窗口一直不触发，下游一个结果都没有。原因几乎总是同一个机制：

''' + FIG_WM_MIN + '''

多并行度算子的 Watermark 是**取所有上游输入的最小值**。这是正确性要求：只要还有一路可能发来更早的数据，就不能声明「这个时间点已经过去了」。但它同时意味着，只要有一路长期不发数据，整个作业的时间就冻结在那里。

典型的触发场景有三类：

1. **分区数多于实际有流量的分区**，比如建了 12 个分区但只有 3 个在写。
2. **夜间低峰某些分区彻底没数据**，白天好好的作业，半夜就是不出结果。
3. **按地域或业务线分 topic**，某一路的业务还没上线。

解法是 `WatermarkStrategy.withIdleness(Duration.ofMinutes(1))`：超过这个时长没数据的分区被标记为空闲，暂时退出 min 计算；它一旦恢复发送数据，又会重新参与。

> [!TIP] 空闲检测不是免费的
> 一个分区被标记空闲之后，如果它随后发来很早的数据，这些数据就可能已经算迟到了。所以 idleness 的时长要明显大于该分区正常的数据间隔，否则是在用正确性换推进速度。'''))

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
         '''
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

从 600 MB 到 60 GB，差了一百倍，而业务需求一字没变。差别只在于用的是增量聚合还是全量缓存。'''),
        ('增量聚合与全量缓存，状态差一百倍',
         '''
上面那两个数字的来源，画出来是这样：

''' + FIG_WINDOW_STATE + '''

`ReduceFunction` / `AggregateFunction` 是**增量**的：每来一条就和已有的累加器合并，窗口状态里永远只有一个值。`ProcessWindowFunction` 是**全量**的：它要在触发时拿到窗口里的所有元素，所以 Flink 必须把它们全部缓存下来。

真实需求常常是「既要增量的状态开销，又要全量函数的上下文（窗口起止时间、key）」。Flink 给了组合写法：

```text
.window(...)
.reduce(new MyReduce(), new MyProcessWindowFunction())
```

这样 `reduce` 负责增量合并，`ProcessWindowFunction` 只在触发时拿到**一个已经聚合好的值**，外加窗口元信息。状态开销是增量的，表达能力是全量的。

什么时候真的躲不掉全量缓存？需要窗口内元素的**顺序或完整集合**时：求中位数、取最后 N 条、做窗口内的会话路径分析。这类需求要么接受状态开销，要么换思路——比如用 t-digest 之类的近似算法求分位数，把线性增长的缓存换成常数大小的草图。'''))

if __name__ == '__main__':
    gen()
    print('gen_flink_core done')
