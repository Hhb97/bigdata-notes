#!/usr/bin/env python3
"""Flink 进阶：Flink SQL、CEP、调优、Connector，共 4 篇。"""
from pagegen import write, fig

# 页内第二张图：手写 SVG（pagegen.fig 只支持单行方块流程图）。
# 注意 <figure> 内部不能有空行，check.py 会校验。
FIG_CHANGELOG = '''<figure class="fig">
<svg viewBox="0 0 760 250" class="dg" role="img" aria-label="图 2：聚合查询的输出是带撤回的更新流">
<text class="th" x="380" y="30" text-anchor="middle">聚合结果是更新流，不是追加流</text>
<text class="ts" x="40" y="74" dominant-baseline="middle">输入</text>
<rect class="b1" x="110" y="58" width="130" height="30" rx="7"/>
<text class="tm" x="175" y="74" text-anchor="middle" dominant-baseline="middle">(A, 1)</text>
<rect class="b1" x="255" y="58" width="130" height="30" rx="7"/>
<text class="tm" x="320" y="74" text-anchor="middle" dominant-baseline="middle">(B, 1)</text>
<rect class="b1" x="400" y="58" width="130" height="30" rx="7"/>
<text class="tm" x="465" y="74" text-anchor="middle" dominant-baseline="middle">(A, 1)</text>
<text class="ts" x="560" y="74" dominant-baseline="middle">三条明细</text>
<text class="ts" x="40" y="134" dominant-baseline="middle">输出</text>
<rect class="b2" x="110" y="118" width="130" height="30" rx="7"/>
<text class="tm" x="175" y="134" text-anchor="middle" dominant-baseline="middle">+I (A, 1)</text>
<rect class="b2" x="255" y="118" width="130" height="30" rx="7"/>
<text class="tm" x="320" y="134" text-anchor="middle" dominant-baseline="middle">+I (B, 1)</text>
<rect class="b4" x="400" y="118" width="130" height="30" rx="7"/>
<text class="tm" x="465" y="134" text-anchor="middle" dominant-baseline="middle">-U (A, 1)</text>
<rect class="b4" x="545" y="118" width="130" height="30" rx="7"/>
<text class="tm" x="610" y="134" text-anchor="middle" dominant-baseline="middle">+U (A, 2)</text>
<text class="ts" x="690" y="134" dominant-baseline="middle">4 条</text>
<text class="ts" x="380" y="168" text-anchor="middle">A 的计数从 1 变成 2，要先撤回旧值再发新值</text>
<rect class="bg" x="40" y="186" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="204" text-anchor="middle" dominant-baseline="middle">所以 Sink 必须支持 upsert（有主键），否则 -U/+U 会变成两条重复记录</text>
<text class="ts" x="380" y="224" text-anchor="middle" dominant-baseline="middle">判断方法：查询里有没有聚合或去重——有，输出就是 changelog</text>
</svg>
<figcaption>图 2：三条输入变成四条输出，多出来的那条是撤回</figcaption>
</figure>'''

FIG_CEP_CONTINUITY = '''<figure class="fig">
<svg viewBox="0 0 760 270" class="dg" role="img" aria-label="图 2：严格连续与宽松连续在同一事件流上的匹配差别">
<text class="th" x="380" y="30" text-anchor="middle">严格连续与宽松连续，匹配结果不一样</text>
<text class="ts" x="40" y="74" dominant-baseline="middle">事件流</text>
<rect class="b1" x="110" y="58" width="100" height="30" rx="7"/>
<text class="ts" x="160" y="74" text-anchor="middle" dominant-baseline="middle">fail</text>
<rect class="b1" x="220" y="58" width="100" height="30" rx="7"/>
<text class="ts" x="270" y="74" text-anchor="middle" dominant-baseline="middle">fail</text>
<rect class="b4" x="330" y="58" width="100" height="30" rx="7"/>
<text class="ts" x="380" y="74" text-anchor="middle" dominant-baseline="middle">logout</text>
<rect class="b1" x="440" y="58" width="100" height="30" rx="7"/>
<text class="ts" x="490" y="74" text-anchor="middle" dominant-baseline="middle">fail</text>
<rect class="b2" x="550" y="58" width="100" height="30" rx="7"/>
<text class="ts" x="600" y="74" text-anchor="middle" dominant-baseline="middle">success</text>
<text class="ts" x="40" y="110" dominant-baseline="middle">模式：fail+ → success</text>
<text class="ts" x="40" y="150" dominant-baseline="middle">严格连续</text>
<text class="ts" x="200" y="150" dominant-baseline="middle">logout 打断了前两次</text>
<rect class="b3" x="440" y="138" width="210" height="24" rx="6"/>
<text class="ts" x="545" y="150" text-anchor="middle" dominant-baseline="middle">只匹配到 1 次 fail</text>
<text class="ts" x="40" y="190" dominant-baseline="middle">宽松连续</text>
<rect class="b5" x="110" y="178" width="540" height="24" rx="6"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">跳过 logout，匹配到 3 次 fail</text>
<rect class="bg" x="40" y="214" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="232" text-anchor="middle" dominant-baseline="middle">严格连续精确但容易漏，宽松连续召回高但要下游过滤误报</text>
<text class="ts" x="380" y="252" text-anchor="middle" dominant-baseline="middle">风控场景通常用宽松连续——用户中间刷个页面不该中断失败序列</text>
</svg>
<figcaption>图 2：中间那个 logout 算不算打断，决定了匹配结果</figcaption>
</figure>'''

FIG_BACKPRESSURE = '''<figure class="fig">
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
</figure>'''

FIG_CDC_PHASES = '''<figure class="fig">
<svg viewBox="0 0 760 240" class="dg" role="img" aria-label="图 2：CDC 的快照阶段与增量阶段及其切换点">
<text class="th" x="380" y="30" text-anchor="middle">CDC 两阶段：先快照，再追 binlog</text>
<rect class="bg" x="40" y="60" width="330" height="90" rx="10"/>
<text class="th" x="205" y="80" text-anchor="middle">① 快照阶段</text>
<rect class="b1" x="60" y="94" width="290" height="30" rx="7"/>
<text class="ts" x="205" y="109" text-anchor="middle" dominant-baseline="middle">SELECT 全表，读出历史数据</text>
<text class="ts" x="205" y="138" text-anchor="middle">记下起始 binlog 位点</text>
<line class="la" x1="370" y1="105" x2="400" y2="105" marker-end="url(#arr-a)"/>
<rect class="bg" x="400" y="60" width="320" height="90" rx="10"/>
<text class="th" x="560" y="80" text-anchor="middle">② 增量阶段</text>
<rect class="b3" x="420" y="94" width="280" height="30" rx="7"/>
<text class="ts" x="560" y="109" text-anchor="middle" dominant-baseline="middle">从位点持续读 binlog 变更</text>
<text class="ts" x="560" y="138" text-anchor="middle">+I / -U / +U / -D 事件流</text>
<text class="ta" x="385" y="170" text-anchor="middle">切换点：不重不漏全靠它</text>
<rect class="bg" x="40" y="186" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="204" text-anchor="middle" dominant-baseline="middle">快照期间的新变更必须被增量阶段补上，靠位点和锁机制保证</text>
<text class="ts" x="380" y="224" text-anchor="middle" dominant-baseline="middle">恢复时也要恢复位点——否则要么重跑全量快照，要么丢掉一段变更</text>
</svg>
<figcaption>图 2：难的不是两个阶段本身，是中间那个切换点</figcaption>
</figure>'''

FIG_CHANGELOG_AMPLIFY = '''<figure class="fig">
<svg viewBox="0 0 760 284" class="dg" role="img" aria-label="图 3：撤回流下三条输入放大成四条输出">
<text class="th" x="380" y="28" text-anchor="middle">一条输入，下游可能收到两条消息</text>
<rect class="b1" x="60" y="62" width="200" height="28" rx="7"/>
<text class="ts" x="160" y="76" text-anchor="middle" dominant-baseline="middle">订单 1 · 北京 100</text>
<rect class="b1" x="60" y="100" width="200" height="28" rx="7"/>
<text class="ts" x="160" y="114" text-anchor="middle" dominant-baseline="middle">订单 2 · 北京 150</text>
<rect class="b1" x="60" y="138" width="200" height="28" rx="7"/>
<text class="ts" x="160" y="152" text-anchor="middle" dominant-baseline="middle">订单 3 · 上海 80</text>
<line class="la" x1="260" y1="110" x2="296" y2="114" marker-end="url(#arr-a)"/>
<rect class="b5" x="300" y="84" width="140" height="70" rx="9"/>
<text class="ts" x="370" y="108" text-anchor="middle" dominant-baseline="middle">GROUP BY city</text>
<text class="ts" x="370" y="132" text-anchor="middle" dominant-baseline="middle">撤回模式</text>
<line class="la" x1="440" y1="114" x2="476" y2="114" marker-end="url(#arr-a)"/>
<rect class="b3" x="480" y="60" width="240" height="28" rx="7"/>
<text class="ts" x="600" y="74" text-anchor="middle" dominant-baseline="middle">+I 北京 100</text>
<rect class="b4" x="480" y="96" width="240" height="28" rx="7"/>
<text class="ts" x="600" y="110" text-anchor="middle" dominant-baseline="middle">-U 北京 100 撤回</text>
<rect class="b3" x="480" y="132" width="240" height="28" rx="7"/>
<text class="ts" x="600" y="146" text-anchor="middle" dominant-baseline="middle">+U 北京 250</text>
<rect class="b3" x="480" y="168" width="240" height="28" rx="7"/>
<text class="ts" x="600" y="182" text-anchor="middle" dominant-baseline="middle">+I 上海 80</text>
<text class="ta" x="380" y="216" text-anchor="middle">3 条输入变成 4 条输出，下游写入压力接近翻倍</text>
<rect class="bg" x="40" y="230" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="248" text-anchor="middle" dominant-baseline="middle">有主键就走 upsert 语义，一个 key 只发一条最新值</text>
<text class="ts" x="380" y="268" text-anchor="middle" dominant-baseline="middle">没主键的聚合只能走撤回流，Sink 必须能消费更新消息</text>
</svg>
<figcaption>图 3：省掉的那条 -U，就是 upsert 比撤回便宜的地方</figcaption>
</figure>'''

FIG_CEP_PARTIAL = '''<figure class="fig">
<svg viewBox="0 0 760 290" class="dg" role="img" aria-label="图 3：CEP 的状态是尚未走完的部分匹配而不是事件本身">
<text class="th" x="380" y="28" text-anchor="middle">CEP 存的不是事件，是没走完的半成品</text>
<rect class="b2" x="60" y="58" width="80" height="28" rx="6"/>
<text class="ts" x="100" y="72" text-anchor="middle" dominant-baseline="middle">A</text>
<rect class="b2" x="150" y="58" width="80" height="28" rx="6"/>
<text class="ts" x="190" y="72" text-anchor="middle" dominant-baseline="middle">B</text>
<rect class="b2" x="240" y="58" width="80" height="28" rx="6"/>
<text class="ts" x="280" y="72" text-anchor="middle" dominant-baseline="middle">A</text>
<rect class="b2" x="330" y="58" width="80" height="28" rx="6"/>
<text class="ts" x="370" y="72" text-anchor="middle" dominant-baseline="middle">B</text>
<rect class="b2" x="420" y="58" width="80" height="28" rx="6"/>
<text class="ts" x="460" y="72" text-anchor="middle" dominant-baseline="middle">A</text>
<rect class="b2" x="510" y="58" width="80" height="28" rx="6"/>
<text class="ts" x="550" y="72" text-anchor="middle" dominant-baseline="middle">C</text>
<text class="ts" x="640" y="72" dominant-baseline="middle">事件流</text>
<text class="ts" x="24" y="152" dominant-baseline="middle">部分匹配</text>
<rect class="b1" x="100" y="106" width="200" height="26" rx="6"/>
<text class="ts" x="200" y="119" text-anchor="middle" dominant-baseline="middle">A B · 等 C</text>
<rect class="b1" x="100" y="140" width="200" height="26" rx="6"/>
<text class="ts" x="200" y="153" text-anchor="middle" dominant-baseline="middle">A B · 等 C</text>
<rect class="b4" x="100" y="174" width="200" height="26" rx="6"/>
<text class="ts" x="200" y="187" text-anchor="middle" dominant-baseline="middle">A · 等 B</text>
<text class="ta" x="470" y="119" text-anchor="middle">每出现一个 A，就开一条新分支</text>
<text class="ta" x="470" y="153" text-anchor="middle">在 C 到来之前它们都占着状态</text>
<text class="ta" x="470" y="187" text-anchor="middle">within 到期才会被清掉</text>
<text class="ta" x="380" y="222" text-anchor="middle">状态量 = 活跃 key 数 × within 内的分支数</text>
<rect class="bg" x="40" y="236" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="254" text-anchor="middle" dominant-baseline="middle">不写 within，这些半成品永远不过期，状态只增不减</text>
<text class="ts" x="380" y="274" text-anchor="middle" dominant-baseline="middle">宽松连续能匹配得更多，代价就是同时活着的分支更多</text>
</svg>
<figcaption>图 3：换一个计数单位看 CEP，成本从哪来就一目了然</figcaption>
</figure>'''

FIG_PARALLEL_CEILING = '''<figure class="fig">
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
</figure>'''

FIG_SCHEMA_PROPAGATE = '''<figure class="fig">
<svg viewBox="0 0 760 280" class="dg" role="img" aria-label="图 3：一次加列在 CDC 链路各跳上的不同表现">
<text class="th" x="380" y="28" text-anchor="middle">加一列，这条链上每一跳的反应都不一样</text>
<rect class="b1" x="25" y="62" width="126" height="36" rx="8"/>
<text class="ts" x="88" y="80" text-anchor="middle" dominant-baseline="middle">业务库</text>
<line class="l" x1="151" y1="80" x2="169" y2="80" marker-end="url(#arr)"/>
<rect class="b1" x="171" y="62" width="126" height="36" rx="8"/>
<text class="ts" x="234" y="80" text-anchor="middle" dominant-baseline="middle">binlog</text>
<line class="l" x1="297" y1="80" x2="315" y2="80" marker-end="url(#arr)"/>
<rect class="b2" x="317" y="62" width="126" height="36" rx="8"/>
<text class="ts" x="380" y="80" text-anchor="middle" dominant-baseline="middle">CDC Source</text>
<line class="l" x1="443" y1="80" x2="461" y2="80" marker-end="url(#arr)"/>
<rect class="b4" x="463" y="62" width="126" height="36" rx="8"/>
<text class="ts" x="526" y="80" text-anchor="middle" dominant-baseline="middle">Flink 作业</text>
<line class="l" x1="589" y1="80" x2="607" y2="80" marker-end="url(#arr)"/>
<rect class="b4" x="609" y="62" width="126" height="36" rx="8"/>
<text class="ts" x="672" y="80" text-anchor="middle" dominant-baseline="middle">湖表与下游</text>
<rect class="bg" x="25" y="112" width="126" height="72" rx="8"/>
<text class="ts" x="88" y="132" text-anchor="middle">加了一列</text>
<text class="ts" x="88" y="152" text-anchor="middle">DDL 执行完</text>
<text class="ts" x="88" y="172" text-anchor="middle">源头完成</text>
<rect class="bg" x="171" y="112" width="126" height="72" rx="8"/>
<text class="ts" x="234" y="132" text-anchor="middle">自动带上</text>
<text class="ts" x="234" y="152" text-anchor="middle">ROW 格式</text>
<text class="ts" x="234" y="172" text-anchor="middle">天然包含</text>
<rect class="bg" x="317" y="112" width="126" height="72" rx="8"/>
<text class="ts" x="380" y="132" text-anchor="middle">能解析</text>
<text class="ts" x="380" y="152" text-anchor="middle">新列出现</text>
<text class="ts" x="380" y="172" text-anchor="middle">在变更流里</text>
<rect class="bg" x="463" y="112" width="126" height="72" rx="8"/>
<text class="ts" x="526" y="132" text-anchor="middle">要看情况</text>
<text class="ts" x="526" y="152" text-anchor="middle">加列一般可以</text>
<text class="ts" x="526" y="172" text-anchor="middle">改类型会失败</text>
<rect class="bg" x="609" y="112" width="126" height="72" rx="8"/>
<text class="ts" x="672" y="132" text-anchor="middle">要手动</text>
<text class="ts" x="672" y="152" text-anchor="middle">湖表 schema</text>
<text class="ts" x="672" y="172" text-anchor="middle">不会自己跟着变</text>
<text class="ta" x="380" y="212" text-anchor="middle">前三跳自动，后两跳要人盯，这就是变更管理的边界</text>
<rect class="bg" x="40" y="226" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="244" text-anchor="middle" dominant-baseline="middle">加列通常安全，改类型和改主键几乎必然要重跑</text>
<text class="ts" x="380" y="264" text-anchor="middle" dominant-baseline="middle">所以要把源库的 DDL 变更纳入发布流程，而不是事后救火</text>
</svg>
<figcaption>图 3：靠告警发现 schema 变了，永远慢一步——那一步里数据已经错了</figcaption>
</figure>'''


def gen():
    write(
        'flinkadv/flink-sql', '进阶', ['Flink SQL', 'Table API', '动态表', 'CDC'],
        'Flink SQL 与 Table API：动态表、连续查询、CDC 与维表关联',
        'Flink SQL 与 Table API',
        ['Flink SQL 把流看成动态表，查询是连续查询，结果也是不断更新的动态表。',
         'Table API 与 SQL 共用同一套 Catalog 与优化器，区别是编程风格。',
         'CDC 接入 + 维表关联是 Flink SQL 在实时数仓中最常见的组合。'],
        [
            ('## 一、动态表与连续查询', '''
传统 SQL 作用于静态表并返回固定结果；Flink SQL 作用于**动态表**：

- 输入表随数据到来不断变化。
- 查询是**连续查询**，永不结束，持续产出结果。
- 输出也是动态表：结果流可以是追加（append-only）或更新（changelog，含 UPDATE/DELETE）。

> [!NOTE] Changelog 模式
> 聚合结果往往是更新流（如 UV 变化），下游 Sink 必须支持 upsert（如 Kafka upsert、JDBC upsert、主键表），否则会出现重复记录。

''' + FIG_CHANGELOG + '''

图里三条输入变成了四条输出，多出来的那条是**撤回**（`-U`）。A 的计数从 1 变成 2，Flink 不能只发一条新值，必须先撤回旧值再发新值，下游才能算对。

判断一个查询输出的是追加流还是更新流，看一个点就够了：**有没有聚合或去重**。`SELECT * FROM t WHERE ...` 是追加流，`GROUP BY` / `COUNT DISTINCT` / `ROW_NUMBER` 去重都是更新流。是更新流，Sink 就必须有主键并支持 upsert。'''),
            ('## 二、典型 SQL 能力', '''
| 能力 | 说明 | 场景 |
| --- | --- | --- |
| 窗口 TVF | TUMBLE/HOP/SESSION 表函数 | 时间窗口聚合 |
| 维表 JOIN | 流表与维度表关联 | 补商品名、用户信息 |
| Temporal Table | 按时间版本关联维表 | 关联历史快照 |
| MATCH_RECOGNIZE | SQL 版 CEP | 序列模式识别 |
| CDC Connector | 捕获数据库变更 | 实时入仓 |

时态表（Temporal Table）关联解决「用哪个时刻的维表数据」问题，避免维表更新导致历史结果被重算。'''),
            ('## 三、实践注意点', '''
- 明确结果流是 append 还是 changelog，选对 Sink（upsert-Kafka / 主键表）。
- 维表关联要考虑缓存与异步 IO，避免每条记录查一次外部库。
- SQL 的 Watermark 通过 `WATERMARK FOR` 声明，语义与 DataStream 一致。'''),
        ],
        fig([(20,60,150,42,'CDC 源表','动态表','b1'),(195,60,150,42,'连续查询','SQL 逻辑','b2'),(370,60,150,42,'结果表','changelog','b3'),(545,60,195,42,'Upsert Sink','主键表','b5')],
            [(170,81,195,81,'l'),(345,81,370,81,'l'),(520,81,545,81,'l')],
            '图 1：Flink SQL 从 CDC 到 Upsert Sink 的典型链路',
            foot='结果是更新流时，下游必须支持 upsert'),
        ('流是动态表，查询是连续查询，结果可能是更新流',
         ['先判断结果是否 upsert，再选 Sink，否则数据会重复。',
          '维表关联要管理缓存与异步 IO，避免成为瓶颈。',
          '时态表关联解决历史一致性，比普通 JOIN 更适合维表变更场景。'],
         ('Flink SQL 不等于离线 SQL', '它永不结束、持续输出，且有时间与状态语义，拿离线 SQL 经验直接套用会出错。')),
        [
            '把聚合更新流写进 append-only Sink，产生大量重复记录。',
            '维表关联同步查库，吞吐被外部数据库拖垮。',
            '忘记声明 Watermark，窗口一直不触发。',
        ],
        [
            ('什么是动态表与连续查询？', '动态表是随时间变化的表，连续查询在其上运行且永不结束，持续产出更新的结果表。'),
            ('为什么聚合结果需要 upsert Sink？', '聚合结果是更新流（同一 key 会反复更新），若写入 append-only Sink 会产生重复记录。'),
            ('时态表关联解决什么问题？', '按业务时间关联维表的历史版本，避免维表后续更新导致历史结果被重算或关联错误。'),
            ('Flink SQL 中 Watermark 如何声明？', '在建表 DDL 中用 WATERMARK FOR 语句声明时间属性与延迟策略，语义与 DataStream API 一致。'),
        ],
        ('先判结果流类型，再选 Sink，最后处理维表与时间',
         '''
同一张订单表，三条 SQL，结果流的类型完全不同：

```sql
-- A：追加流（append-only）
SELECT user_id, amount FROM orders WHERE amount > 100;

-- B：更新流（撤回），没有主键
SELECT city, sum(amount) FROM orders GROUP BY city;

-- C：更新流（upsert），GROUP BY 的键就是主键
SELECT user_id, max(amount) FROM orders GROUP BY user_id;
```

然后才轮到选 Sink，因为 Sink 能不能接，取决于上面这个类型：

| 结果流 | 普通 kafka | upsert-kafka | JDBC（有主键） |
| --- | --- | --- | --- |
| A 追加 | 可以 | 可以 | 可以 |
| B 撤回 | **不行** | 不行，没有主键 | 不行 |
| C 更新 | **不行** | 可以 | 可以 |

B 和 C 写普通 Kafka 会在编译期就报错，大意是「这个 Sink 不支持消费更新消息」。很多人第一反应是去查 Kafka 配置，其实问题在 SQL 这一侧：**是查询产生了更新流，不是 Sink 坏了**。

两条出路：给结果定义主键改用 `upsert-kafka`，或者把 changelog 原样序列化出去让下游自己处理。

维表 join 是第三个坑。写成普通 join 时，Flink 会把维表也当成一条流，整张表进状态并永久保留；维表 100 万行就是 100 万条状态，而且维表更新后历史结果不会回溯。正确写法是 lookup join：

```sql
JOIN dim_user FOR SYSTEM_TIME AS OF o.proc_time AS u ON o.user_id = u.id
```

它在每条数据到来时去维表查一次（可配缓存），不进状态——语义是「用当时的维表值」，这通常也正是业务想要的。'''),
        ('一条 GROUP BY，下游要收到几条消息',
         '''
撤回流的代价常被低估。`GROUP BY city` 这样的聚合，每来一条新数据都要修正之前发出去的结果，而修正的方式是**先撤回旧值，再发送新值**：

''' + FIG_CHANGELOG_AMPLIFY + '''

3 条输入变成 4 条输出。数据越多、同一个 key 被更新得越频繁，放大比例越接近 2 倍——下游要承受的是双倍写入量，以及「同一个 key 反复被改」的压力。

能不能只发一条？能，前提是**下游认主键**。`upsert-kafka` 和带主键的 JDBC Sink 走的是 upsert 语义：同一个 key 只发最新值，收到的人按主键覆盖，省掉的正是那条 `-U`。

所以这里有一个递进的判断：

1. 查询产生的是追加流还是更新流？看有没有聚合、有没有可能修改已经发出的结果。
2. 如果是更新流，结果有没有明确的主键？有就走 upsert，消息量直接少一半。
3. 两者都没有，就只能用撤回流，并且要确认下游能正确处理 `-U`——不少存储会把它当成一条普通插入，结果是数字越算越大，而且没有任何报错。

> [!TIP] mini-batch 能压掉一部分放大
> 开启 `table.exec.mini-batch`，Flink 会把一小段时间内对同一个 key 的多次更新合并成一次再输出。对热点 key 多的聚合，这个开关常常比加并行度管用得多。'''))

    write(
        'flinkadv/cep', '进阶', ['Flink', 'CEP', '复杂事件', '模式匹配'],
        'CEP 复杂事件处理：模式定义、匹配策略与超时处理',
        'CEP 复杂事件处理',
        ['CEP 用于在事件流中识别序列模式，如「登录后 5 分钟内连续 3 次密码错误」。',
         '模式由一系列条件与量词组成，匹配结果按严格/宽松/非确定连续性策略产出。',
         'CEP 依赖状态保存部分匹配，状态随模式复杂度增长，需要控制超时与规模。'],
        [
            ('## 一、典型应用场景', '''
- 风控：短时间多次失败登录后成功。
- 运维：告警风暴（N 分钟内同类告警超过阈值）。
- 用户行为：浏览 → 加购 → 未支付的路径识别。
- IoT：设备温度持续上升且未收到心跳。'''),
            ('## 二、模式定义要素', '''
| 要素 | 说明 |
| --- | --- |
| Pattern | 定义事件条件（如 event.name = 'login_fail'） |
| 量词 | times(n)、times(n, m)、oneOrMore、optional |
| 连续性 | 严格（相邻）、宽松（允许中间事件）、非确定 |
| 时间约束 | within(Time.minutes(5)) 限定整个模式时间窗 |
| 匹配后策略 | 跳过到下一个、从当前继续等 |

> [!TIP] 连续性的选择
> 严格连续要求事件紧邻，最精确但容易漏；宽松连续允许中间有其他事件，召回高但需下游过滤误报。

''' + FIG_CEP_CONTINUITY + '''

同一条事件流、同一个模式，连续性选得不同，结果差很远：严格连续下中间那个 `logout` 把前两次失败打断了，只能匹配到 1 次；宽松连续会跳过它，匹配到 3 次。

**风控场景通常用宽松连续**——用户在两次登录失败之间刷个页面是很正常的事，不该让它中断失败序列。代价是会多出一些误报，要靠下游规则再过一遍。'''),
            ('## 三、超时与状态控制', '''
`within` 限定模式最长持续时间，超时后触发超时函数（如「超时未支付」）。没有时间边界的模式会让部分匹配状态无限增长——生产环境必须给模式加时间约束。

部分匹配保存在状态中，复杂模式（多量词、多分支）会显著放大状态量，需评估 key 基数与峰值流量。'''),
        ],
        fig([(20,60,150,42,'事件流','按 key 分区','b1'),(195,60,150,42,'模式匹配','状态保存部分匹配','b2'),(370,60,150,42,'时间约束','within','b3'),(545,60,195,42,'匹配结果','告警/画像','b5')],
            [(170,81,195,81,'l'),(345,81,370,81,'l'),(520,81,545,81,'l')],
            '图 1：CEP 从事件流到模式结果的链路',
            foot='时间约束与状态控制是生产可用性的关键'),
        ('模式定义事件序列，连续性决定松紧，时间约束控制状态',
         ['CEP 的价值是从「事件」识别「行为」，比单条规则表达力强。',
          '宽松连续召回高但误报多，严格连续精确但易漏。',
          '没有 within 的模式会让部分匹配状态无限增长。'],
         ('CEP 不是 SQL 的替代品', '简单过滤聚合用 SQL 更高效，CEP 适合跨事件的序列模式。')),
        [
            '模式不加时间约束，部分匹配状态无限增长。',
            '把宽松连续用于高风险风控，误报激增。',
            'CEP 与窗口混淆：CEP 关注序列顺序，窗口关注时间分桶。',
        ],
        [
            ('CEP 适合解决什么问题？', '识别事件序列模式，如风控的连续失败登录、运维告警风暴、用户行为路径与 IoT 异常序列。'),
            ('严格连续与宽松连续有什么区别？', '严格连续要求事件紧邻、精度高但易漏；宽松连续允许中间事件，召回高但需过滤误报。'),
            ('为什么 CEP 模式必须加时间约束？', 'within 限定模式最长持续时间，超时清理部分匹配状态，否则状态会随流量无限增长。'),
            ('CEP 与窗口的区别是什么？', '窗口按时间把流切成桶做聚合；CEP 关注事件之间的顺序与时序关系，识别行为模式。'),
        ],
        ('模式、连续性、时间约束三者决定 CEP 的正确性与成本',
         '''
一个很典型的风控模式：五分钟内连续三次登录失败，然后成功登录。

```text
begin("fail").where(登录失败).times(3).consecutive()
  .followedBy("success").where(登录成功)
  .within(Time.minutes(5))
```

三个写法各自在控制一件事：

- **`times(3)` 配不配 `consecutive()`**——加了是严格连续，三次失败之间不能夹任何别的事件；不加是宽松连续，中间可以夹（「失败、浏览、失败、下单、失败」也算）。业务含义差别很大：严格连续更接近「有人在机器爆破」，宽松连续更接近「这个账号这段时间不太对」。
- **`followedBy` 还是 `next`**——`next` 要求紧邻，`followedBy` 允许中间有其他事件。
- **`within(5 分钟)`**——它不只是业务时间窗口，更是**状态清理的唯一依据**。

最后这条决定了成本。把数字代进去：活跃用户 100 万，每人 5 分钟内平均 3 条登录相关事件，每条在 NFA 里占约 200 字节：

```text
状态量 ≈ 100 万 × 3 × 200 B ≈ 600 MB
```

600 MB 可以接受。但如果漏写 `within`，这些没走完的部分匹配**永远不会过期**——状态只增不减，跑几天就能把 TM 的磁盘撑满，而且 Checkpoint 会越做越慢直到超时。`within` 不是可选参数，它是 CEP 作业能不能长期稳定运行的前提。'''),
        ('CEP 存的不是事件，是没走完的半成品',
         '''
理解 CEP 的状态成本，关键是换一个计数单位：

''' + FIG_CEP_PARTIAL + '''

模式 `A → B → C` 在事件流上跑的时候，每遇到一个 A，NFA 就开出一条新的部分匹配分支。这条分支要一直留着，直到它等到 C（匹配成功，输出并释放），或者等到超时（`within` 到期，丢弃并释放）。在那之前，它一直占着状态。

这解释了几件直觉上不太好理解的事：

**为什么宽松连续比严格连续贵得多。** 严格连续下，一旦出现不匹配的事件，这条分支立刻作废；宽松连续下它会一直等着，于是同时存活的分支数量大得多。模式里再有 `oneOrMore()` 这种可变长度的量词，分支数会组合式增长。

**为什么「流量大但模式简单」不一定便宜。** 成本取决于有多少条分支同时活着，而不是流量本身。一个 `A → B` 的简单模式，如果 A 极其常见而 B 极其罕见，那么几乎每个 A 都会变成一条长期挂着的分支。

**为什么要把 `within` 调小。** 它直接决定分支的存活时间。5 分钟改成 1 分钟，同时存活的分支数差不多降到五分之一。

所以 CEP 作业的调优顺序是：先确认 `within` 尽可能贴近业务真实需要，再确认连续性语义是不是真要那么松，最后才考虑加并行度——前两项能降一个数量级，最后一项只能线性摊薄。'''))

    write(
        'flinkadv/tuning', '深入', ['Flink', '反压', '并行度', '性能调优'],
        'Flink 并行度、反压与性能调优：定位瓶颈的系统方法',
        '并行度、反压与性能调优',
        ['并行度决定算子并发能力；不是越大越好，受 Slot、下游吞吐与数据倾斜约束。',
         '反压是下游处理慢导致上游被阻塞的现象，本质是整个链路的最慢环节。',
         '调优前先定位瓶颈：看反压、繁忙度、GC、状态大小，再动手调参。'],
        [
            ('## 一、并行度设计', '''
并行度受三层约束：

1. **集群层**：总 Slot 数决定上限。
2. **算子层**：Source 并行度受分区数限制（如 Kafka 分区数）。
3. **数据层**：keyBy 后的热点 key 会让部分子任务成为瓶颈，加并行度无效。

> [!TIP] Source 并行度
> Kafka Source 并行度通常不超过分区数，否则部分并行实例空闲。需要更高并发时先增加分区数。'''),
            ('## 二、反压的定位与处理', '''
反压（backpressure）表示下游无法及时消费，上游被阻塞。定位方法：

- Web UI 的 BackPressure 视图，看哪个算子处于 HIGH 忙。
- 观察各算子的 busyTimeMsPerSecond，找出最忙的子任务。
- 检查是否存在数据倾斜（某些子任务处理量远超其他）。

处理手段：提升瓶颈算子并行度、优化热点 key（加盐/两阶段聚合）、优化状态访问、扩容资源。

''' + FIG_BACKPRESSURE + '''

**反压是从下游往上游传的，所以报警的位置和该治的位置不是同一个。** 图里 window 算子 busy 95% 处理不过来，它的输入缓冲被占满，上游 map 写不进去也被阻塞，再往上 Source 也停了——Web UI 上 Source 显示反压「高」，但改 Source 的并行度毫无用处。

定位的正确顺序是：沿着链路往下游找，**第一个 `busyTimeMsPerSecond` 接近 1000 而下游不反压的算子**，就是真正的瓶颈。'''),
            ('## 三、常见性能问题与对策', '''
| 现象 | 可能原因 | 对策 |
| --- | --- | --- |
| Checkpoint 频繁超时 | 反压严重、状态过大 | 优化瓶颈、非对齐 Checkpoint、增量快照 |
| 延迟逐步升高 | 状态膨胀、GC 压力大 | TTL、RocksDB 调优、堆外内存 |
| 部分子任务特别慢 | 数据倾斜 | key 加盐、两阶段聚合 |
| 吞吐上不去 | Source 分区不足、串行段 | 增加分区、消除不必要的链断开 |'''),
        ],
        fig([(20,60,150,44,'Source','看分区数','b1'),(195,60,150,44,'map/filter','看 CPU','b2'),(370,60,150,44,'keyBy 聚合','看倾斜','b3'),(545,60,195,44,'Sink','看下游写入','b5')],
            [(170,82,195,82,'l'),(345,82,370,82,'l'),(520,82,545,82,'l')],
            '图 1：沿数据流逐段定位反压源头',
            foot='反压源头是最慢的算子，优化它比全局调参更有效'),
        ('先找最慢环节，再调对应参数，别全局盲调',
         ['反压是现象，根因通常是某个算子慢或数据倾斜。',
          '并行度受分区数与热点 key 限制，盲目加大会浪费资源。',
          'Checkpoint 超时往往是反压的连锁反应，先解决瓶颈。'],
         ('反压不等于 CPU 高', '反压也可能来自 IO 等待（写库慢、网络慢），此时 CPU 可能很低。')),
        [
            '看到延迟高就全局加并行度，忽略热点 key 与下游瓶颈。',
            'Source 并行度设得远超 Kafka 分区数，资源浪费。',
            'Checkpoint 超时就调大 timeout，不解决根本反压。',
        ],
        [
            ('反压的本质是什么？如何定位？', '下游处理慢导致上游阻塞，根因是链路最慢环节。通过 BackPressure 视图与 busyTimeMsPerSecond 找到忙的算子，并检查数据倾斜。'),
            ('为什么并行度不是越大越好？', '受总 Slot、Source 分区数与热点 key 限制；超过分区数的并行实例空闲，热点 key 场景下加并行度无效。'),
            ('数据倾斜有什么典型解法？', '对热点 key 加盐打散后两阶段聚合，或单独的旁路处理热点数据。'),
            ('Checkpoint 频繁超时通常说明什么？', '常说明反压严重或状态过大；应优先解决瓶颈算子、使用非对齐或增量 Checkpoint，而不是单纯增大超时。'),
        ],
        ('沿数据流找最慢算子，优先处理倾斜与下游 IO',
         '''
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

多数情况下 2 和 3 一起上，1 根本用不着。这就是「先找最慢环节，再调对应参数」的价值：**同样的效果，一个要 64 倍资源，一个不要**。'''),
        ('并行度不是越大越好，它有三个天花板',
         '''
加并行度是最容易想到的办法，也最容易白加：

''' + FIG_PARALLEL_CEILING + '''

**一、Source 的分区数。** Kafka 48 个分区，Source 并行度配 64，多出来的 16 个实例一条数据都读不到，纯占 Slot。而且它们还会让 Watermark 出问题——没有数据的实例不推进水位，整个作业的时间都会被它们拖住，除非配了 `withIdleness`。

**二、热点 key 的数量。** `keyBy` 之后，同一个 key 的所有数据必然落在同一个子任务上。如果 80% 的流量集中在一个 key 上，并行度从 8 加到 80，那个倒霉的子任务还是要处理 80% 的数据。这时加并行度不但没用，还让另外 79 个实例闲着占资源。

**三、下游能接的连接数。** 每个 Sink 子任务通常持有自己的连接。并行度 200 意味着数据库上 200 条连接，而很多生产库的连接数上限本来就只有几百——瓶颈于是从 Flink 转移到了数据库，而且是以数据库被打爆的形式转移的。

所以扩容前先回答：现在撞的是哪一个？

- 撞分区数 → 先扩分区（注意会打乱 key 的归属）。
- 撞热点 key → 加盐打散做两阶段聚合，或者把热点单独旁路。
- 撞连接数 → 用连接池、批量写入，或者在 Sink 前先 keyBy 收敛并发。

这三条都处理完还不够快，加并行度才会真正见效。'''))

    write(
        'flinkadv/connectors', '进阶', ['Flink', 'Connector', 'CDC', 'Kafka'],
        'Connector 生态与 CDC 接入：Source/Sink 语义与实时入湖',
        'Connector 生态与 CDC 接入',
        ['Connector 是 Flink 与外部系统的桥梁，Source 决定输入语义，Sink 决定输出一致性。',
         'CDC 把数据库的变更流捕获为事件，是实时数仓的事实标准入口。',
         '选择 Connector 时要确认它支持的时间语义、一致性级别与并发能力。'],
        [
            ('## 一、常见 Connector 分类', '''
| 类型 | 代表 | 关键能力 |
| --- | --- | --- |
| 消息 | Kafka、Pulsar | 分区、重放、事务写入 |
| 数据库 | JDBC、MySQL CDC | 维表查询、变更捕获 |
| 文件/湖 | FileSystem、Iceberg、Hudi | 批量写出、ACID 表语义 |
| 缓存/检索 | Redis、Elasticsearch | 点查更新、搜索写入 |

> [!NOTE] Source 语义差异
> Kafka Source 可精确按 offset 恢复；CDC Source 需记录 binlog 位点并配合快照阶段，才能在恢复时不丢不改。'''),
            ('## 二、CDC 工作流程', '''
Debezium/Flink CDC 读取数据库 binlog，把 INSERT/UPDATE/DELETE 转成变更事件流：

1. **快照阶段**：读取全量历史数据。
2. **增量阶段**：持续读 binlog 变更。
3. **一致性切换**：保证快照与增量之间不重不漏（依赖位点与锁机制）。

接入 Flink SQL 后可直接得到一张 changelog 动态表，配合 upsert Sink 构建实时数仓 ODS 层。

''' + FIG_CDC_PHASES + '''

两个阶段本身都不难，难的是中间那个**切换点**：快照读到一半时数据库又发生了新的变更，这些变更既不在快照里，又早于增量的起始位点，稍不注意就会丢。实现上要么先加锁拿到一致性位点，要么用 Flink CDC 的无锁算法按 chunk 切分并校验。

恢复时也要恢复位点。位点丢了只有两个结果：重跑一次全量快照（慢且压数据库），或者从当前位点开始（中间那段变更永久丢失）。'''),
            ('## 三、实践注意点', '''
- 确认数据库开启 binlog 且格式（ROW）正确。
- CDC 快照阶段对源库有压力，需在低峰执行并控制并发。
- Schema 变更（加列/改类型）要评估对下游与状态兼容性的影响。'''),
        ],
        fig([(20,60,150,44,'业务库','binlog','b1'),(195,60,150,44,'CDC Source','快照+增量','b2'),(370,60,150,44,'Flink 计算','清洗/关联','b3'),(545,60,195,44,'湖/OLAP','upsert 写入','b5')],
            [(170,82,195,82,'l'),(345,82,370,82,'l'),(520,82,545,82,'l')],
            '图 1：CDC 驱动的实时入湖链路',
            foot='快照与增量的无缝切换是 CDC 正确性的关键'),
        ('Source 定输入语义，Sink 定输出一致性，CDC 是实时入口',
         ['选 Connector 先看一致性级别与并发能力，再看易用性。',
          'CDC 的难点在快照与增量切换的不重不漏。',
          'Schema 变更会沿链路传导，需纳入变更管理。'],
         ('CDC 不是普通消息队列', '它承载的是数据库变更语义（含主键、更新前后镜像），消费端必须按 changelog 处理。')),
        [
            '未开 ROW 格式 binlog 导致 CDC 无法解析变更。',
            '业务高峰做全量快照，拖垮源库。',
            '把 changelog 写入 append-only 表，产生重复数据。',
        ],
        [
            ('选择 Connector 时要确认哪些能力？', '时间语义、一致性级别、并发能力、是否支持重放，以及与下游表格式的兼容性。'),
            ('CDC 为什么需要快照与增量切换？', '全量快照读取历史，增量读 binlog；两者必须无缝衔接才能保证不重不漏。'),
            ('CDC 对源库有什么影响？', '全量快照阶段有读压力，需在低峰执行并控制并发；同时要求 binlog 开启且为 ROW 格式。'),
            ('Schema 变更为什么需要特别管理？', '变更会沿链路影响 Flink 状态兼容性与下游表结构，处理不当会导致恢复失败或数据错乱。'),
        ],
        ('先确认语义，再确认一致性，最后确认运维影响',
         '''
CDC 最容易低估的是**全量快照阶段对源库的压力**。一张 2 亿行、80 GB 的订单表：

```text
chunk 大小 8096 行  →  约 24700 个 chunk
快照并行度 8，单 chunk 约 200 ms
耗时 ≈ 24700 × 0.2 / 8 ≈ 618 秒 ≈ 10 分钟
```

10 分钟听起来不长，但这 10 分钟里源库要多承受 80 GB 的顺序读：InnoDB 的 buffer pool 会被这些历史数据刷掉一大半，线上查询的缓存命中率随之掉下来。**真正的影响不是快照本身慢，是快照期间业务查询变慢。**

三个开关，按性价比排序：

1. **`scan.startup.mode`。** `initial` 是全量加增量，`latest-offset` 是只读新变更。如果历史数据已经通过别的方式入湖了，就不该再跑一次全量——这是最省事的一招，很多人根本没意识到可以选。
2. **读备库。** 快照走只读副本，主库完全不受影响。有备库的话这就是最优解。
3. **`scan.incremental.snapshot.chunk.size`。** 调小 chunk 能让单次查询更轻、对源库更友好，但 chunk 总数变多、总耗时变长。这是「压力峰值」和「总时长」之间的权衡。

还有两个前置条件，不满足根本跑不起来：binlog 必须开启且为 **ROW** 格式（`STATEMENT` 格式解析不出变更前后的值），`binlog_row_image` 要是 `FULL`，否则 UPDATE 的前镜像不全，下游没法做撤回。'''),
        ('加一列，这条链上每一跳的反应都不一样',
         '''
Schema 变更是 CDC 链路最常见的事故源，因为它在不同的跳上行为完全不同：

''' + FIG_SCHEMA_PROPAGATE + '''

**源库到 binlog：自动。** ROW 格式的 binlog 本来就带完整行镜像，加了列自然就带上了。

**binlog 到 CDC Source：自动。** Debezium 和 Flink CDC 能解析出新的列结构，新列会出现在变更流里。

**CDC Source 到 Flink 作业：看情况。** 如果作业的表定义里没有这一列，它会被忽略——不报错，但也拿不到。如果是**改类型**（比如 `INT` 改成 `BIGINT`），状态序列化器可能不兼容，从 Savepoint 恢复时直接失败。

**Flink 作业到湖表：要手动。** 湖表的 schema 不会自己跟着变。Iceberg 支持 schema evolution，但要有人去执行加列，而且要在写入作业更新之前做——顺序反了会写失败。

一条经验规律：

| 变更类型 | 风险 | 处理 |
| --- | --- | --- |
| 加列（可空） | 低 | 湖表先加列，再更新作业 |
| 删列 | 中 | 先确认没有下游在读，湖表保留该列即可 |
| 改类型 | **高** | 几乎必然要重跑，按新结构重建 |
| 改主键 | **高** | upsert 语义彻底变了，必须重建 |

所以 CDC 链路真正该做的事，不是等出问题再查，而是**把源库的 DDL 变更纳入发布流程**：业务侧要改表结构时，数据侧要能提前收到通知，排一次同步变更。靠告警去发现 schema 变了，永远慢一步，而那一步里数据已经错了。'''))

if __name__ == '__main__':
    gen()
    print('gen_flink_adv done')
