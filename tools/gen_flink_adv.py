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
         '这四步构成 Flink SQL 落地的关键路径。'))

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
         '生产使用前先评估状态规模与误报率。'))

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
         '这是从现象到根因的可靠路径，避免无效调参。'))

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
         '这三点决定一个 Connector 能否在生产可靠使用。'))

if __name__ == '__main__':
    gen()
    print('gen_flink_adv done')
