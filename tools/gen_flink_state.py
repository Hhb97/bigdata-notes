#!/usr/bin/env python3
"""状态与容错：状态后端、Checkpoint、Exactly-Once、Savepoint，共 4 篇。"""
from pagegen import write, fig

# 页内第二张图：手写 SVG（pagegen.fig 只支持单行方块流程图）。
# 注意 <figure> 内部不能有空行，check.py 会校验。
FIG_STATE_BACKEND = '''<figure class="fig">
<svg viewBox="0 0 760 250" class="dg" role="img" aria-label="图 2：HashMap 与 RocksDB 两种状态后端的存放位置对比">
<text class="th" x="380" y="30" text-anchor="middle">状态放哪：堆内对象 vs 堆外本地 DB</text>
<rect class="bg" x="40" y="56" width="330" height="140" rx="10"/>
<text class="th" x="205" y="78" text-anchor="middle">HashMap</text>
<rect class="b1" x="60" y="92" width="290" height="34" rx="7"/>
<text class="ts" x="205" y="109" text-anchor="middle" dominant-baseline="middle">TaskManager JVM 堆内存</text>
<rect class="b2" x="60" y="134" width="290" height="34" rx="7"/>
<text class="ts" x="205" y="151" text-anchor="middle" dominant-baseline="middle">Java 对象，直接读写</text>
<text class="ta" x="205" y="182" text-anchor="middle">快，但受堆大小限制</text>
<rect class="bg" x="390" y="56" width="330" height="140" rx="10"/>
<text class="th" x="555" y="78" text-anchor="middle">RocksDB</text>
<rect class="b3" x="410" y="92" width="290" height="34" rx="7"/>
<text class="ts" x="555" y="109" text-anchor="middle" dominant-baseline="middle">TM 本地磁盘（堆外）</text>
<rect class="b4" x="410" y="134" width="290" height="34" rx="7"/>
<text class="ts" x="555" y="151" text-anchor="middle" dominant-baseline="middle">序列化字节，需反序列化</text>
<text class="ta" x="555" y="182" text-anchor="middle">慢些，但能到 TB 级</text>
<rect class="bg" x="40" y="206" width="680" height="42" rx="9"/>
<text class="ts" x="380" y="222" text-anchor="middle" dominant-baseline="middle">RocksDB 支持增量 Checkpoint：只传本次新增的 SST 文件，大状态恢复快得多</text>
<text class="ts" x="380" y="240" text-anchor="middle" dominant-baseline="middle">常见误配：按堆内存给 RocksDB 作业配资源，忽略了它主要吃磁盘和堆外内存</text>
</svg>
<figcaption>图 2：选后端不是选"快慢"，是选状态能长到多大</figcaption>
</figure>'''

FIG_BARRIER_ALIGN = '''<figure class="fig">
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
</figure>'''

FIG_E2E_CHAIN = '''<figure class="fig">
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
</figure>'''

FIG_SAVEPOINT_UPGRADE = '''<figure class="fig">
<svg viewBox="0 0 760 220" class="dg" role="img" aria-label="图 2：用 Savepoint 做版本升级与回退的流程">
<text class="th" x="380" y="30" text-anchor="middle">版本升级：Savepoint 是唯一安全的回退点</text>
<rect class="b1" x="30" y="62" width="130" height="44" rx="9"/>
<text class="tb" x="95" y="78" text-anchor="middle" dominant-baseline="middle">① 停止作业</text>
<text class="ts" x="95" y="96" text-anchor="middle" dominant-baseline="middle">带 Savepoint</text>
<line class="l" x1="160" y1="84" x2="185" y2="84" marker-end="url(#arr)"/>
<rect class="b2" x="185" y="62" width="130" height="44" rx="9"/>
<text class="tb" x="250" y="78" text-anchor="middle" dominant-baseline="middle">② 改代码</text>
<text class="ts" x="250" y="96" text-anchor="middle" dominant-baseline="middle">保留 UID</text>
<line class="l" x1="315" y1="84" x2="340" y2="84" marker-end="url(#arr)"/>
<rect class="b3" x="340" y="62" width="130" height="44" rx="9"/>
<text class="tb" x="405" y="78" text-anchor="middle" dominant-baseline="middle">③ 从 SP 启动</text>
<text class="ts" x="405" y="96" text-anchor="middle" dominant-baseline="middle">按 UID 匹配状态</text>
<line class="l" x1="470" y1="84" x2="495" y2="84" marker-end="url(#arr)"/>
<rect class="b5" x="495" y="62" width="110" height="44" rx="9"/>
<text class="tb" x="550" y="78" text-anchor="middle" dominant-baseline="middle">④ 验证</text>
<text class="ts" x="550" y="96" text-anchor="middle" dominant-baseline="middle">看指标</text>
<line class="l" x1="605" y1="84" x2="630" y2="84" marker-end="url(#arr)"/>
<rect class="b4" x="630" y="62" width="100" height="44" rx="9"/>
<text class="tb" x="680" y="78" text-anchor="middle" dominant-baseline="middle">⑤ 清理</text>
<text class="ts" x="680" y="96" text-anchor="middle" dominant-baseline="middle">删旧 SP</text>
<line class="ld" x1="550" y1="110" x2="550" y2="134"/>
<line class="ld" x1="550" y1="134" x2="95" y2="134"/>
<line class="la" x1="95" y1="134" x2="95" y2="112" marker-end="url(#arr-a)"/>
<text class="ts" x="322" y="148" text-anchor="middle">失败就用同一个 Savepoint 回滚到旧版本</text>
<rect class="bg" x="40" y="162" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="180" text-anchor="middle" dominant-baseline="middle">没设 UID 时 Flink 按算子位置自动生成，改一行代码就可能错配整个状态</text>
<text class="ts" x="380" y="200" text-anchor="middle" dominant-baseline="middle">--allowNonRestoredState 能跳过不匹配的状态，但那等于默默丢掉它们</text>
</svg>
<figcaption>图 2：升级能不能回退，取决于升级前那一步做没做</figcaption>
</figure>'''

FIG_STATE_ACCESS = '''<figure class="fig">
<svg viewBox="0 0 760 310" class="dg" role="img" aria-label="图 3：两种状态后端一次 state 访问所经过的路径对比">
<text class="th" x="380" y="28" text-anchor="middle">同一次状态访问，两个后端走的路不一样</text>
<rect class="bg" x="30" y="52" width="330" height="160" rx="10"/>
<text class="th" x="195" y="74" text-anchor="middle">HashMapStateBackend</text>
<rect class="b1" x="60" y="94" width="270" height="34" rx="7"/>
<text class="ts" x="195" y="111" text-anchor="middle" dominant-baseline="middle">直接拿到堆上的对象引用</text>
<text class="ts" x="195" y="152" text-anchor="middle">没有序列化，没有磁盘访问</text>
<text class="ts" x="195" y="176" text-anchor="middle">上限是 TM 的堆内存</text>
<text class="ta" x="195" y="200" text-anchor="middle">量级：100 纳秒</text>
<rect class="bg" x="400" y="52" width="330" height="160" rx="10"/>
<text class="th" x="565" y="74" text-anchor="middle">EmbeddedRocksDBStateBackend</text>
<rect class="b2" x="425" y="92" width="280" height="26" rx="6"/>
<text class="ts" x="565" y="105" text-anchor="middle" dominant-baseline="middle">序列化 key，查 MemTable</text>
<rect class="b2" x="425" y="124" width="280" height="26" rx="6"/>
<text class="ts" x="565" y="137" text-anchor="middle" dominant-baseline="middle">未命中则查 BlockCache</text>
<rect class="b4" x="425" y="156" width="280" height="26" rx="6"/>
<text class="ts" x="565" y="169" text-anchor="middle" dominant-baseline="middle">再未命中则读 SST 文件</text>
<text class="ta" x="565" y="200" text-anchor="middle">量级：1 到 10 微秒</text>
<text class="ta" x="380" y="236" text-anchor="middle">差一到两个数量级，所以调优重点是减少访问次数</text>
<rect class="bg" x="40" y="252" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="270" text-anchor="middle" dominant-baseline="middle">把整个 Map 塞进 ValueState，每次读写都要序列化整个 Map</text>
<text class="ts" x="380" y="290" text-anchor="middle" dominant-baseline="middle">换成 MapState 之后只动一个 entry，这是最划算的一次改动</text>
</svg>
<figcaption>图 3：一次状态访问的真实路径，决定了调优该往哪使劲</figcaption>
</figure>'''

FIG_CKPT_PHASES = '''<figure class="fig">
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
</figure>'''

FIG_TXN_TIMEOUT = '''<figure class="fig">
<svg viewBox="0 0 760 280" class="dg" role="img" aria-label="图 3：事务存活时间与 broker 最长事务时间的冲突">
<text class="th" x="380" y="28" text-anchor="middle">事务活多久，决定了你能恢复多慢</text>
<text class="ts" x="120" y="72" text-anchor="middle">Checkpoint N</text>
<text class="ts" x="300" y="72" text-anchor="middle">Checkpoint N+1</text>
<text class="ts" x="640" y="72" text-anchor="middle">恢复完成</text>
<rect class="b3" x="120" y="86" width="180" height="28" rx="7"/>
<text class="ts" x="210" y="100" text-anchor="middle" dominant-baseline="middle">事务 1：开启到提交</text>
<rect class="b4" x="300" y="122" width="340" height="28" rx="7"/>
<text class="ts" x="470" y="136" text-anchor="middle" dominant-baseline="middle">事务 2：开启后遇到故障，恢复才提交</text>
<rect class="bg" x="300" y="158" width="260" height="24" rx="7"/>
<text class="ts" x="430" y="170" text-anchor="middle" dominant-baseline="middle">broker 允许的最长事务时间</text>
<line class="ld" x1="560" y1="80" x2="560" y2="190"/>
<text class="ta" x="380" y="208" text-anchor="middle">超过这条线，broker 会直接 abort，这段数据就没了</text>
<rect class="bg" x="40" y="222" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="240" text-anchor="middle" dominant-baseline="middle">下界：Checkpoint 间隔 × 可容忍失败次数 + 恢复时间</text>
<text class="ts" x="380" y="260" text-anchor="middle" dominant-baseline="middle">上界：broker 的 transaction.max.timeout.ms，默认 15 分钟</text>
</svg>
<figcaption>图 3：事务超时要从两头夹，算出来下界大于上界就是架构不成立</figcaption>
</figure>'''

FIG_UID_MATCH = '''<figure class="fig">
<svg viewBox="0 0 760 296" class="dg" role="img" aria-label="图 3：插入算子导致自动生成的算子 ID 变化，状态匹配不上">
<text class="th" x="380" y="28" text-anchor="middle">改一行代码，自动生成的算子 ID 全变了</text>
<text class="ts" x="24" y="80" dominant-baseline="middle">升级前</text>
<rect class="b1" x="80" y="62" width="130" height="36" rx="8"/>
<text class="ts" x="145" y="74" text-anchor="middle" dominant-baseline="middle">source</text>
<text class="ts" x="145" y="90" text-anchor="middle" dominant-baseline="middle">ID a1b2</text>
<rect class="b1" x="230" y="62" width="130" height="36" rx="8"/>
<text class="ts" x="295" y="74" text-anchor="middle" dominant-baseline="middle">map</text>
<text class="ts" x="295" y="90" text-anchor="middle" dominant-baseline="middle">ID c3d4</text>
<rect class="b1" x="380" y="62" width="130" height="36" rx="8"/>
<text class="ts" x="445" y="74" text-anchor="middle" dominant-baseline="middle">reduce</text>
<text class="ts" x="445" y="90" text-anchor="middle" dominant-baseline="middle">ID e5f6</text>
<rect class="b1" x="530" y="62" width="130" height="36" rx="8"/>
<text class="ts" x="595" y="74" text-anchor="middle" dominant-baseline="middle">sink</text>
<text class="ts" x="595" y="90" text-anchor="middle" dominant-baseline="middle">ID g7h8</text>
<line class="ld" x1="24" y1="118" x2="736" y2="118"/>
<text class="ts" x="24" y="160" dominant-baseline="middle">升级后</text>
<rect class="b1" x="80" y="142" width="104" height="36" rx="8"/>
<text class="ts" x="132" y="154" text-anchor="middle" dominant-baseline="middle">source</text>
<text class="ts" x="132" y="170" text-anchor="middle" dominant-baseline="middle">ID x9y8</text>
<rect class="b4" x="194" y="142" width="104" height="36" rx="8"/>
<text class="ts" x="246" y="154" text-anchor="middle" dominant-baseline="middle">filter 新增</text>
<text class="ts" x="246" y="170" text-anchor="middle" dominant-baseline="middle">ID m2n3</text>
<rect class="b1" x="308" y="142" width="104" height="36" rx="8"/>
<text class="ts" x="360" y="154" text-anchor="middle" dominant-baseline="middle">map</text>
<text class="ts" x="360" y="170" text-anchor="middle" dominant-baseline="middle">ID p4q5</text>
<rect class="b1" x="422" y="142" width="104" height="36" rx="8"/>
<text class="ts" x="474" y="154" text-anchor="middle" dominant-baseline="middle">reduce</text>
<text class="ts" x="474" y="170" text-anchor="middle" dominant-baseline="middle">ID r6s7</text>
<rect class="b1" x="536" y="142" width="104" height="36" rx="8"/>
<text class="ts" x="588" y="154" text-anchor="middle" dominant-baseline="middle">sink</text>
<text class="ts" x="588" y="170" text-anchor="middle" dominant-baseline="middle">ID t8u9</text>
<text class="ta" x="380" y="200" text-anchor="middle">插入一个算子，后面所有算子的自动 ID 都变了</text>
<text class="ta" x="380" y="226" text-anchor="middle">恢复时匹配不上，状态被当成新算子从零开始</text>
<rect class="bg" x="40" y="240" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="258" text-anchor="middle" dominant-baseline="middle">显式写 uid 之后，算子 ID 由你决定，插算子也不影响匹配</text>
<text class="ts" x="380" y="278" text-anchor="middle" dominant-baseline="middle">allowNonRestoredState 能让作业起来，但它是在默许状态丢失</text>
</svg>
<figcaption>图 3：uid 是状态的身份证，改掉它等于换个人去取行李</figcaption>
</figure>'''


def gen():
    write(
        'flinkstate/state-backend', '深入', ['Flink', '状态', 'StateBackend', 'RocksDB'],
        'Flink 状态管理：Keyed State 类型、状态后端对比与状态 TTL',
        '状态管理：Keyed State 与状态后端',
        ['有状态计算是流处理区别于无状态转换的核心；窗口聚合、去重、关联都依赖状态。',
         'Keyed State 按 key 隔离，只能用于 keyBy 之后的流；算子状态作用范围是整个算子实例。',
         '状态后端决定状态存哪里、多快、能存多大，是性能与恢复速度的关键权衡。'],
        [
            ('## 一、状态分类', '''
| 类型 | 作用范围 | 典型用途 |
| --- | --- | --- |
| Keyed State | 每个 key 独立 | 窗口聚合、去重、每用户状态 |
| Operator State | 每个算子子任务 | Kafka consumer offset、缓冲数据 |
| Broadcast State | 所有并行实例共享 | 规则/维表广播 |

Keyed State 的常见数据结构：`ValueState`、`ListState`、`MapState`、`ReducingState`、`AggregatingState`。'''),
            ('## 二、三种状态后端对比', '''
| 后端 | 状态存放 | 访问速度 | 状态大小 | Checkpoint 速度 |
| --- | --- | --- | --- | --- |
| HashMap | TaskManager 堆内存 | 最快 | 受内存限制 | 快（同步快照） |
| RocksDB | 本地 RocksDB（堆外） | 较慢 | 可很大 | 支持增量快照 |
| EmbeddedRocksDB（新版本） | 本地 DB | 中等 | 大 | 增量 Checkpoint |

> [!TIP] 选择线索
> 状态小、追求低延迟 → HashMap；状态大（GB~TB）、可接受稍高访问延迟 → RocksDB。Flink 1.15+ 默认使用 EmbeddedRocksDB。

''' + FIG_STATE_BACKEND + '''

两者的根本差别是**状态以什么形式存在**：HashMap 里是活的 Java 对象，读写就是一次引用访问；RocksDB 里是序列化后的字节，每次读写都要经过序列化/反序列化和一次本地磁盘访问。

这也带来一个容易配错的地方：RocksDB 作业的状态**不占堆内存**，主要消耗的是本地磁盘和堆外内存。按堆大小来估算资源，往往会把 TM 堆配得过大、本地盘配得过小。

RocksDB 还支持**增量 Checkpoint**——只上传自上次快照以来新增的 SST 文件。状态到了几百 GB 时，这个差别决定了快照能不能在间隔内完成。'''),
            ('## 三、状态 TTL 与清理', '''
无限增长的状态最终会撑爆存储。TTL（Time To Live）让状态在一段时间未访问后自动过期：

- 基于**处理时间**或**事件时间**计算过期。
- TTL 清理有额外开销，RocksDB 通过 compaction 过滤过期数据。
- 启用 TTL 后要确认「过期是否影响正确性」，例如按用户去重的窗口若状态过期会导致重复计数。'''),
        ],
        fig([(20,60,160,44,'Keyed Stream','keyBy 之后','b1'),(205,60,160,44,'状态访问','Value/List/Map','b2'),(390,60,160,44,'状态后端','HashMap/RocksDB','b3'),(575,60,165,44,'Checkpoint','持久化快照','b5')],
            [(180,82,205,82,'l'),(365,82,390,82,'l'),(550,82,575,82,'l')],
            '图 1：状态从访问到持久化的链路',
            foot='状态后端决定存放位置，Checkpoint 决定如何持久化'),
        ('Keyed State 按 key 隔离，状态后端决定性能与规模上限',
         ['先判断状态是每 key 还是每算子，再选择对应的状态类型。',
          'HashMap 快但受内存限制，RocksDB 容量大且支持增量快照。',
          'TTL 是内存保护手段，但可能影响业务正确性，需审慎评估。'],
         ('TTL 不是数据清理的万能药', '过期删除会改变语义，去重、关联等场景必须先确认过期是否可接受。')),
        [
            '在 keyBy 之前使用 Keyed State，导致运行时异常。',
            '状态无 TTL 且 key 基数持续增长，最终 OOM 或磁盘爆满。',
            '误以为 RocksDB 状态在堆内，按堆内存估算导致资源配置错误。',
        ],
        [
            ('Keyed State 和 Operator State 的区别是什么？', 'Keyed State 按 key 隔离，仅用于 keyBy 后的流；Operator State 作用于整个算子子任务，常用于记录 Kafka offset。'),
            ('HashMap 与 RocksDB 状态后端如何取舍？', 'HashMap 访问快、状态受内存限制；RocksDB 容量大、支持增量快照但访问较慢。状态大或需快速恢复时选 RocksDB。'),
            ('什么是状态 TTL？有什么风险？', '让长时间未访问的状态自动过期以控制容量；风险是过期可能破坏去重、关联等语义的正确性。'),
            ('Broadcast State 适合什么场景？', '规则、维表等需要被所有并行实例共享的小数据，广播到每个算子实例用于本地关联。'),
        ],
        ('先定状态类型，再定后端，最后定 TTL',
         '''
先算一笔账，再选后端。需求：按 userId 保存最近 30 天的行为摘要，活跃用户 2000 万，每个 key 的状态约 2 KB。

```text
状态总量 = 2000 万 × 2 KB ≈ 40 GB
```

40 GB 这个数字一出来，`HashMapStateBackend` 就直接出局了——它把状态放在 TM 的 JVM 堆上，40 GB 意味着单个 TM 要几十 GB 堆，GC 停顿会先把作业拖垮。剩下的选择是 `EmbeddedRocksDBStateBackend`：状态落本地磁盘，堆里只放索引和缓存。

接着定 TTL。30 天是业务提的，但真正被频繁访问的是最近几天：

| TTL | 状态总量 | 全量上传耗时（按 100 MB/s） |
| --- | --- | --- |
| 30 天 | 40 GB | 约 7 分钟 |
| 7 天 | 约 9 GB | 约 1.5 分钟 |
| 1 天 | 约 1.3 GB | 约 13 秒 |

把 TTL 从 30 天压到 7 天，状态小了四倍多，受影响的只是「30 天前的老用户第一次回来时摘要要重建」。这个代价通常比扛着 40 GB 状态小得多。

顺序不能反：**先定状态类型**（Keyed 还是 Operator，ValueState 还是 MapState）决定能不能按 key 清理，**再定后端**决定容量天花板，**最后定 TTL** 决定稳态大小。TTL 要是定在最前面，常常会发现状态结构根本不支持按时间清理。'''),
        ('一次状态访问，两个后端走的路不一样',
         '''
同样一行 `state.value()`，换个后端，成本差一到两个数量级：

''' + FIG_STATE_ACCESS + '''

`HashMapStateBackend` 的 `value()` 就是一次哈希表查找，拿到的是堆上原来那个对象的引用——不用反序列化，`update()` 也只是把引用放回去。代价是状态全在堆里，规模受限于内存，而且大堆的 Full GC 会直接变成作业停顿。

`EmbeddedRocksDBStateBackend` 的每一次访问都要：序列化 key、查 MemTable、查 BlockCache、必要时读 SST 文件、再反序列化 value。即使全部命中内存，也比堆上访问慢得多。

这条差异决定了 RocksDB 作业的调优方向：**减少访问次数，而不是加机器**。

- 用 `MapState` 比把整个 Map 塞进 `ValueState` 快得多——后者每次读写都要序列化整个 Map。
- 能合并的读写要合并，循环里反复 `value()` / `update()` 是最常见的性能杀手。
- 调大 BlockCache、开启 bloom filter 能提高命中率，但改不了「每次都要序列化」这一条。

> [!NOTE] 托管内存不是堆内存
> RocksDB 的 BlockCache 和 write buffer 走的是 Flink 的托管内存（managed memory），不在 JVM 堆里。调 `taskmanager.memory.managed.fraction` 才有用，调堆大小没用——这是 RocksDB 作业最常见的调错位置。'''))

    write(
        'flinkstate/checkpoint', '深入', ['Flink', 'Checkpoint', 'Barrier', '一致性快照'],
        'Checkpoint 与 Barrier 快照机制：对齐、非对齐、增量与失败处理',
        'Checkpoint 与 Barrier 快照机制',
        ['Checkpoint 是 Flink 可靠性基石：定期对全作业状态做一致性快照。',
         'Barrier 注入 Source 并随数据流流动，算子收到屏障时保存状态，实现全局一致快照。',
         '对齐 Barrier 保证 Exactly-Once，非对齐降低反压下的 Checkpoint 时间但状态更大。'],
        [
            ('## 一、Barrier 快照流程', '''
1. CheckpointCoordinator 向所有 Source 注入 Barrier。
2. Barrier 随数据向下游流动，多输入算子需要等待各输入的 Barrier 都到达（**对齐**）。
3. 算子在 Barrier 对齐后把当前状态写入状态后端。
4. 所有算子完成后，Checkpoint 元数据写入持久化存储（如 HDFS/S3）。

> [!NOTE] 为什么 Barrier 能保证一致性
> Barrier 把数据流切成「快照前」与「快照后」两部分；算子只在所有输入的 Barrier 对齐后才快照，确保同一次快照包含同一时刻的全网状态。'''),
            ('## 二、对齐与非对齐', '''
| 模式 | 做法 | 优点 | 代价 |
| --- | --- | --- | --- |
| 对齐 Exactly-Once | 等多输入 Barrier 全部到达 | 状态小、语义强 | 反压时对齐时间长 |
| 非对齐 Exactly-Once | 缓存先到通道的数据，不等齐 | 反压下更快完成 | 状态包含缓存数据，体积大 |
| At-Least-Once | 不等齐，可能重复处理 | 最快 | 可能重复，不能保证精确一次 |

''' + FIG_BARRIER_ALIGN + '''

对齐的代价出现在**反压**时：某个输入通道变慢，Barrier 迟迟不到，先到的通道就一直被阻塞，Checkpoint 时间被拉长甚至超时失败。

非对齐的做法是不等了——把「已经越过 Barrier 但还没处理」的在途数据一并存进快照。快照因此变大、恢复变慢，但能在反压下顺利完成。

> [!TIP] 什么时候开非对齐
> 反压导致 Checkpoint 频繁超时，且已经确认瓶颈短期内解决不了时再开。它治的是「快照做不完」，不治反压本身。'''),
            ('## 三、关键参数与失败处理', '''
- `checkpointInterval`：太短开销大，太长恢复慢；通常几十秒到几分钟。
- `checkpointTimeout`：超时未完成的 Checkpoint 被丢弃。
- `minPauseBetweenCheckpoints`：避免 Checkpoint 过于密集影响正常处理。
- `maxConcurrentCheckpoints`：一般设为 1，避免快照之间互相拖慢。

失败时 Flink 会回滚到最近一次**成功**的 Checkpoint，并重放该 Checkpoint 之后的数据。'''),
        ],
        fig([(25,60,150,44,'Source','注入 Barrier','b1'),(200,60,150,44,'算子 A','对齐 Barrier','b2'),(375,60,150,44,'状态快照','写入后端','b3'),(550,60,185,44,'元数据','持久化存储','b5')],
            [(175,82,200,82,'l'),(350,82,375,82,'l'),(525,82,550,82,'l')],
            '图 1：Barrier 随数据流推进，触发一致性快照',
            foot='所有算子的同一次快照构成全局一致状态'),
        ('Barrier 切分数据流，对齐保证一致，快照落到持久存储',
         ['Exactly-Once 的代价是对齐等待，反压严重时考虑非对齐模式。',
          'Checkpoint 间隔是恢复速度与运行时开销的权衡。',
          '失败回滚后会重放数据，因此下游必须能处理重复或参与两阶段提交。'],
         ('Checkpoint 成功不等于数据零重复', '只有配合支持事务的下游与两阶段提交，端到端才能做到 Exactly-Once。')),
        [
            '把 Checkpoint 间隔设得极短（如 1 秒），正常处理被快照拖慢。',
            'Checkpoint 元数据存在本地磁盘，JM 挂掉后无法恢复。',
            '反压严重时仍用对齐模式，导致 Checkpoint 长期超时。',
        ],
        [
            ('Barrier 如何保证快照一致性？', 'Barrier 随数据流推进并把数据分为快照前后两段，多输入算子等所有 Barrier 对齐后再快照，保证同一次快照覆盖同一时刻的全网状态。'),
            ('对齐与非对齐 Checkpoint 如何取舍？', '对齐语义强、状态小，但反压时等待久；非对齐在反压下完成更快，但状态包含缓存数据、体积更大。'),
            ('Checkpoint 间隔如何设置？', '在恢复速度（短间隔好）与运行时开销（长间隔好）之间权衡，通常几十秒到几分钟，并配合最小间隔与超时参数。'),
            ('Checkpoint 失败后会发生什么？', '回滚到最近一次成功的 Checkpoint，并重放其后的数据；下游需能处理重复或参与两阶段提交。'),
        ],
        ('Barrier 是机制，对齐是语义，参数是权衡',
         '''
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

再看超时：45 秒离 120 秒还有余量，但 Async 那 38 秒是随状态增长的。状态翻三倍，Async 就可能到 110 秒，离超时只差一步；连续失败 3 次（`tolerableFailureNumber`）作业就会被判失败并重启。所以真正该盯的指标不是「这次成没成」，而是 **Async 耗时的增长趋势**。'''),
        ('Checkpoint 慢，四段里只有一段是你想的那个',
         '''
Flink UI 的 Checkpoint 详情页把一次快照拆成四段，每一段慢对应完全不同的原因：

''' + FIG_CKPT_PHASES + '''

**Start Delay 长**说明 barrier 从进入算子到被处理之间等了很久。barrier 是跟在数据后面排队的，算子忙不过来时它就排在队尾——这一段长，几乎等同于说「这里有反压」。调 Checkpoint 参数没用，要去找瓶颈算子。

**Alignment 长**说明多个输入通道的进度差得多：某一路数据多、某一路慢，快的那路要缓冲着等慢的那路。这通常是数据倾斜，或者上游某个并行实例被拖住了。非对齐 Checkpoint 可以绕开这一段，代价是把 in-flight 数据也写进快照，快照会变大。

**Sync 长**是算子同步阶段的活：刷写缓冲、处理 timer、执行自定义的 `snapshotState()`。大量 timer，或者在 `snapshotState()` 里做重活，这一段就会鼓起来。

**Async 长**是状态上传：状态太大，或者远端存储带宽不够、小文件太多。增量 Checkpoint 能减少每次的上传量，但减不了第一次。

把这四段分开看，是因为**它们的解法完全不重叠**。只调 `checkpointTimeout` 相当于把体温计调高，哪一段都不治。'''))

    write(
        'flinkstate/exactly-once', '深入', ['Flink', 'Exactly-Once', '两阶段提交', '幂等'],
        'Flink 端到端 Exactly-Once：Checkpoint 与两阶段提交的协作',
        'Exactly-Once 与两阶段提交',
        ['Flink 内部 Exactly-Once 由 Checkpoint 保证；端到端还需要上下游配合。',
         '端到端靠两阶段提交（2PC）或幂等写入实现，两者对下游要求不同。',
         'Kafka、数据库、文件系统对 Exactly-Once 的支持方式各不相同。'],
        [
            ('## 一、三个层次的一致性', '''
| 层次 | 保证范围 | 实现方式 |
| --- | --- | --- |
| 内部 | Flink 算子状态 | Checkpoint + Barrier |
| 端到端 | Source → Flink → Sink | 2PC 或幂等写入 |
| 读取侧 | 下游看到的数据 | 事务可见性 / 幂等覆盖 |

只说「Flink 支持 Exactly-Once」是不完整的，必须说明**哪个环节**。

''' + FIG_E2E_CHAIN + '''

这是一条链，不是一个开关。三段各自要满足的条件不同：

- **Source 可重放**：恢复时能从指定位置重新读取，Kafka 的 offset 回退是典型实现；读完就丢的 Source（如普通 socket）做不到。
- **Flink 状态一致**：靠 Checkpoint + Barrier，这一段是 Flink 自己负责的。
- **Sink 不重复**：靠两阶段提交或幂等写入，需要下游存储配合。

实践中最常缺的是第三段——Flink 侧配了 Exactly-Once，Sink 却是普通的 append 写入，恢复后照样产生重复。'''),
            ('## 二、两阶段提交流程', '''
以 Kafka Sink 为例：

1. **预提交**：数据写入 Kafka 事务但未提交，事务与 Checkpoint id 关联。
2. **Checkpoint 完成**：JM 确认快照成功后，通知 Sink 提交事务。
3. **提交**：事务提交，数据对下游可见；失败则回滚未提交事务。

> [!NOTE] 为什么重放不会产生重复
> 恢复时从 Checkpoint 之后重放，旧事务可能已写入但未提交；Flink 用 Checkpoint id 识别并清理这些未完成事务，未提交的数据对下游始终不可见，因此不会重复。'''),
            ('## 三、两种实现路径对比', '''
| 方式 | 原理 | 适用下游 | 代价 |
| --- | --- | --- | --- |
| 两阶段提交 | 事务 + Checkpoint 协调 | Kafka、支持事务的数据库 | 延迟增加，下游需支持事务 |
| 幂等写入 | 重复写同一 key 结果相同 | Redis、支持 upsert 的存储 | 需业务可幂等设计 |

幂等写入更简单，但要求结果可覆盖；追加型日志场景通常必须用 2PC。'''),
        ],
        fig([(25,60,150,44,'预提交','写事务未提交','b1'),(200,60,150,44,'Checkpoint','快照完成','b2'),(375,60,150,44,'提交通知','JM 确认','b3'),(550,60,185,44,'数据可见','下游读取','b5')],
            [(175,82,200,82,'l'),(350,82,375,82,'l'),(525,82,550,82,'l')],
            '图 1：两阶段提交与 Checkpoint 的协作',
            foot='事务提交必须以 Checkpoint 成功为前提'),
        ('内部靠 Checkpoint，端到端靠 2PC 或幂等，缺一不可',
         ['讨论 Exactly-Once 时必须明确范围：算子内部、端到端还是读取侧。',
          '2PC 增加延迟，但对追加型数据最可靠；幂等更轻，但要求语义允许覆盖。',
          '恢复时的悬挂事务清理是 2PC 正确性的关键细节。'],
         ('幂等不等于 Exactly-Once', '幂等是「重复写结果相同」，从外部看等价，但内部可能仍处理多次。')),
        [
            '只开 Checkpoint 就宣称端到端 Exactly-Once，忽略下游是否支持事务。',
            '在不支持事务的存储上强行套 2PC，导致数据悬挂或丢失。',
            '幂等写入用了非幂等业务键，重复执行产生重复数据。',
        ],
        [
            ('Flink 的 Exactly-Once 分哪几个层次？', '算子内部（Checkpoint）、端到端（2PC/幂等）、读取侧（事务可见性）。讨论时必须指明层次。'),
            ('两阶段提交为什么依赖 Checkpoint？', '只有 Checkpoint 成功才提交事务；失败则回滚，从而保证快照状态与外部写入一致。'),
            ('幂等写入与 2PC 如何取舍？', '2PC 可靠但增加延迟、要求下游支持事务；幂等更轻但要求业务结果可覆盖。'),
            ('恢复时为什么要清理悬挂事务？', '重放可能让旧事务处于未提交状态，若不清理会造成数据悬挂或重复提交。'),
        ],
        ('先明确一致性范围，再选择实现路径',
         '''
同一个作业，三个 Sink，能做到的一致性完全不同：

| Sink | 有没有事务 | 能不能幂等 | 实际能做到 |
| --- | --- | --- | --- |
| Kafka | 有，事务 + 两阶段提交 | — | **端到端 Exactly-Once** |
| MySQL 结果表 | 有，但不跨 Checkpoint | 有，按主键 upsert | **Exactly-Once（靠幂等）** |
| 第三方 HTTP 接口 | 无 | 无，接口不接受幂等键 | 只能 At-Least-Once |

第三行是真实场景里最常见的：**不是方案选错了，是下游根本不具备条件**。这时诚实的做法是把「可能重复」写进接口契约、让下游去重，而不是在 Flink 侧假装做到了精确一次。

选了 Kafka 事务之后，还有一组参数必须一起算。假设 `checkpointInterval = 60s`，容忍 3 次连续失败：

```text
最坏情况下事务要活着：60s × 3 + 恢复时间（约 90s）≈ 270s
所以 transaction.timeout.ms 必须大于 270s
```

而 broker 端有个上限 `transaction.max.timeout.ms`，默认就是 15 分钟。Flink 侧配得比它大会被 broker 拒绝；配得比实际恢复时间小，则会在恢复时发现事务已经被 broker abort 掉。**两边都要对一遍，这是最容易漏的一步。**'''),
        ('事务活多久，决定了你能恢复多慢',
         '''
两阶段提交的事务不是瞬时的，它要跨越一整个 Checkpoint 周期：

''' + FIG_TXN_TIMEOUT + '''

事务在 Checkpoint N 开始时打开，一直到 Checkpoint N+1 完成（pre-commit 之后收到 `notifyCheckpointComplete`）才提交。正常情况下这段时间大约就是一个 Checkpoint 间隔。

出故障时就不一样了。作业在事务打开之后挂掉，这个事务会一直悬在 broker 上，直到作业恢复完成才有人去提交或回滚。如果恢复花的时间超过了 `transaction.max.timeout.ms`，broker 会**主动 abort** 这个事务——那批数据就没了，而作业自己并不会报错，它以为自己提交成功了。

所以这条约束要从两头夹：

- 下界：`transaction.timeout.ms` ≥ Checkpoint 间隔 × 可容忍失败次数 + 恢复时间。
- 上界：`transaction.timeout.ms` ≤ broker 的 `transaction.max.timeout.ms`，默认 15 分钟。

如果算出来下界大于上界，说明架构上就不成立，得往回改：缩短 Checkpoint 间隔、减小状态让恢复更快，或者干脆放弃两阶段提交改走幂等写入。

> [!TIP] 恢复时的悬挂事务
> Flink 的 Kafka Sink 靠 `transactionalIdPrefix` 识别自己的事务。改了这个前缀再启动，旧作业留下的未提交事务就没人认领，会一直悬着直到 broker 超时。换前缀之前要先确认旧事务已经结清。'''))

    write(
        'flinkstate/savepoint', '进阶', ['Flink', 'Savepoint', '恢复', '状态兼容'],
        'Savepoint 与故障恢复实践：与 Checkpoint 的区别、升级兼容与演练',
        'Savepoint 与故障恢复实践',
        ['Savepoint 是用户主动触发的、可移植的状态快照；Checkpoint 是系统自动的故障恢复快照。',
         'Savepoint 用于升级、迁移、扩缩容；Checkpoint 用于自动容错。',
         '状态兼容性是升级的隐形陷阱：改状态结构可能导致无法从旧快照恢复。'],
        [
            ('## 一、Savepoint 与 Checkpoint 对比', '''
| 维度 | Checkpoint | Savepoint |
| --- | --- | --- |
| 触发者 | 系统自动 | 用户手动 |
| 目的 | 故障恢复 | 升级/迁移/扩容 |
| 格式 | 可增量、格式可能变 | 标准格式、可移植 |
| 保留策略 | 自动清理 | 长期保留（需手动清理） |
| 恢复后 | 作业继续 | 可从新版本启动 |

> [!TIP] 实践建议
> 每次版本升级、并行度调整前先手动做 Savepoint，升级失败可回滚到原版本与状态。

''' + FIG_SAVEPOINT_UPGRADE + '''

关键在于**第一步**：升级前那次 `stop-with-savepoint` 决定了后面还有没有退路。省掉它，新版本一旦有问题，旧状态就找不回来了——Checkpoint 虽然也在，但它会被自动清理，格式也不保证跨版本可读。

验证通过之前不要删旧 Savepoint；它是整个升级流程里唯一的回滚凭据。'''),
            ('## 二、状态兼容性', '''
从 Savepoint 恢复时，Flink 按算子 UID 匹配状态。因此：

- 给关键算子显式设置 **UID**，避免因算子顺序变化导致状态错配。
- 修改状态结构（字段增删、类型变化）会破坏兼容性；可用 `uid` + 自定义序列化器或迁移代码处理。
- 无法兼容时，可用 `--allowNonRestoredState` 跳过不匹配状态，但会丢数据语义，需谨慎。'''),
            ('## 三、故障恢复演练', '''
恢复能力必须演练才能可信：

1. 制造故障（杀 TM、断网、重启集群）。
2. 观察是否从最近 Checkpoint 恢复、恢复耗时多久。
3. 核对恢复后数据是否与预期一致（有无重复/丢失）。
4. 记录恢复时间，作为 SLO 依据。

> [!WARNING] 恢复不是免费的
> 大状态作业的恢复可能耗时数分钟；恢复期间消费延迟会累积，需评估对下游的影响。'''),
        ],
        fig([(25,60,150,42,'触发 Savepoint','手动/升级前','b1'),(200,60,150,42,'持久化','标准格式','b2'),(375,60,150,42,'升级/改并行度','新版本启动','b3'),(550,60,185,42,'从 Savepoint 恢复','继续处理','b5')],
            [(175,81,200,81,'l'),(350,81,375,81,'l'),(525,81,550,81,'l')],
            '图 1：Savepoint 支撑升级与迁移的标准流程',
            foot='先做快照再变更，失败可回退到旧版本与状态'),
        ('Savepoint 用于变更，Checkpoint 用于容错，UID 是兼容性的锚',
         ['每次升级前做 Savepoint 是低成本的保险。',
          '显式 UID 让状态匹配不依赖算子顺序，是长期可维护的关键。',
          '恢复能力必须定期演练，否则 SLO 只是纸面承诺。'],
         ('Checkpoint 不能替代 Savepoint', 'Checkpoint 自动清理且格式可能随版本变化，不适合作为长期升级快照。')),
        [
            '改了算子顺序导致状态错配，恢复后数据异常。',
            '升级前没做 Savepoint，失败后无法回退状态。',
            '用 allowNonRestoredState 跳过不兼容状态却未评估数据丢失。',
        ],
        [
            ('Savepoint 和 Checkpoint 有什么区别？', 'Checkpoint 系统自动触发、用于故障恢复、可增量；Savepoint 用户手动触发、格式标准可移植、用于升级迁移。'),
            ('为什么算子要设置显式 UID？', '恢复时按 UID 匹配状态；显式 UID 避免因算子顺序或结构变化导致状态错配。'),
            ('状态结构变化后如何恢复？', '优先设计兼容的序列化结构；不兼容时需迁移代码或跳过状态，后者会丢语义需谨慎。'),
            ('为什么要做故障恢复演练？', '验证恢复流程可用、数据一致并测量恢复耗时，避免真实故障时才发现能力不足。'),
        ],
        ('变更前做快照，算子上设 UID，恢复要演练',
         '''
一次标准的升级，三条命令：

```text
# 1. 停之前先存一份
flink savepoint JOB_ID s3://bucket/savepoints

# 2. 停止作业
flink cancel JOB_ID

# 3. 用新包从 savepoint 起
flink run -s s3://bucket/savepoints/savepoint-xxx new-job.jar
```

更推荐的是把前两步合成一条：

```text
flink stop --savepointPath s3://bucket/savepoints JOB_ID
```

区别在于 `stop-with-savepoint` 会先让 Source 停止读取、把在途数据排空、再做快照，得到的是一个**干净的边界**；而 `savepoint` 加 `cancel` 之间有个窗口，这段时间的数据要靠 Checkpoint 语义去兜。

第三步最容易出事。如果新包在 map 和 reduce 之间插了一个 filter，而这些算子都没设 `uid()`，Flink 自动生成的算子 ID 会因为拓扑变化而改变，恢复时匹配不上旧状态。这时有两种结局：

- 不加 `--allowNonRestoredState`：作业**起不来**，报状态无法映射。这其实是好结局，它拦住了你。
- 加了 `--allowNonRestoredState`：作业**起来了**，但 reduce 的状态是空的，所有累计值从零开始。线上表现是指标突然掉到 0，而日志里只有一行 WARN。'''),
        ('没设 uid 的那天，状态去哪了',
         '''
Flink 恢复状态时，是按**算子 ID** 把 savepoint 里的状态匹配回新作业的算子的：

''' + FIG_UID_MATCH + '''

这个 ID 的来源只有两种：

1. 你显式写了 `uid("order-reduce")`，ID 就是它，和拓扑无关。
2. 你没写，Flink 根据算子在作业图里的位置和上下游关系生成一个 hash。

第二种的问题在于「位置」会变。插入一个算子、改变链路、甚至调换两个 `map` 的顺序，都会让后面算子的自动 hash 改掉。状态还好端端地躺在 savepoint 里，只是没人认领了。

所以生产作业的规矩很简单：**所有有状态的算子都显式设 `uid()`，并且一旦设了就不要改**。uid 是状态的身份证，改 uid 等于换个人去取行李。

还有两件容易一起漏掉的事：

- **状态的数据结构也要兼容。** uid 对上了，但 `ValueState` 里的类型换了、字段类型变了，恢复一样会失败。用 Avro 或 POJO 这类支持 schema 演进的类型，比退化成 Kryo 稳得多。
- **演练要在升级之前做，不是出事之后。** 定期拿生产 savepoint 在预发环境起一次作业，是唯一能提前发现这些问题的办法。真到了要回滚的那一刻才第一次试，基本来不及。'''))

if __name__ == '__main__':
    gen()
    print('gen_flink_state done')
