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
         '这三步决定状态计算的正确性、性能与容量边界。'))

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
         '理解这三层，才能调出既稳定又高效的 Checkpoint 配置。'))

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
         '这是所有端到端一致性讨论的前提，也是面试中最容易被追问的点。'))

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
         '这三条是生产级 Flink 作业可维护性的基本要求。'))

if __name__ == '__main__':
    gen()
    print('gen_flink_state done')
