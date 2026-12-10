#!/usr/bin/env python3
"""入门与全景：3 篇。"""
from pagegen import write, fig

# 页内第二张图：手写 SVG（pagegen.fig 只支持单行方块流程图）。
# 注意 <figure> 内部不能有空行，check.py 会校验。
FIG_LATENCY_DECISION = '''<figure class="fig">
<svg viewBox="0 0 760 256" class="dg" role="img" aria-label="图 2：按延迟要求选择流式、批处理还是交互查询">
<text class="th" x="380" y="30" text-anchor="middle">选流还是选批，先问一句话</text>
<rect class="b1" x="250" y="56" width="260" height="36" rx="9"/>
<text class="tb" x="380" y="74" text-anchor="middle" dominant-baseline="middle">这份数据多久要出结果？</text>
<line class="la" x1="330" y1="92" x2="150" y2="126" marker-end="url(#arr-a)"/>
<line class="la" x1="380" y1="92" x2="380" y2="126" marker-end="url(#arr-a)"/>
<line class="la" x1="430" y1="92" x2="610" y2="126" marker-end="url(#arr-a)"/>
<rect class="b2" x="40" y="126" width="220" height="70" rx="9"/>
<text class="th" x="150" y="150" text-anchor="middle">秒级 / 毫秒级</text>
<text class="ts" x="150" y="172" text-anchor="middle" dominant-baseline="middle">流式计算</text>
<text class="ts" x="150" y="188" text-anchor="middle" dominant-baseline="middle">Flink、Spark Streaming</text>
<rect class="b3" x="270" y="126" width="220" height="70" rx="9"/>
<text class="th" x="380" y="150" text-anchor="middle">分钟 ~ 小时</text>
<text class="ts" x="380" y="172" text-anchor="middle" dominant-baseline="middle">批处理</text>
<text class="ts" x="380" y="188" text-anchor="middle" dominant-baseline="middle">Spark、Hive</text>
<rect class="b5" x="500" y="126" width="220" height="70" rx="9"/>
<text class="th" x="610" y="150" text-anchor="middle">不确定，要反复查</text>
<text class="ts" x="610" y="172" text-anchor="middle" dominant-baseline="middle">湖 + 交互引擎</text>
<text class="ts" x="610" y="188" text-anchor="middle" dominant-baseline="middle">Iceberg + Trino</text>
<rect class="bg" x="40" y="208" width="680" height="42" rx="9"/>
<text class="ts" x="380" y="224" text-anchor="middle" dominant-baseline="middle">这一句话能定掉大半技术选型：延迟要求决定了计算模型</text>
<text class="ts" x="380" y="242" text-anchor="middle" dominant-baseline="middle">反过来，选错模型再怎么调优也追不上目标延迟</text>
</svg>
<figcaption>图 2：先定延迟，再挑组件——顺序反了就会很痛苦</figcaption>
</figure>'''

FIG_LAMBDA_KAPPA = '''<figure class="fig">
<svg viewBox="0 0 760 270" class="dg" role="img" aria-label="图 2：Lambda 的双链路与 Kappa 的单链路对比">
<text class="th" x="380" y="30" text-anchor="middle">Lambda 两套代码，Kappa 一套</text>
<text class="ts" x="40" y="82" dominant-baseline="middle">Lambda</text>
<rect class="b1" x="110" y="66" width="120" height="32" rx="7"/>
<text class="ts" x="170" y="82" text-anchor="middle" dominant-baseline="middle">数据源</text>
<line class="la" x1="230" y1="76" x2="260" y2="68" marker-end="url(#arr-a)"/>
<rect class="b2" x="260" y="52" width="160" height="32" rx="7"/>
<text class="ts" x="340" y="68" text-anchor="middle" dominant-baseline="middle">速度层（流）</text>
<line class="la" x1="230" y1="88" x2="260" y2="104" marker-end="url(#arr-a)"/>
<rect class="b3" x="260" y="88" width="160" height="32" rx="7"/>
<text class="ts" x="340" y="104" text-anchor="middle" dominant-baseline="middle">批次层（批）</text>
<line class="la" x1="420" y1="68" x2="460" y2="78" marker-end="url(#arr-a)"/>
<line class="la" x1="420" y1="104" x2="460" y2="90" marker-end="url(#arr-a)"/>
<rect class="b5" x="460" y="66" width="150" height="32" rx="7"/>
<text class="ts" x="535" y="82" text-anchor="middle" dominant-baseline="middle">服务层合并</text>
<text class="ts" x="630" y="82" dominant-baseline="middle">同一逻辑写两遍</text>
<line class="ld" x1="40" y1="134" x2="720" y2="134"/>
<text class="ts" x="40" y="180" dominant-baseline="middle">Kappa</text>
<rect class="b1" x="110" y="164" width="120" height="32" rx="7"/>
<text class="ts" x="170" y="180" text-anchor="middle" dominant-baseline="middle">数据源</text>
<line class="la" x1="230" y1="180" x2="260" y2="180" marker-end="url(#arr-a)"/>
<rect class="b2" x="260" y="164" width="200" height="32" rx="7"/>
<text class="ts" x="360" y="180" text-anchor="middle" dominant-baseline="middle">一套流处理（可重放）</text>
<line class="la" x1="460" y1="180" x2="490" y2="180" marker-end="url(#arr-a)"/>
<rect class="b5" x="490" y="164" width="150" height="32" rx="7"/>
<text class="ts" x="565" y="180" text-anchor="middle" dominant-baseline="middle">统一结果</text>
<text class="ts" x="655" y="180" dominant-baseline="middle">一份逻辑</text>
<text class="ts" x="380" y="212" text-anchor="middle">历史数据靠从 Kafka / 湖表重放，走同一套代码</text>
<rect class="bg" x="40" y="226" width="680" height="42" rx="9"/>
<text class="ts" x="380" y="242" text-anchor="middle" dominant-baseline="middle">Lambda 的痛点不是慢，是「实时大屏和离线报表对不上数」</text>
<text class="ts" x="380" y="260" text-anchor="middle" dominant-baseline="middle">两套代码的口径、Bug 和升级节奏都会慢慢分叉</text>
</svg>
<figcaption>图 2：少掉的那条链路，省的不是机器，是对账的工夫</figcaption>
</figure>'''

FIG_DATA_CONTROL_FLOW = '''<figure class="fig">
<svg viewBox="0 0 760 250" class="dg" role="img" aria-label="图 2：平台里的数据流与控制流方向与目标各不相同">
<text class="th" x="380" y="30" text-anchor="middle">两条流方向不同，设计目标也不同</text>
<text class="ts" x="40" y="79" dominant-baseline="middle">数据流</text>
<rect class="b1" x="110" y="62" width="120" height="34" rx="7"/>
<text class="ts" x="170" y="79" text-anchor="middle" dominant-baseline="middle">采集</text>
<line class="l" x1="230" y1="79" x2="255" y2="79" marker-end="url(#arr)"/>
<rect class="b2" x="255" y="62" width="120" height="34" rx="7"/>
<text class="ts" x="315" y="79" text-anchor="middle" dominant-baseline="middle">存储</text>
<line class="l" x1="375" y1="79" x2="400" y2="79" marker-end="url(#arr)"/>
<rect class="b3" x="400" y="62" width="120" height="34" rx="7"/>
<text class="ts" x="460" y="79" text-anchor="middle" dominant-baseline="middle">计算</text>
<line class="l" x1="520" y1="79" x2="545" y2="79" marker-end="url(#arr)"/>
<rect class="b5" x="545" y="62" width="120" height="34" rx="7"/>
<text class="ts" x="605" y="79" text-anchor="middle" dominant-baseline="middle">服务</text>
<text class="ta" x="680" y="79" dominant-baseline="middle">求吞吐</text>
<line class="la" x1="195" y1="142" x2="195" y2="100" marker-end="url(#arr-a)"/>
<line class="la" x1="385" y1="142" x2="385" y2="100" marker-end="url(#arr-a)"/>
<line class="la" x1="575" y1="142" x2="575" y2="100" marker-end="url(#arr-a)"/>
<text class="ts" x="40" y="159" dominant-baseline="middle">控制流</text>
<rect class="b4" x="110" y="142" width="170" height="34" rx="7"/>
<text class="ts" x="195" y="159" text-anchor="middle" dominant-baseline="middle">调度：Airflow</text>
<rect class="b4" x="300" y="142" width="170" height="34" rx="7"/>
<text class="ts" x="385" y="159" text-anchor="middle" dominant-baseline="middle">元数据：Metastore</text>
<rect class="b4" x="490" y="142" width="170" height="34" rx="7"/>
<text class="ts" x="575" y="159" text-anchor="middle" dominant-baseline="middle">权限：Ranger</text>
<text class="ta" x="680" y="159" dominant-baseline="middle">求准确</text>
<rect class="bg" x="40" y="192" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="210" text-anchor="middle" dominant-baseline="middle">数据流追求吞吐与低延迟，控制流追求准确与可审计</text>
<text class="ts" x="380" y="230" text-anchor="middle" dominant-baseline="middle">把两者分开设计，调度抖动才不会直接变成数据延迟</text>
</svg>
<figcaption>图 2：横着走的是数据，竖着管的是控制</figcaption>
</figure>'''

def gen():
    write(
        'start/landscape', '基础', ['大数据', '学习路线', '生态'],
        '大数据技术全景：数据从产生到价值输出的链路，主流引擎分工与学习路线',
        '大数据技术全景与学习路线',
        ['大数据不是一个框架，而是一条从采集、存储、计算到服务的数据链路；理解分工比记住 API 更重要。',
         '流批一体是当前主线：Flink 管实时、Spark 管离线与迭代、Kafka 管日志、数据湖管统一存储。',
         '学习顺序建议：先建版图，再攻一门引擎（Flink），最后补存储与平台。'],
        [
            ('## 一、大数据解决什么问题', '''
单机处理不了的数据有两类特征：**量大**（超出单机内存/磁盘）和**持续产生**（数据像水流一样不断到来）。前者靠分布式并行计算，后者靠流式处理。大数据技术栈的所有组件，都是围绕「把数据切开并行处理」和「在数据不断到来时持续计算」这两件事展开。

典型链路：**采集**（Kafka / Flume / CDC）→ **存储**（HDFS / 对象存储 / 数据湖表）→ **计算**（Flink / Spark / Hive / Trino）→ **服务**（OLAP / 应用 / 推荐）。每一层都有多种选择，理解它们各自解决哪一段，是建立版图的第一步。'''),
            ('## 二、主流技术分工版图', '''
| 层次 | 代表技术 | 解决什么 | 典型场景 |
| --- | --- | --- | --- |
| 消息与采集 | Kafka、Pulsar、Debezium | 削峰、解耦、变更捕获 | 日志汇聚、CDC 入湖 |
| 存储底座 | HDFS、S3/OSS、数据湖表 | 廉价可靠地存海量数据 | 明细存档、历史回放 |
| 流式计算 | Flink、Spark Streaming | 低延迟持续计算 | 实时大屏、风控告警 |
| 离线计算 | Spark、Hive、Trino | 高吞吐批处理与交互查询 | 报表、特征工程、即席查询 |
| 调度与治理 | YARN、K8s、Airflow、DolphinScheduler | 资源分配与任务编排 | 集群管理、依赖调度 |

> [!TIP] 一条判断线索
> 问一个问题：这份数据「多久要出结果」？秒级/毫秒级 → 流式；分钟到小时 → 批处理；不确定、要反复查 → 存到数据湖用交互引擎查。

''' + FIG_LATENCY_DECISION + '''

这一句话能定掉大半的技术选型，因为**延迟要求决定的是计算模型，而不只是组件**。模型选错了，后面怎么调优都追不回来：微批再怎么压批间隔也到不了毫秒级，流式作业再怎么扩容也跑不过批处理的吞吐性价比。

所以顺序是先定延迟目标，再挑组件；反过来「先选了 Flink 再想用它跑报表」，往往会很别扭。'''),
            ('## 三、学习路线与阅读方法', '''
1. **先全景**：知道每一层有哪些角色、彼此怎么协作（本页）。
2. **再主线**：以 Flink 为主引擎，理解架构 → 时间/窗口 → 状态/容错 → SQL（本笔记第二大板块）。
3. **补存储**：Kafka 与数据湖是 Flink 上下游最常打交道的组件。
4. **最后平台**：部署、调度、监控决定系统能不能稳定跑。
5. **做项目**：实时数仓是检验综合能力的试金石。'''),
        ],
        fig([(20,60,140,44,'采集','Kafka / CDC','b1'),(185,60,140,44,'存储','HDFS / 湖表','b2'),(350,60,140,44,'计算','Flink / Spark','b3'),(515,60,140,44,'服务','OLAP / 应用','b5')],
            [(160,82,185,82,'l'),(325,82,350,82,'l'),(490,82,515,82,'l')],
            '图 1：大数据链路的四段，每段都有多种技术可选',
            head='从数据产生到价值输出'),
        ('把「SELECT 结果」变成「持续更新的结果」',
         ['流处理不是批处理的加速版：它把无界数据看成不断追加的表，输出也是不断更新的表。',
          '批是流的特例（有界流），流是批的一般化——这是 Flink 设计哲学的起点。',
          '技术选型先看延迟需求与一致性要求，再看团队栈与运维能力。'],
         ('别一上来就学 API', '先问清楚：数据从哪来、要多久出结果、错了会怎样。这三个问题的答案决定技术栈。')),
        [
            '把 Kafka 当成流处理系统的「内存」，只存短周期数据，长期历史必须落存储。',
            'Flink 与 Spark 不是替代关系：实时与离线常共存，用同一套湖表存储形成 lambda 的现代化版本。',
            '数据湖表格式（Iceberg 等）解决的是「存储层的表语义」，不是计算引擎，别混为一谈。',
        ],
        [
            ('什么是流批一体？它的价值是什么？', '把无界流与有界批用同一套引擎和 API 处理，避免维护两套代码与两套语义。价值是一致的结果口径与更低的运维成本。'),
            ('大数据链路分哪几层？各举一个代表技术。', '采集（Kafka/CDC）、存储（HDFS/对象存储/湖表）、计算（Flink/Spark/Trino）、服务与治理（OLAP/调度平台）。'),
            ('技术选型时第一步应该问什么？', '问延迟需求（秒级还是小时级）、一致性要求（是否允许重复/丢失）、团队与运维能力，而不是先挑框架。'),
            ('为什么说数据湖表格式不是计算引擎？', 'Iceberg/Hudi/Delta 提供的是表元数据、ACID、时间旅行等存储层语义；真正的计算仍由 Flink/Spark/Trino 完成。'),
        ],
        ('数据从哪来、多久出结果、错了会怎样',
         '这三个问题决定了延迟架构、一致性方案与存储选型，是所有大数据设计的起点。'))

    write(
        'start/batch-to-stream', '基础', ['流处理', '批处理', 'Lambda', '架构演进'],
        '从批处理到流处理：为什么需要 Flink，Lambda 架构的痛点与流批一体的演进',
        '从批处理到流处理：为什么需要 Flink',
        ['批处理按「一批数据算完」工作，延迟天然是分钟级；流处理按「每条数据到来就算」工作，延迟可到毫秒级。',
         'Lambda 架构用两套系统分别算实时与离线，代价是双份开发与口径容易不一致。',
         'Flink 的价值：用一套引擎同时表达流与批，让「不是一个数」的问题从根上缓解。'],
        [
            ('## 一、批处理时代与它的边界', '''
早期大数据以 Hadoop MapReduce 为代表：把数据切成分片，_map_ 再 _reduce_，算完一批再启动下一批。这种模型吞吐高、成本低，但**延迟以分钟甚至小时计**。当业务要求「用户刚下单就能看到风控结果」时，批处理无能为力。

微批（micro-batch，如 Spark Streaming）把流切成小批来降低延迟，但延迟下限受批间隔约束，且每个批仍有调度开销。'''),
            ('## 二、Lambda 架构与它的痛点', '''
为了同时满足低延迟与准确性，Kappa 之前流行 **Lambda 架构**：

- **速度层**：流式计算（如 Storm/Flink）给出近似结果，追求快。
- **批次层**：离线计算（如 Spark/Hive）给出精确结果，追求准。
- **服务层**：合并两层结果对外提供查询。

痛点非常明确：**同样的业务逻辑要写两遍**（流一遍批一遍），两套代码的口径、Bug、升级节奏都不同，线上经常出现「实时大屏和离线报表不是一个数」。这正是流批一体要解决的问题。

''' + FIG_LAMBDA_KAPPA + '''

Lambda 真正的成本不在多一套机器，而在**多一套需要持续对齐的逻辑**。两边的口径一开始可能一致，但只要有一次需求变更只改了其中一边，数字就开始分叉，而且往往是业务方先发现。

Kappa 的思路是去掉批次层：历史数据靠从 Kafka 或湖表**重放**，走的是和实时完全相同的那套代码。前提是数据源可回放、作业可重放到任意位点——这也是 Kafka 的 `retention.ms` 和湖表的时间旅行能力在架构上的意义。'''),
            ('## 三、为什么是 Flink', '''
Flink 把数据看成**无界流**（实时）与**有界流**（批），用同一套运行时处理。关键能力：

- **真正的逐事件处理**：不是微批，延迟可到毫秒级。
- **事件时间与 Watermark**：按数据发生时间而非处理时间计算，能正确处理乱序与迟到。
- **有状态计算 + 一致性快照**：Checkpoint 让「算到一半挂了」可以精确恢复，且对外部系统做到 Exactly-Once。
- **成熟 SQL 层**：Flink SQL 让大部分需求不必写 Java/Scala 代码。

> [!NOTE] Kappa 架构
> 用一套流处理系统同时承担实时与回放（从消息队列重放历史）的角色，去掉批次层。Flink + Kafka + 数据湖是 Kappa 的现代实现基础。'''),
        ],
        fig([(20,55,150,42,'批处理','MapReduce / Hive','b1'),(200,55,150,42,'微批','Spark Streaming','b2'),(380,55,150,42,'流处理','Flink','b3'),(560,55,170,42,'流批一体','一套引擎/一套语义','b5')],
            [(170,76,200,76,'l'),(350,76,380,76,'l'),(530,76,560,76,'l')],
            '图 1：从批到流再到流批一体的演进',
            foot='延迟不断降低，代码从两套趋向一套'),
        ('延迟与一致性，推动架构从 Lambda 走向 Kappa',
         ['Lambda 的双份代码是维护噩梦，根因是没有一套引擎能同时做好流与批。',
          'Flink 的事件时间语义让「按业务时间算」成为可能，而不必按机器处理时间妥协。',
          'Checkpoint 是流处理可靠性的基石，没有它就无法谈及生产级 Exactly-Once。'],
         ('微批不等于流处理', '微批仍以批为单位调度，延迟下限受批间隔限制；真正的流处理逐事件触发，语义也不同。')),
        [
            '不要为了「架构先进」盲目上 Kappa：历史数据回放需要消息队列保留足够长的周期，成本高。',
            'Lambda 并未完全消亡：某些对历史精确性要求极高的场景仍保留离线校正层。',
            '事件时间是业务语义，处理时间是机器时间，把两者混用会导致数据口径错误。',
        ],
        [
            ('Lambda 架构的主要痛点是什么？', '流批两套代码导致开发与维护成本翻倍，且实时与离线结果口径容易不一致。'),
            ('Flink 为什么说支持真正的流处理？', '它逐事件处理而非微批，延迟可到毫秒级，并具备事件时间、Watermark 与有状态一致性快照能力。'),
            ('事件时间和处理时间有什么区别？', '事件时间是数据实际发生的时间（来自数据本身），处理时间是机器处理它的时间。业务统计通常应按事件时间。'),
            ('Kappa 架构成立的前提是什么？', '消息队列能保留足够长的历史并支持回放，使一套流处理系统既能处理实时数据又能重算历史。'),
        ],
        ('先问延迟，再问一致性，最后问成本',
         '这三个约束决定了从 Lambda 到 Kappa 的取舍，别反过来先选框架。'))

    write(
        'start/platform-layers', '基础', ['平台架构', '分层', '数据链路'],
        '大数据平台的分层架构：采集、存储、计算、服务与治理五层如何协作',
        '大数据平台的分层架构',
        ['把大数据平台按职责分层，能快速定位「某个问题属于哪一层」，避免所有问题都往计算引擎上找。',
         '每层都有明确的输入输出约定；层与层之间用 schema 与协议解耦。',
         '治理贯穿所有层：元数据、权限、质量、血缘是平台长期可维护的关键。'],
        [
            ('## 一、五层职责划分', '''
| 层 | 职责 | 常见组件 | 关键约定 |
| --- | --- | --- | --- |
| 采集层 | 把源系统数据接入平台 | Kafka、Debezium、Flume | 数据不丢、可重放 |
| 存储层 | 可靠、廉价地保存数据 | HDFS、S3、Iceberg | Schema 演进、分区设计 |
| 计算层 | 转换、聚合、关联数据 | Flink、Spark、Trino | 一致性语义、资源管理 |
| 服务层 | 把结果提供给上层应用 | ClickHouse、Redis、API | 延迟与并发 SLA |
| 治理层 | 元数据、权限、质量、血缘 | Hive Metastore、Ranger、Atlas | 可发现、可审计 |

> [!TIP] 分层不是摆设
> 当「实时大屏数字不对」时，先按层排查：采集是否丢数据 → 存储是否读到正确分区 → 计算逻辑是否一致 → 服务层是否缓存旧值。'''),
            ('## 二、数据流与控制流', '''
平台里有两条流：**数据流**（真实业务数据在各层间流动）和**控制流**（调度指令、元数据、权限校验）。数据流追求吞吐与低延迟，控制流追求准确与可审计。把两者分开设计，是平台稳定性的基础。

典型实时链路：业务库 → CDC → Kafka → Flink 清洗关联 → 写入数据湖表 + ClickHouse → BI/告警。

典型离线链路：业务库 → 定时同步 → 数据湖 → Spark 批处理 → 汇总表 → 报表。

''' + FIG_DATA_CONTROL_FLOW + '''

两条流的**方向和目标都不一样**：数据流横着走，追求吞吐和低延迟；控制流竖着管，追求准确和可审计。

分开设计的好处在故障时最明显：调度系统抖一下，不该直接变成数据延迟；元数据服务挂了，不该让正在跑的作业停下来。反过来，把血缘采集塞进数据链路的同步路径里，就是在用数据的 SLA 去担保治理的可用性。'''),
            ('## 三、为什么需要治理层', '''
没有治理的平台会退化为「数据沼泽」：表没人知道含义、字段改了没人通知、出了错无法追溯来源。治理层提供：

- **元数据**：表结构、Owner、更新时间，让人能找到数据。
- **血缘**：一张报表由哪些上游表计算而来，改字段时能评估影响面。
- **质量**：空值率、唯一性、波动检测，在错误数据扩散前拦截。
- **权限**：谁能读哪些数据，满足合规要求。'''),
        ],
        fig([(20,55,130,40,'采集层','Kafka / CDC','b1'),(175,55,130,40,'存储层','Lake / HDFS','b2'),(330,55,130,40,'计算层','Flink / Spark','b3'),(485,55,130,40,'服务层','OLAP / API','b5'),(640,55,100,40,'治理','贯穿','b1')],
            [(150,75,175,75,'l'),(305,75,330,75,'l'),(460,75,485,75,'l')],
            '图 1：五层平台架构，治理横切所有层',
            head='数据流从左到右，治理贯穿全程'),
        ('先分层定位，再深入某一层',
         ['80% 的「数据不对」问题都能通过分层排查定位到具体某一层。',
          '层间用 schema 与协议解耦，某层替换实现不应影响上下游。',
          '治理层短期看不出业务价值，长期决定平台能否规模化。'],
         ('平台不是组件堆叠', '把组件按职责分层并定义层间契约，才能避免数据沼泽与重复建设。')),
        [
            '别让服务层直接读计算层的中间状态，中间表应落到存储层，便于回放与审计。',
            '采集层必须考虑可重放性，否则下游计算出错时无法回溯修复。',
            '治理容易被当成「文档工作」而忽视，血缘和质量缺失会让后期改造成本极高。',
        ],
        [
            ('大数据平台通常分哪几层？', '采集、存储、计算、服务、治理五层；治理横切其余四层。'),
            ('为什么说治理层长期很重要？', '元数据、血缘、质量、权限让数据可发现、可追溯、可信任，缺乏治理的平台会退化为数据沼泽。'),
            ('数据不对时如何按层排查？', '依次检查采集是否丢数据、存储分区是否正确、计算逻辑是否一致、服务层是否缓存旧值。'),
            ('层间为什么要定义契约？', '用 schema 与协议解耦，替换某一层实现时不影响上下游，降低系统耦合与改造成本。'),
        ],
        ('数据流与控制流分离，治理横切所有层',
         '这是平台可维护性的关键设计原则，也是排查问题时的思考框架。'))

if __name__ == '__main__':
    gen()
    print('gen_start done')
