#!/usr/bin/env python3
"""计算引擎生态：Spark、Flink vs Spark、Hive、Trino，共 4 篇。"""
from pagegen import write, fig

# 页内第二张图：手写 SVG（pagegen.fig 只支持单行方块流程图）。
# 注意 <figure> 内部不能有空行，check.py 会校验。
FIG_STAGE_SPLIT = '''<figure class="fig">
<svg viewBox="0 0 760 250" class="dg" role="img" aria-label="图 2：Spark 按宽依赖切分 Stage，窄依赖在 Stage 内串成流水线">
<text class="th" x="380" y="30" text-anchor="middle">宽依赖处切 Stage，窄依赖串成流水线</text>
<rect class="bg" x="40" y="56" width="310" height="130" rx="10"/>
<text class="th" x="195" y="76" text-anchor="middle">Stage 1</text>
<rect class="b1" x="55" y="92" width="70" height="28" rx="6"/>
<text class="ts" x="90" y="106" text-anchor="middle" dominant-baseline="middle">P0</text>
<line class="la" x1="125" y1="106" x2="145" y2="106" marker-end="url(#arr-a)"/>
<rect class="b2" x="145" y="92" width="70" height="28" rx="6"/>
<text class="ts" x="180" y="106" text-anchor="middle" dominant-baseline="middle">map</text>
<line class="la" x1="215" y1="106" x2="235" y2="106" marker-end="url(#arr-a)"/>
<rect class="b2" x="235" y="92" width="100" height="28" rx="6"/>
<text class="ts" x="285" y="106" text-anchor="middle" dominant-baseline="middle">filter</text>
<rect class="b1" x="55" y="132" width="70" height="28" rx="6"/>
<text class="ts" x="90" y="146" text-anchor="middle" dominant-baseline="middle">P1</text>
<line class="la" x1="125" y1="146" x2="145" y2="146" marker-end="url(#arr-a)"/>
<rect class="b2" x="145" y="132" width="70" height="28" rx="6"/>
<text class="ts" x="180" y="146" text-anchor="middle" dominant-baseline="middle">map</text>
<line class="la" x1="215" y1="146" x2="235" y2="146" marker-end="url(#arr-a)"/>
<rect class="b2" x="235" y="132" width="100" height="28" rx="6"/>
<text class="ts" x="285" y="146" text-anchor="middle" dominant-baseline="middle">filter</text>
<text class="ts" x="195" y="174" text-anchor="middle">窄依赖：同一 Task 内流水线</text>
<text class="ts" x="390" y="78" text-anchor="middle">shuffle</text>
<line class="la" x1="335" y1="106" x2="430" y2="110" marker-end="url(#arr-a)"/>
<line class="la" x1="335" y1="106" x2="430" y2="150" marker-end="url(#arr-a)"/>
<line class="la" x1="335" y1="146" x2="430" y2="110" marker-end="url(#arr-a)"/>
<line class="la" x1="335" y1="146" x2="430" y2="150" marker-end="url(#arr-a)"/>
<rect class="bg" x="430" y="56" width="290" height="130" rx="10"/>
<text class="th" x="575" y="76" text-anchor="middle">Stage 2</text>
<rect class="b3" x="445" y="96" width="110" height="28" rx="6"/>
<text class="ts" x="500" y="110" text-anchor="middle" dominant-baseline="middle">reduce</text>
<line class="la" x1="555" y1="110" x2="570" y2="110" marker-end="url(#arr-a)"/>
<rect class="b5" x="570" y="96" width="135" height="28" rx="6"/>
<text class="ts" x="637" y="110" text-anchor="middle" dominant-baseline="middle">输出</text>
<rect class="b3" x="445" y="136" width="110" height="28" rx="6"/>
<text class="ts" x="500" y="150" text-anchor="middle" dominant-baseline="middle">reduce</text>
<line class="la" x1="555" y1="150" x2="570" y2="150" marker-end="url(#arr-a)"/>
<rect class="b5" x="570" y="136" width="135" height="28" rx="6"/>
<text class="ts" x="637" y="150" text-anchor="middle" dominant-baseline="middle">输出</text>
<text class="ts" x="575" y="176" text-anchor="middle">宽依赖：必须等上游全部写完</text>
<rect class="bg" x="40" y="196" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="214" text-anchor="middle" dominant-baseline="middle">Stage 边界 = shuffle 边界：下游必须等上游所有分区写完才能开始</text>
<text class="ts" x="380" y="234" text-anchor="middle" dominant-baseline="middle">所以 shuffle 既是性能瓶颈，也是数据倾斜最容易暴露的地方</text>
</svg>
<figcaption>图 2：中间那把交叉的箭头就是 Stage 的分界线</figcaption>
</figure>'''

FIG_MICROBATCH_VS_EVENT = '''<figure class="fig">
<svg viewBox="0 0 760 240" class="dg" role="img" aria-label="图 2：微批处理与逐事件处理在延迟上的差别">
<text class="th" x="380" y="30" text-anchor="middle">微批攒一攒再算，逐条来一条算一条</text>
<text class="ts" x="40" y="82" dominant-baseline="middle">Spark 微批</text>
<rect class="b4" x="130" y="66" width="150" height="32" rx="7"/>
<text class="ts" x="205" y="82" text-anchor="middle" dominant-baseline="middle">攒 1 秒</text>
<line class="la" x1="280" y1="82" x2="305" y2="82" marker-end="url(#arr-a)"/>
<rect class="b4" x="305" y="66" width="150" height="32" rx="7"/>
<text class="ts" x="380" y="82" text-anchor="middle" dominant-baseline="middle">一次性算完</text>
<line class="la" x1="455" y1="82" x2="480" y2="82" marker-end="url(#arr-a)"/>
<rect class="b4" x="480" y="66" width="130" height="32" rx="7"/>
<text class="ts" x="545" y="82" text-anchor="middle" dominant-baseline="middle">输出</text>
<text class="ta" x="630" y="82" dominant-baseline="middle">延迟≈批间隔</text>
<text class="ts" x="40" y="142" dominant-baseline="middle">Flink 逐条</text>
<rect class="b2" x="130" y="126" width="150" height="32" rx="7"/>
<text class="ts" x="205" y="142" text-anchor="middle" dominant-baseline="middle">来一条</text>
<line class="la" x1="280" y1="142" x2="305" y2="142" marker-end="url(#arr-a)"/>
<rect class="b2" x="305" y="126" width="150" height="32" rx="7"/>
<text class="ts" x="380" y="142" text-anchor="middle" dominant-baseline="middle">立即处理</text>
<line class="la" x1="455" y1="142" x2="480" y2="142" marker-end="url(#arr-a)"/>
<rect class="b2" x="480" y="126" width="130" height="32" rx="7"/>
<text class="ts" x="545" y="142" text-anchor="middle" dominant-baseline="middle">立即输出</text>
<text class="ta" x="630" y="142" dominant-baseline="middle">延迟≈毫秒级</text>
<rect class="bg" x="40" y="176" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="194" text-anchor="middle" dominant-baseline="middle">微批的延迟下限就是批间隔，调小批间隔会让调度开销占比急升</text>
<text class="ts" x="380" y="214" text-anchor="middle" dominant-baseline="middle">所以「Spark 也能实时」没错，但秒级以下和精细事件时间是另一回事</text>
</svg>
<figcaption>图 2：延迟差的不是实现快慢，是模型本身的下限</figcaption>
</figure>'''

FIG_PARTITION_BUCKET = '''<figure class="fig">
<svg viewBox="0 0 760 290" class="dg" role="img" aria-label="图 2：Hive 分区分目录、分桶在目录内分文件">
<text class="th" x="380" y="30" text-anchor="middle">分区是分目录，分桶是目录内分文件</text>
<rect class="b1" x="310" y="56" width="140" height="32" rx="7"/>
<text class="ts" x="380" y="72" text-anchor="middle" dominant-baseline="middle">表 orders</text>
<line class="la" x1="380" y1="88" x2="150" y2="116" marker-end="url(#arr-a)"/>
<line class="la" x1="380" y1="88" x2="380" y2="116" marker-end="url(#arr-a)"/>
<line class="la" x1="380" y1="88" x2="610" y2="116" marker-end="url(#arr-a)"/>
<rect class="b2" x="60" y="116" width="180" height="32" rx="7"/>
<text class="ts" x="150" y="132" text-anchor="middle" dominant-baseline="middle">dt=2024-01-01</text>
<rect class="b2" x="290" y="116" width="180" height="32" rx="7"/>
<text class="ts" x="380" y="132" text-anchor="middle" dominant-baseline="middle">dt=2024-01-02</text>
<rect class="b2" x="520" y="116" width="180" height="32" rx="7"/>
<text class="ts" x="610" y="132" text-anchor="middle" dominant-baseline="middle">dt=2024-01-03</text>
<text class="ts" x="380" y="164" text-anchor="middle">① 分区：按 dt 分目录，查询时裁剪掉无关目录</text>
<line class="la" x1="380" y1="148" x2="380" y2="176" marker-end="url(#arr-a)"/>
<rect class="b3" x="200" y="176" width="110" height="30" rx="7"/>
<text class="ts" x="255" y="191" text-anchor="middle" dominant-baseline="middle">bucket 0</text>
<rect class="b3" x="325" y="176" width="110" height="30" rx="7"/>
<text class="ts" x="380" y="191" text-anchor="middle" dominant-baseline="middle">bucket 1</text>
<rect class="b3" x="450" y="176" width="110" height="30" rx="7"/>
<text class="ts" x="505" y="191" text-anchor="middle" dominant-baseline="middle">bucket 2</text>
<text class="ts" x="380" y="222" text-anchor="middle">② 分桶：按 user_id 哈希分文件，join 和采样能少扫很多</text>
<rect class="bg" x="40" y="232" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="250" text-anchor="middle" dominant-baseline="middle">分区字段基数要低（日期好，userId 灾难）——高基数会造出海量小目录</text>
<text class="ts" x="380" y="270" text-anchor="middle" dominant-baseline="middle">分桶数一旦定下就不好改，改了要重写数据</text>
</svg>
<figcaption>图 2：分区裁掉的是目录，分桶裁掉的是目录里的文件</figcaption>
</figure>'''

FIG_FEDERATION = '''<figure class="fig">
<svg viewBox="0 0 760 300" class="dg" role="img" aria-label="图 2：Trino 用一条 SQL 关联三个不同数据源">
<text class="th" x="380" y="30" text-anchor="middle">一条 SQL 跨三个源，数据不用先搬到一起</text>
<rect class="b1" x="250" y="56" width="260" height="38" rx="8"/>
<text class="tm" x="380" y="75" text-anchor="middle" dominant-baseline="middle">SELECT * FROM hive.o JOIN mysql.u</text>
<line class="la" x1="380" y1="94" x2="380" y2="116" marker-end="url(#arr-a)"/>
<rect class="b2" x="280" y="116" width="200" height="34" rx="8"/>
<text class="ts" x="380" y="133" text-anchor="middle" dominant-baseline="middle">Trino Coordinator</text>
<line class="la" x1="330" y1="150" x2="160" y2="180" marker-end="url(#arr-a)"/>
<line class="la" x1="380" y1="150" x2="380" y2="180" marker-end="url(#arr-a)"/>
<line class="la" x1="430" y1="150" x2="600" y2="180" marker-end="url(#arr-a)"/>
<rect class="b3" x="60" y="180" width="200" height="34" rx="8"/>
<text class="ts" x="160" y="197" text-anchor="middle" dominant-baseline="middle">Hive Connector</text>
<rect class="b3" x="280" y="180" width="200" height="34" rx="8"/>
<text class="ts" x="380" y="197" text-anchor="middle" dominant-baseline="middle">MySQL Connector</text>
<rect class="b3" x="500" y="180" width="200" height="34" rx="8"/>
<text class="ts" x="600" y="197" text-anchor="middle" dominant-baseline="middle">Kafka Connector</text>
<text class="ts" x="160" y="232" text-anchor="middle">事实表，大</text>
<text class="ts" x="380" y="232" text-anchor="middle">维表，小</text>
<text class="ts" x="600" y="232" text-anchor="middle">实时流</text>
<rect class="bg" x="40" y="244" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="262" text-anchor="middle" dominant-baseline="middle">省掉了把维表 ETL 到数仓的链路，适合临时分析和跨源核对</text>
<text class="ts" x="380" y="282" text-anchor="middle" dominant-baseline="middle">但跨源 join 的速度由最慢的那个源决定，高频稳定查询还是该落到统一存储</text>
</svg>
<figcaption>图 2：省掉的是搬运，付出的是"最慢的源说了算"</figcaption>
</figure>'''

def gen():
    write(
        'compute/spark', '进阶', ['Spark', 'RDD', 'DataFrame', '内存计算'],
        'Spark 核心与内存计算：RDD、DataFrame、执行计划与调优',
        'Spark 核心与内存计算',
        ['Spark 用内存计算与 DAG 调度替代 MapReduce 的磁盘中间结果，批处理性能大幅提升。',
         'DataFrame 比 RDD 更高层， Catalyst 优化器可做列裁剪、谓词下推等自动优化。',
         '理解宽窄依赖与 Stage 划分，是理解 Spark 性能与 shuffle 的关键。'],
        [
            ('## 一、核心抽象', '''
| 抽象 | 特点 | 适用 |
| --- | --- | --- |
| RDD | 不可变分布式数据集，函数式变换 | 精细控制、非结构化 |
| DataFrame | 带 schema 的行集合，可 SQL 查询 | 结构化分析（主流） |
| Dataset | 类型安全的 DataFrame | Scala/Java 强类型场景 |

> [!TIP] 优先 DataFrame
> Catalyst 优化器只对 DataFrame/Dataset SQL 生效；手写 RDD 逻辑无法享受自动列裁剪与谓词下推。'''),
            ('## 二、宽窄依赖与 Stage', '''
- **窄依赖**：父分区只被一个子分区使用（如 map/filter），可流水线执行。
- **宽依赖**：父分区被多个子分区使用（如 groupByKey、join），必须 shuffle。

Spark 按宽依赖切分 Stage；shuffle 是主要性能开销来源，也是数据倾斜的高发区。

''' + FIG_STAGE_SPLIT + '''

**Stage 边界就是 shuffle 边界。** Stage 内部的窄依赖算子可以串成流水线，一条数据走完整条链再处理下一条，中间不落盘；一旦遇到宽依赖，上游所有分区必须全部写完，下游才能开始读——这是一道同步屏障。

两个后果都由此而来：shuffle 是性能瓶颈（写盘 + 网络 + 等待最慢分区），也是数据倾斜最容易暴露的地方（某个 key 特别多，对应的下游分区就拖住整个 Stage）。'''),
            ('## 三、常见调优', '''
- 合理设置 `spark.sql.shuffle.partitions`，避免分区过多（调度开销）或过少（单任务过大）。
- 数据倾斜：两阶段聚合、广播小表（broadcast join）、加盐打散热点 key。
- 序列化与内存：Kryo 序列化、控制缓存级别（MEMORY_AND_DISK）。'''),
        ],
        fig([(20,60,140,44,'RDD/DF','转换链','b1'),(185,60,140,44,'Catalyst','逻辑/物理计划','b2'),(350,60,140,44,'DAG 调度','切分 Stage','b3'),(515,60,160,44,'Shuffle','宽依赖交换','b5'),(700,60,50,44,'结果','输出','b1')],
            [(160,82,185,82,'l'),(325,82,350,82,'l'),(490,82,515,82,'l'),(675,82,700,82,'l')],
            '图 1：Spark 从 DataFrame 到执行结果的链路',
            foot='shuffle 是 Stage 边界，也是性能优化的重点'),
        ('DataFrame + Catalyst + Stage 划分是 Spark 性能三要素',
         ['手写 RDD 放弃了优化器，除非必要否则优先 DataFrame。',
          '宽依赖决定 shuffle，shuffle 决定性能与倾斜风险。',
          'shuffle 分区数与倾斜处理是最常见的调优点。'],
         ('内存计算不等于不用磁盘', 'shuffle 与缓存溢出仍会落盘，Spark 只是减少不必要的中间落盘。')),
        [
            '默认 shuffle 分区数 200 不改，导致小数据任务大量空分区。',
            '大表 join 不广播小表，产生不必要 shuffle。',
            '用 RDD 实现本可用 SQL 表达的聚合，失去优化器收益。',
        ],
        [
            ('RDD 与 DataFrame 的核心区别是什么？', 'RDD 是无 schema 的函数式数据集；DataFrame 带 schema 并可被 Catalyst 优化器优化，列裁剪与谓词下推自动生效。'),
            ('宽窄依赖如何影响 Stage 划分？', '宽依赖（shuffle）切分 Stage，窄依赖可流水线执行；减少宽依赖能降低开销。'),
            ('数据倾斜的常见解法有哪些？', '广播小表避免 join shuffle、两阶段聚合、对热点 key 加盐打散。'),
            ('为什么优先使用 DataFrame API？', '它能享受 Catalyst 优化列裁剪、谓词下推与代价优化，而 RDD 手写逻辑无法被优化。'),
        ],
        ('先选 DataFrame，再看 Stage，最后治倾斜',
         '这是 Spark 性能问题最有效的通用排查顺序。'))

    write(
        'compute/flink-vs-spark', '深入', ['Flink', 'Spark', '选型', '对比'],
        'Flink 与 Spark 的对比与选型：时间语义、延迟、状态与生态',
        'Flink 与 Spark 的对比与选型',
        ['Spark 以批处理见长，Structured Streaming 是微批；Flink 以真正的逐事件流处理见长。',
         '选择依据是延迟需求、状态复杂度与一致性要求，而不是流行度。',
         '两者常共存：Flink 做实时，Spark 做离线与迭代，共享湖表存储。'],
        [
            ('## 一、核心差异对比', '''
| 维度 | Flink | Spark |
| --- | --- | --- |
| 处理模型 | 逐事件流处理 | 批为主，流是微批 |
| 延迟 | 毫秒级 | 秒级（受批间隔限制） |
| 时间语义 | 事件时间 + Watermark 一等公民 | 支持但模型较晚引入 |
| 状态管理 | 一等公民，多种后端 | 结构化流状态较简单 |
| 容错 | Barrier 快照，Exactly-Once | WAL + 位点，微批语义 |
| 迭代计算 | 非强项 | 强（MLlib、图计算） |
| SQL 生态 | Flink SQL | Spark SQL（更成熟） |

''' + FIG_MICROBATCH_VS_EVENT + '''

延迟上的差距不是"谁实现得更快"，而是模型本身的下限：微批必须先攒满一个批间隔才能开算，这个间隔就是延迟的地板。把间隔调到 100ms，调度和任务启动的固定开销占比会急剧上升，吞吐反而下降。

所以「Spark 也能做实时」这句话本身没错——秒级场景它完全够用；但秒级以下的延迟要求，以及需要精细事件时间和复杂状态的场景，微批模型会很吃力。'''),
            ('## 二、什么时候选谁', '''
- **选 Flink**：秒级以下延迟、复杂事件时间、复杂状态（去重/CEP）、实时数仓。
- **选 Spark**：大规模离线批处理、机器学习迭代、已有 Spark 生态与团队栈。
- **两者共存**：实时链路 Flink 写入湖表，离线链路 Spark 做重算与特征工程，对外统一查询。

> [!NOTE] 常见误区
> 「Spark Streaming 也能做实时」没错，但微批模型在超低延迟与精细事件时间处理上有上限；「Flink 能替掉 Spark」也不准确，迭代计算与生态成熟度仍有差异。'''),
            ('## 三、迁移成本', '''
从 Spark 迁 Flink 的难点不是 API，而是思维：从「一批算完」转为「持续运行、状态常驻」。需要重新设计：

- 状态与 TTL、Checkpoint 配置。
- 时间语义与 Watermark。
- 下游 Sink 的一致性支持（upsert/事务）。'''),
        ],
        fig([(20,60,190,46,'延迟需求','毫秒 or 分钟？','b1'),(235,60,190,46,'状态复杂度','去重/CEP?','b2'),(450,60,190,46,'一致性','Exactly-Once?','b3'),(665,60,80,46,'选型','Flink/Spark','b5')],
            [(210,83,235,83,'l'),(425,83,450,83,'l'),(640,83,665,83,'l')],
            '图 1：按需求而非流行度做引擎选型',
            foot='两者常共存，共享湖表存储与统一口径'),
        ('按延迟、状态与一致性选型，而非流行度',
         ['Flink 的实时与状态能力是结构性优势；Spark 的批与生态成熟度是结构性优势。',
          '微批与逐事件的差别在低延迟与事件时间精度上最明显。',
          '迁移成本主要在思维模型，而不是 API。'],
         ('流批一体不等于一个引擎包打天下', '多数生产系统是 Flink + Spark 共存，共享存储与口径。')),
        [
            '因为 Fink 流行就用它做离线迭代计算，效率反而下降。',
            '认为 Spark Streaming 与 Flink 只是 API 不同，忽略时间语义差异。',
            '迁移时只改 API，未重新设计状态与下游一致性。',
        ],
        [
            ('Flink 与 Spark 最核心的区别是什么？', 'Flink 是真正的逐事件流处理、事件时间一等公民；Spark 以批为主、流是微批，延迟下限受批间隔约束。'),
            ('什么场景优先选 Flink？', '毫秒级延迟、复杂事件时间、复杂状态（去重/CEP）、实时数仓。'),
            ('什么场景仍适合 Spark？', '大规模离线批处理、机器学习迭代计算、已有 Spark 生态与团队栈。'),
           ('从 Spark 迁 Flink 的主要难点是什么？', '思维模型从「一批算完」变为「持续运行、状态常驻」，需重新设计状态、TTL、Checkpoint 与 Sink 一致性。'),
        ],
        ('先定需求，再定引擎，最后定共存方式',
         '这是避免技术选型翻车的基本顺序。'))

    write(
        'compute/hive', '进阶', ['Hive', '离线数仓', 'Metastore', '分区'],
        'Hive 与离线数仓：Metastore、分区分桶、执行引擎与治理',
        'Hive 与离线数仓',
        ['Hive 在 Hadoop 上提供 SQL 抽象，Metastore 是大数据生态的元数据中枢。',
         '分区与分桶是离线数仓性能优化的基础手段。',
         '现代 Hive 常以 Tez/Spark 为执行引擎，并与湖表格式共享 Metastore。'],
        [
            ('## 一、Hive 组件与执行流程', '''
| 组件 | 职责 |
| --- | --- |
| Metastore | 表结构、分区、位置等元数据 |
| Driver | SQL 解析、编译、优化、执行调度 |
| 执行引擎 | MapReduce / Tez / Spark |

SQL → 解析 → 逻辑计划 → 物理计划 → 提交集群执行。Metastore 是 Hive 的核心，也是其他引擎共享表元数据的入口。'''),
            ('## 二、分区与分桶', '''
- **分区**：按日期等业务字段把数据分目录，查询时分区裁剪减少扫描。
- **分桶**：按 hash 把数据分成固定数量文件，适合 join 与采样优化。

> [!WARNING] 分区过细
> 按高基数字段（如 userId）分区会产生海量小目录与小文件，元数据与查询性能都会被拖垮。

''' + FIG_PARTITION_BUCKET + '''

两者裁掉的东西不同：**分区裁掉的是目录**（查 1 月 2 日就只进那一个目录），**分桶裁掉的是目录里的文件**（按 user_id join 时，只需要比对编号相同的桶）。

选字段的原则也相反：分区字段要**低基数**（日期、地区），高基数会造出海量小目录；分桶字段要**高基数且分布均匀**（用户 ID），否则桶会严重不均。另外分桶数定下后不好改，改了得重写数据，设计时要按未来数据量预留。'''),
            ('## 三、离线数仓建模', '''
常见维度建模：事实表（度量事件）+ 维度表（描述属性），配合星型/雪花模型。

分层：ODS → DWD → DWS → ADS，每层职责清晰、口径统一。离线数仓的难点往往不是技术，而是**口径一致性**与**数据质量**。'''),
        ],
        fig([(20,60,150,44,'SQL','查询请求','b1'),(195,60,150,44,'Driver','编译优化','b2'),(370,60,150,44,'Metastore','元数据','b3'),(545,60,185,44,'执行引擎','Tez/Spark','b5')],
            [(170,82,195,82,'l'),(345,82,370,82,'la'),(520,82,545,82,'l')],
            '图 1：Hive 查询执行链路',
            foot='Metastore 是元数据中枢，被多引擎共享'),
        ('Metastore 是元数据中枢，分区裁剪是性能基础',
         ['Hive 的价值是把 MapReduce 封装成 SQL，并沉淀元数据。',
          '分区要按高价值过滤字段，避免高基数导致小目录爆炸。',
          '离线数仓的难点在口径与质量，而非 SQL 语法。'],
         ('Hive 不等于数仓', '它只是 SQL 与元数据层，数仓还需要建模规范、分层与治理。')),
        [
            '按 userId 等高基数字段分区，产生海量小文件。',
            'Metastore 与湖表元数据不同步，导致各引擎看到不同表结构。',
            '只堆事实表不做维度建模，查询复杂度失控。',
        ],
        [
            ('Hive 中 Metastore 的作用是什么？', '保存表结构、分区与数据位置等元数据，是 Hive 与其他引擎共享表信息的中枢。'),
            ('分区与分桶的区别是什么？', '分区按业务字段分目录并支持分区裁剪；分桶按 hash 分成固定文件数，优化 join 与采样。'),
            ('为什么分区不能按高基数字段设计？', '会产生海量小目录与小文件，压垮元数据与查询性能。'),
            ('离线数仓的主要难点是什么？', '口径一致性与数据质量，而非 SQL 语法或单一技术组件。'),
        ],
        ('Hive 提供 SQL 与元数据，数仓需要建模与治理',
         '分清工具与体系，才能建出可维护的离线数仓。'))

    write(
        'compute/trino', '进阶', ['Trino', 'Presto', '交互式查询', '联邦查询'],
        'Trino/Presto 交互式查询：架构、联邦查询与性能优化',
        'Trino/Presto 交互式查询',
        ['Trino 是分布式 SQL 查询引擎，主打交互式分析与多数据源联邦查询。',
         'Coordinator + Worker 架构，查询被拆成 Stage 并行执行。',
         '它不存储数据，通过 Connector 读 Hive/Iceberg/Kafka/MySQL 等源。'],
        [
            ('## 一、架构与查询流程', '''
- **Coordinator**：解析 SQL、生成与调度查询计划。
- **Worker**：执行 Task，处理数据分片。
- **Connector**：对接数据源，提供元数据与数据读取。

查询被拆成多个 Stage，Stage 间通过 exchange 交换数据。与 Spark 不同，Trino 追求**低延迟交互**，查询失败即返回错误，不做作业级容错重试。'''),
            ('## 二、联邦查询的价值', '''
Trino 可在一条 SQL 中关联多个数据源（如 Hive 事实表 + MySQL 维表），避免数据搬运：

- 减少 ETL 链路与数据副本。
- 适合临时分析、数据探索与跨源核对。

> [!NOTE] 联邦不是万能
> 跨源 join 的性能受最慢数据源与网络传输限制，高频稳定查询仍应落到统一存储。

''' + FIG_FEDERATION + '''

省下来的是**搬运**：不必为了一次关联分析，先写个 ETL 把 MySQL 维表同步到数仓。这对临时分析、数据探索和跨系统核对非常合适。

付出的代价是**速度由最慢的源决定**。Hive 侧能并行扫几百个文件，MySQL 侧却只能单连接慢慢拉，整条查询就被它拖住。所以联邦适合"偶尔查一次"，一旦某个查询变成每天跑几百遍的固定需求，还是该把数据落到统一存储里。'''),
            ('## 三、性能注意点', '''
- 分区裁剪与谓词下推依赖 Connector 能力，选源时要确认下推支持。
- 合理设置查询队列与资源组，避免大查询拖垮集群。
- 少量大查询比海量小查询更可控；小文件会显著拉慢读取。'''),
        ],
        fig([(20,60,170,44,'Coordinator','解析与调度','b1'),(215,60,170,44,'Worker 集群','并行执行','b2'),(410,60,170,44,'Connector','联邦接入','b3'),(605,60,135,44,'数据源','Hive/DB/湖','b5')],
            [(190,82,215,82,'l'),(385,82,410,82,'l'),(580,82,605,82,'l')],
            '图 1：Trino 的协调-执行-接入三层',
            foot='不存储数据，通过 Connector 联邦查询多源'),
        ('Coordinator 调度、Worker 执行、Connector 接入',
         ['Trino 主打低延迟交互查询，与批处理引擎定位不同。',
          '联邦查询减少数据搬运，但性能受最慢源限制。',
          '下推能力与小文件数量直接影响查询延迟。'],
         ('Trino 不做作业级容错', '查询失败需重跑，不适合超长批处理任务。')),
        [
            '用 Trino 跑超长 ETL 作业，失败后无法恢复。',
            '跨源 join 大数据表，网络传输成为瓶颈。',
            '忽略 Connector 下推能力，导致全表扫描。',
        ],
        [
            ('Trino 的典型架构是什么？', 'Coordinator 解析与调度查询，Worker 并行执行 Task，Connector 对接多种数据源。'),
            ('联邦查询的价值与限制是什么？', '价值是一条 SQL 关联多源、避免数据搬运；限制是性能受最慢数据源与网络限制，不适合高频稳定大查询。'),
            ('Trino 与 Spark 的定位差异是什么？', 'Trino 主打低延迟交互式查询、无作业级容错；Spark 主打高吞吐批处理与复杂计算。'),
            ('影响 Trino 查询性能的关键因素有哪些？', 'Connector 的分区裁剪与谓词下推能力、小文件数量、资源组与并发控制。'),
        ],
        ('交互式查询看延迟，联邦查询看瓶颈源',
         '理解这两点，才能把 Trino 用在合适的场景。'))

if __name__ == '__main__':
    gen()
    print('gen_compute done')
