#!/usr/bin/env python3
"""存储与数据湖：HDFS/对象存储、Kafka、列格式、湖表格式、湖仓架构，共 5 篇。"""
from pagegen import write, fig

# 页内第二张图：手写 SVG（pagegen.fig 只支持单行方块流程图）。
# 注意 <figure> 内部不能有空行，check.py 会校验。
FIG_RENAME_COST = '''<figure class="fig">
<svg viewBox="0 0 760 230" class="dg" role="img" aria-label="图 2：HDFS 与对象存储上 rename 代价的差别">
<text class="th" x="380" y="30" text-anchor="middle">rename：HDFS 改指针，对象存储搬数据</text>
<rect class="bg" x="40" y="56" width="330" height="110" rx="10"/>
<text class="th" x="205" y="78" text-anchor="middle">HDFS</text>
<rect class="b1" x="60" y="92" width="290" height="30" rx="7"/>
<text class="ts" x="205" y="107" text-anchor="middle" dominant-baseline="middle">NameNode 改一条元数据</text>
<text class="ta" x="205" y="144" text-anchor="middle">原子、毫秒级</text>
<rect class="bg" x="390" y="56" width="330" height="110" rx="10"/>
<text class="th" x="555" y="78" text-anchor="middle">对象存储</text>
<rect class="b5" x="410" y="92" width="290" height="30" rx="7"/>
<text class="ts" x="555" y="107" text-anchor="middle" dominant-baseline="middle">复制全部字节 → 删除原对象</text>
<text class="ta" x="555" y="144" text-anchor="middle">非原子、随数据量线性增长</text>
<rect class="bg" x="40" y="176" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="194" text-anchor="middle" dominant-baseline="middle">所以在对象存储上提交任务，不能靠「写临时目录再 rename」这套老办法</text>
<text class="ts" x="380" y="214" text-anchor="middle" dominant-baseline="middle">表格式层改用「写文件 + 原子换元数据指针」，这正是它存在的理由之一</text>
</svg>
<figcaption>图 2：一个改元数据，一个搬字节——差的不是常数，是量级</figcaption>
</figure>'''

FIG_KAFKA_GROUP = '''<figure class="fig">
<svg viewBox="0 0 760 270" class="dg" role="img" aria-label="图 2：分区数决定消费者组的并行度上限">
<text class="th" x="380" y="30" text-anchor="middle">分区数是消费并行度的上限</text>
<text class="th" x="195" y="60" text-anchor="middle">3 分区 / 2 消费者</text>
<rect class="b1" x="60" y="76" width="100" height="26" rx="6"/>
<text class="ts" x="110" y="89" text-anchor="middle" dominant-baseline="middle">P0</text>
<rect class="b1" x="60" y="108" width="100" height="26" rx="6"/>
<text class="ts" x="110" y="121" text-anchor="middle" dominant-baseline="middle">P1</text>
<rect class="b1" x="60" y="140" width="100" height="26" rx="6"/>
<text class="ts" x="110" y="153" text-anchor="middle" dominant-baseline="middle">P2</text>
<line class="la" x1="160" y1="89" x2="220" y2="88" marker-end="url(#arr-a)"/>
<line class="la" x1="160" y1="121" x2="220" y2="98" marker-end="url(#arr-a)"/>
<line class="la" x1="160" y1="153" x2="220" y2="137" marker-end="url(#arr-a)"/>
<rect class="b3" x="220" y="76" width="110" height="34" rx="7"/>
<text class="ts" x="275" y="93" text-anchor="middle" dominant-baseline="middle">C1</text>
<rect class="b3" x="220" y="120" width="110" height="34" rx="7"/>
<text class="ts" x="275" y="137" text-anchor="middle" dominant-baseline="middle">C2</text>
<text class="ts" x="195" y="186" text-anchor="middle">C1 扛 2 个分区，有倾斜</text>
<line class="ld" x1="385" y1="50" x2="385" y2="214"/>
<text class="th" x="565" y="60" text-anchor="middle">3 分区 / 4 消费者</text>
<rect class="b1" x="430" y="76" width="100" height="26" rx="6"/>
<text class="ts" x="480" y="89" text-anchor="middle" dominant-baseline="middle">P0</text>
<rect class="b1" x="430" y="108" width="100" height="26" rx="6"/>
<text class="ts" x="480" y="121" text-anchor="middle" dominant-baseline="middle">P1</text>
<rect class="b1" x="430" y="140" width="100" height="26" rx="6"/>
<text class="ts" x="480" y="153" text-anchor="middle" dominant-baseline="middle">P2</text>
<line class="la" x1="530" y1="89" x2="590" y2="84" marker-end="url(#arr-a)"/>
<line class="la" x1="530" y1="121" x2="590" y2="116" marker-end="url(#arr-a)"/>
<line class="la" x1="530" y1="153" x2="590" y2="148" marker-end="url(#arr-a)"/>
<rect class="b3" x="590" y="70" width="110" height="28" rx="6"/>
<text class="ts" x="645" y="84" text-anchor="middle" dominant-baseline="middle">C1</text>
<rect class="b3" x="590" y="102" width="110" height="28" rx="6"/>
<text class="ts" x="645" y="116" text-anchor="middle" dominant-baseline="middle">C2</text>
<rect class="b3" x="590" y="134" width="110" height="28" rx="6"/>
<text class="ts" x="645" y="148" text-anchor="middle" dominant-baseline="middle">C3</text>
<rect class="b4" x="590" y="166" width="110" height="28" rx="6"/>
<text class="ts" x="645" y="180" text-anchor="middle" dominant-baseline="middle">C4 空闲</text>
<text class="ts" x="565" y="210" text-anchor="middle">多出来的消费者分不到分区</text>
<rect class="bg" x="40" y="222" width="680" height="42" rx="9"/>
<text class="ts" x="380" y="238" text-anchor="middle" dominant-baseline="middle">要提高消费并行度，只能先加分区——分区数是硬上限</text>
<text class="ts" x="380" y="256" text-anchor="middle" dominant-baseline="middle">但分区只能加不能减，且加分区会打乱按 key 的分区归属</text>
</svg>
<figcaption>图 2：加消费者加不出并行度，分区数才是那个天花板</figcaption>
</figure>'''

FIG_COLUMNAR_LAYOUT = '''<figure class="fig">
<svg viewBox="0 0 760 240" class="dg" role="img" aria-label="图 2：查三列时行式要扫全部而列式只读三列">
<text class="th" x="380" y="30" text-anchor="middle">查 3 列时，行式要扫全部，列式只读 3 列</text>
<text class="ts" x="40" y="76" dominant-baseline="middle">行式</text>
<rect class="b4" x="150" y="62" width="85" height="28" rx="6"/>
<text class="tm" x="192" y="76" text-anchor="middle" dominant-baseline="middle">c1</text>
<rect class="b4" x="240" y="62" width="85" height="28" rx="6"/>
<text class="tm" x="282" y="76" text-anchor="middle" dominant-baseline="middle">c2</text>
<rect class="b4" x="330" y="62" width="85" height="28" rx="6"/>
<text class="tm" x="372" y="76" text-anchor="middle" dominant-baseline="middle">c3</text>
<rect class="b4" x="420" y="62" width="85" height="28" rx="6"/>
<text class="tm" x="462" y="76" text-anchor="middle" dominant-baseline="middle">c4</text>
<rect class="b4" x="510" y="62" width="85" height="28" rx="6"/>
<text class="tm" x="552" y="76" text-anchor="middle" dominant-baseline="middle">c5</text>
<rect class="b4" x="600" y="62" width="85" height="28" rx="6"/>
<text class="tm" x="642" y="76" text-anchor="middle" dominant-baseline="middle">c6</text>
<text class="ta" x="700" y="76" dominant-baseline="middle">100%</text>
<text class="ts" x="40" y="130" dominant-baseline="middle">列式</text>
<rect class="b2" x="150" y="116" width="85" height="28" rx="6"/>
<text class="tm" x="192" y="130" text-anchor="middle" dominant-baseline="middle">c1</text>
<rect class="b2" x="240" y="116" width="85" height="28" rx="6"/>
<text class="tm" x="282" y="130" text-anchor="middle" dominant-baseline="middle">c2</text>
<rect class="b2" x="330" y="116" width="85" height="28" rx="6"/>
<text class="tm" x="372" y="130" text-anchor="middle" dominant-baseline="middle">c3</text>
<rect class="bg" x="420" y="116" width="85" height="28" rx="6"/>
<text class="tm" x="462" y="130" text-anchor="middle" dominant-baseline="middle">c4</text>
<rect class="bg" x="510" y="116" width="85" height="28" rx="6"/>
<text class="tm" x="552" y="130" text-anchor="middle" dominant-baseline="middle">c5</text>
<rect class="bg" x="600" y="116" width="85" height="28" rx="6"/>
<text class="tm" x="642" y="130" text-anchor="middle" dominant-baseline="middle">c6</text>
<text class="ta" x="700" y="130" dominant-baseline="middle">50%</text>
<text class="ts" x="380" y="168" text-anchor="middle">虚线框的列根本不从磁盘读出来</text>
<rect class="bg" x="40" y="186" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="204" text-anchor="middle" dominant-baseline="middle">再加上同列数据类型相同、重复度高，字典编码和 RLE 的压缩率远胜行式</text>
<text class="ts" x="380" y="224" text-anchor="middle" dominant-baseline="middle">footer 里的 min/max 还能让整个 Row Group 被跳过，这叫谓词下推</text>
</svg>
<figcaption>图 2：列裁剪省的是 IO，压缩省的是空间，下推省的是整块数据</figcaption>
</figure>'''

FIG_SNAPSHOT_COMMIT = '''<figure class="fig">
<svg viewBox="0 0 760 238" class="dg" role="img" aria-label="图 2：表格式通过原子切换快照指针实现提交与时间旅行">
<text class="th" x="380" y="30" text-anchor="middle">原子提交：读者要么看到旧快照，要么看到新快照</text>
<rect class="b1" x="50" y="62" width="150" height="44" rx="9"/>
<text class="tb" x="125" y="78" text-anchor="middle" dominant-baseline="middle">Snapshot 1</text>
<text class="ts" x="125" y="96" text-anchor="middle" dominant-baseline="middle">file A, B</text>
<line class="l" x1="200" y1="84" x2="240" y2="84" marker-end="url(#arr)"/>
<rect class="b2" x="240" y="62" width="150" height="44" rx="9"/>
<text class="tb" x="315" y="78" text-anchor="middle" dominant-baseline="middle">Snapshot 2</text>
<text class="ts" x="315" y="96" text-anchor="middle" dominant-baseline="middle">+ file C</text>
<line class="l" x1="390" y1="84" x2="430" y2="84" marker-end="url(#arr)"/>
<rect class="b3" x="430" y="62" width="150" height="44" rx="9"/>
<text class="tb" x="505" y="78" text-anchor="middle" dominant-baseline="middle">Snapshot 3</text>
<text class="ts" x="505" y="96" text-anchor="middle" dominant-baseline="middle">- B, + D</text>
<text class="ta" x="600" y="84" dominant-baseline="middle">当前版本</text>
<text class="ts" x="125" y="126" text-anchor="middle">旧快照保留</text>
<text class="ts" x="315" y="126" text-anchor="middle">旧快照保留</text>
<line class="la" x1="505" y1="144" x2="505" y2="110" marker-end="url(#arr-a)"/>
<rect class="b4" x="420" y="144" width="170" height="32" rx="7"/>
<text class="ts" x="505" y="160" text-anchor="middle" dominant-baseline="middle">元数据指针（原子切换）</text>
<rect class="bg" x="40" y="188" width="680" height="42" rx="9"/>
<text class="ts" x="380" y="204" text-anchor="middle" dominant-baseline="middle">提交就是把指针从 snapshot 2 换成 snapshot 3，这一步是原子的</text>
<text class="ts" x="380" y="222" text-anchor="middle" dominant-baseline="middle">读者在切换前后各自看到完整版本，永远不会读到写了一半的状态</text>
</svg>
<figcaption>图 2：旧快照不删，所以既能回滚，也能时间旅行</figcaption>
</figure>'''

FIG_LAKEHOUSE_LAYERS = '''<figure class="fig">
<svg viewBox="0 0 760 250" class="dg" role="img" aria-label="图 2：湖仓分层落在统一存储上，实时与离线写同一张表">
<text class="th" x="380" y="30" text-anchor="middle">实时与离线写同一张表，而不是两套存储</text>
<rect class="b1" x="40" y="62" width="160" height="46" rx="9"/>
<text class="tb" x="120" y="78" text-anchor="middle" dominant-baseline="middle">ODS</text>
<text class="ts" x="120" y="96" text-anchor="middle" dominant-baseline="middle">原始、可回放</text>
<line class="l" x1="200" y1="85" x2="225" y2="85" marker-end="url(#arr)"/>
<rect class="b2" x="225" y="62" width="160" height="46" rx="9"/>
<text class="tb" x="305" y="78" text-anchor="middle" dominant-baseline="middle">DWD</text>
<text class="ts" x="305" y="96" text-anchor="middle" dominant-baseline="middle">清洗后明细</text>
<line class="l" x1="385" y1="85" x2="410" y2="85" marker-end="url(#arr)"/>
<rect class="b3" x="410" y="62" width="160" height="46" rx="9"/>
<text class="tb" x="490" y="78" text-anchor="middle" dominant-baseline="middle">DWS</text>
<text class="ts" x="490" y="96" text-anchor="middle" dominant-baseline="middle">轻度汇总</text>
<line class="l" x1="570" y1="85" x2="595" y2="85" marker-end="url(#arr)"/>
<rect class="b5" x="595" y="62" width="125" height="46" rx="9"/>
<text class="tb" x="657" y="78" text-anchor="middle" dominant-baseline="middle">ADS</text>
<text class="ts" x="657" y="96" text-anchor="middle" dominant-baseline="middle">应用集市</text>
<line class="la" x1="120" y1="108" x2="120" y2="124" marker-end="url(#arr-a)"/>
<line class="la" x1="305" y1="108" x2="305" y2="124" marker-end="url(#arr-a)"/>
<line class="la" x1="490" y1="108" x2="490" y2="124" marker-end="url(#arr-a)"/>
<line class="la" x1="657" y1="108" x2="657" y2="124" marker-end="url(#arr-a)"/>
<rect class="bg" x="40" y="124" width="680" height="56" rx="10"/>
<text class="th" x="380" y="144" text-anchor="middle">统一湖表存储（Iceberg / Hudi / Delta）</text>
<text class="ts" x="380" y="166" text-anchor="middle" dominant-baseline="middle">分层靠元数据区分，不靠物理搬迁</text>
<line class="la" x1="250" y1="190" x2="250" y2="182" marker-end="url(#arr-a)"/>
<rect class="b4" x="150" y="190" width="200" height="34" rx="7"/>
<text class="ts" x="250" y="207" text-anchor="middle" dominant-baseline="middle">Flink 实时写：分钟级可见</text>
<line class="la" x1="510" y1="190" x2="510" y2="182" marker-end="url(#arr-a)"/>
<rect class="b4" x="410" y="190" width="200" height="34" rx="7"/>
<text class="ts" x="510" y="207" text-anchor="middle" dominant-baseline="middle">Spark 离线修正：重算全量</text>
<text class="ta" x="380" y="242" text-anchor="middle">判断标准：同一张表能不能既被实时写、又被离线读</text>
</svg>
<figcaption>图 2：两条链路写同一张表，才叫湖仓；写两套表就还是 Lambda</figcaption>
</figure>'''

def gen():
    write(
        'storage/hdfs-object', '进阶', ['HDFS', '对象存储', 'S3', '存储底座'],
        'HDFS 与对象存储的取舍：架构差异、一致性与在大数据栈中的定位',
        'HDFS 与对象存储的取舍',
        ['HDFS 是移动计算到数据的分布式文件系统；对象存储是廉价、无限扩展的 HTTP 存储。',
         'HDFS 强一致、适合频繁读写；对象存储高持久低成本，但原子 rename 与随机写弱。',
         '云上数据湖普遍以对象存储为底座，计算引擎通过文件抽象访问。'],
        [
            ('## 一、架构差异', '''
| 维度 | HDFS | 对象存储（S3/OSS） |
| --- | --- | --- |
| 命名空间 | 层级文件系统 | 扁平 bucket + key |
| 一致性 | 强一致（较新版本） | 最终一致（现代服务已改善） |
| 写入 | 支持追加，随机写弱 | 整体 PUT，不支持就地改 |
| rename | 原子且高效 | 昂贵（复制+删除） |
| 成本 | 需自建集群 | 按量付费、极低成本 |
| 扩展 | 受 NameNode 限制 | 近乎无限 |'''),
            ('## 二、对计算引擎的影响', '''
计算引擎的文件抽象必须适配对象存储特性：

- **列格式分块读取**：Parquet/ORC 可按 footer 与 row group 并行读，避免全文件扫描。
- **避免频繁 rename**：提交任务时用「写临时目录 + 元数据提交」替代目录 rename（这正是 Iceberg/Hudi 等表格式的价值之一）。
- **一致性读**：对象存储 list 操作的最终一致性可能导致「刚写的文件看不到」，需要在提交协议层面处理。

''' + FIG_RENAME_COST + '''

rename 的差距不是一个常数，而是一个量级：HDFS 只改 NameNode 里的一条元数据，对象存储却要把全部字节复制一遍再删掉原对象，耗时随文件大小线性增长，而且中途失败会留下两份数据。

这解释了为什么 Hive 那套「写临时目录，成功后 rename 到正式目录」的提交协议在对象存储上会慢到不可接受，也解释了 Iceberg/Hudi 为什么要改成「写好数据文件，再原子地换一次元数据指针」。'''),
            ('## 三、选型建议', '''
- 自建机房、超低延迟访问、强一致需求 → HDFS。
- 云原生、弹性、成本优先、与湖表格式配合 → 对象存储。
- 混合场景常见做法：热数据用 HDFS/本地盘缓存，冷数据落对象存储。'''),
        ],
        fig([(25,60,150,44,'计算引擎','Flink/Spark','b1'),(200,60,160,44,'表格式层','Iceberg/Hudi','b2'),(385,60,160,44,'文件抽象','Parquet/ORC','b3'),(570,60,165,44,'存储底座','HDFS/对象存储','b5')],
            [(175,82,200,82,'l'),(360,82,385,82,'l'),(545,82,570,82,'l')],
            '图 1：从计算引擎到存储底座的层次',
            foot='表格式层屏蔽了对象存储的 rename 与一致性弱点'),
        ('HDFS 强一致，对象存储低成本高扩展，表格式层弥合差异',
         ['对象存储的 rename 昂贵，是许多提交协议优化的根源。',
          '列格式 + 表格式让对象存储可以承担分析型负载。',
          '云上默认选对象存储，但要注意 list 一致性与小文件问题。'],
         ('对象存储不是文件系统', '它没有真正的目录与原子 rename，套用 POSIX 语义会踩坑。')),
        [
            '在对象存储上高频 rename 分区目录，导致提交极慢。',
            '忽略 list 最终一致性，任务刚写完就读导致数据缺失。',
            '小文件海量写入对象存储，元数据与请求成本失控。',
        ],
        [
            ('HDFS 与对象存储的核心差异是什么？', 'HDFS 是强一致的层级文件系统、rename 高效；对象存储是扁平的 HTTP 存储、rename 昂贵但成本低且近乎无限扩展。'),
            ('为什么对象存储上的 rename 是问题？', '它通常要复制再删除，代价高且非原子；表格式用元数据提交替代目录 rename 来规避。'),
            ('列格式为什么适合对象存储？', 'Parquet/ORC 可按 row group 并行读取并通过 footer 定位，避免整文件扫描与随机写。'),
            ('什么时候仍选 HDFS？', '自建机房、要求强一致与低延迟随机读写、已有成熟 HDFS 集群时。'),
        ],
        ('存储底座决定了表格式与提交协议的设计',
         '理解对象存储的弱点，才能理解湖表格式存在的意义。'))

    write(
        'storage/kafka', '进阶', ['Kafka', '日志', '分区', '消费语义'],
        'Kafka 核心机制：日志模型、分区与消费位点、幂等与事务',
        'Kafka：日志、分区与消费语义',
        ['Kafka 是分布式提交日志：append-only、按分区有序、可重放。',
         '分区是并发与扩展的基本单位，也是 Flink Source 并行度的上限来源。',
         '消费语义由位点提交方式决定；事务与幂等生产者支撑 Exactly-Once 链路。'],
        [
            ('## 一、日志与分区模型', '''
| 概念 | 作用 |
| --- | --- |
| Topic | 一类消息的逻辑分类 |
| Partition | 并发与有序的最小单位 |
| Offset | 分区内消息的唯一位置 |
| Consumer Group | 一组消费者共同消费一个 Topic |

**分区内有序、分区间无序**：需要全局有序时只能单分区，代价是吞吐受限。'''),
            ('## 二、消费语义', '''
- **At-Most-Once**：先处理再提交位点，崩溃可能丢数据。
- **At-Least-Once**：先处理再提交，崩溃可能重复。
- **Exactly-Once**：幂等生产者 + 事务 + 消费者位点与处理结果在同一个事务中提交。

Flink 的 Kafka Connector 把位点作为算子状态纳入 Checkpoint，实现端到端一致性。

''' + FIG_KAFKA_GROUP + '''

**一个分区同一时刻只能被组内一个消费者消费。** 所以消费者比分区多时，多出来的只能空转；想提高消费并行度，唯一的办法是先加分区。

加分区本身也有代价：分区数**只能增不能减**，而且扩分区会改变 key 的哈希归属，原本落在同一分区的 key 可能分散出去，对依赖分区内有序的下游是破坏性的。容量规划时要留出余量。'''),
            ('## 三、关键运维参数', '''
- `retention.ms`：保留时长决定可回放的历史窗口，直接影响 Kappa 架构可行性。
- 分区数：决定最大消费并行度，也影响 broker 负载与文件句柄数。
- `acks=all` + `min.insync.replicas`：不丢数据的前提，但增加写入延迟。'''),
        ],
        fig([(20,60,170,44,'Producer','分区写入','b1'),(215,60,170,44,'Broker 日志','append-only','b2'),(410,60,170,44,'Consumer','按位点读取','b3'),(605,60,135,44,'Flink','位点入状态','b5')],
            [(190,82,215,82,'l'),(385,82,410,82,'l'),(580,82,605,82,'l')],
            '图 1：Kafka 日志模型与 Flink 消费',
            foot='分区数决定 Flink Source 的并行度上限'),
        ('分区内有序、位点可重放、事务支持一致性',
         ['要全局有序就得单分区，吞吐与有序必须权衡。',
          '位点纳入 Flink Checkpoint 是端到端一致性的关键。',
          '保留时长决定 Kappa 架构能否回放足够长的历史。'],
         ('消费组不是广播', '同一消费组内分区被独占；多个组才会各自收到全量消息。')),
        [
            '把 Source 并行度设为远大于分区数，实例空闲。',
            '使用 acks=1 却声称不丢数据。',
            'retention 设得极短，作业失败后无法回放修复。',
        ],
        [
            ('Kafka 为什么分区内有序、分区间无序？', '每个分区是独立 append-only 日志，保证分区内 offset 顺序；跨分区无全局顺序，需要全局有序只能单分区。'),
            ('Flink 如何做到消费 Kafka 的 Exactly-Once？', '把消费位点作为算子状态纳入 Checkpoint，配合幂等生产者与事务写入，实现端到端一致。'),
            ('分区数为什么重要？', '它决定最大消费并行度与吞吐上限，也影响 broker 元数据与文件句柄开销。'),
            ('retention.ms 与 Kappa 架构有什么关系？', '它决定消息可回放的历史窗口；要让流处理重算历史，分区必须保留足够长的时间。'),
        ],
        ('分区定并发，位点定语义，保留期定回放能力',
         '这三点构成 Kafka 在大数据栈中的核心设计约束。'))

    write(
        'storage/columnar', '进阶', ['Parquet', 'ORC', '列式存储', '谓词下推'],
        '列式存储格式：Parquet 与 ORC 的原理、压缩与查询优化',
        '列式存储格式：Parquet 与 ORC',
        ['分析型查询只读少数列，列式存储把同列数据连续存放，大幅减少 IO。',
         'Parquet 与 ORC 都支持分区统计信息、谓词下推与谓词列裁剪。',
         '小文件与分区设计不当会抵消列式存储的优势。'],
        [
            ('## 一、为什么列式更快', '''
行式存储（如 CSV）读一列要扫描整行；列式存储（Parquet/ORC）按列连续存放：

- **列裁剪**：查询只涉及 3 列，只读这 3 列的数据。
- **压缩更高效**：同列数据类型相同、重复度高，字典编码与 RLE 效果好。
- **向量化**：列式布局便于 CPU 批量处理。

''' + FIG_COLUMNAR_LAYOUT + '''

三种收益叠加在一起才是列式的真正优势：**列裁剪省 IO**（不读的列不从磁盘出来）、**压缩省空间**（同列类型相同、重复度高，字典编码和 RLE 效果远好于混合类型的行）、**谓词下推省整块**（footer 里的 min/max 让不满足条件的整个 Row Group 被跳过）。

反过来看也能解释列式不适合什么：逐行的点查和频繁的单行更新，在列式上要拼装多个列块，反而比行式慢。'''),
            ('## 二、核心概念', '''
| 概念 | 说明 |
| --- | --- |
| Row Group / Stripe | 行的水平切分，是读写与并行的基本单位 |
| Column Chunk | Row Group 内某一列的数据块 |
| Page | 最小编码单位 |
| Footer | 元数据：schema、统计信息（min/max） |
| 谓词下推 | 用统计信息跳过不满足条件的 Row Group |'''),
            ('## 三、实践注意点', '''
- **小文件问题**：文件过小导致元数据膨胀与大量 IO；通过合并（compaction）控制文件大小（通常 128MB~1GB）。
- **分区设计**：按高价值过滤字段分区（如日期），避免分区过细（目录爆炸）或过粗（扫描量大）。
- **排序与 Z-Order**：按常用过滤列排序，提升谓词下推命中率。'''),
        ],
        fig([(20,60,180,44,'Parquet 文件','Row Group × N','b1'),(225,60,180,44,'列块','按列连续','b2'),(430,60,150,44,'统计信息','min/max','b3'),(605,60,135,44,'查询','列裁剪+下推','b5')],
            [(200,82,225,82,'l'),(405,82,430,82,'l'),(580,82,605,82,'l')],
            '图 1：从文件到列块再到谓词下推',
            foot='只读需要的列，并跳过不满足条件的行组'),
        ('列裁剪、压缩编码与谓词下推是列式存储的三板斧',
         ['分析查询天然只读少数列，列式存储减少的是无效 IO。',
          '统计信息越准确，越能跳过无关数据。',
          '小文件会吞噬列式存储的优势，compaction 必不可少。'],
         ('列式不适合高频单行更新', '更新一行要重写整个 row group，OLTP 场景请用行式存储。')),
        [
            '把大量小文件写入对象存储，查询时元数据开销巨大。',
            '按高基数字段（如 userId）分区，产生海量小目录。',
            '假设谓词下推一定生效，忽略统计信息缺失的情况。',
        ],
        [
            ('列式存储为什么适合分析查询？', '分析查询通常只读少数列，列式布局支持列裁剪、高效压缩与向量化处理，显著减少 IO。'),
            ('谓词下推依赖什么？', '依赖文件 footer 中保存的列统计信息（min/max 等），据此跳过不满足条件的 Row Group。'),
            ('什么是小文件问题？如何缓解？', '文件过小导致元数据膨胀与大量 IO；通过 compaction 合并到合理大小（如 128MB~1GB）。'),
            ('分区设计的关键原则是什么？', '按高价值过滤字段（如日期）分区，避免分区过细导致目录爆炸或过粗导致扫描量大。'),
        ],
        ('列裁剪看布局，下推看统计，性能看文件大小',
         '这三点决定列式存储能否真正发挥作用。'))

    write(
        'storage/lakehouse', '深入', ['Iceberg', 'Hudi', 'Delta Lake', 'ACID'],
        '数据湖表格式对比：Iceberg、Hudi、Delta Lake 的核心机制',
        '数据湖表格式：Iceberg、Hudi、Delta',
        ['湖表格式在对象存储之上提供 ACID、schema 演进与时间旅行，让数据湖具备表语义。',
         '三者都通过元数据层管理文件清单，避免昂贵且非原子的目录 rename。',
         'Iceberg 偏通用与引擎中立，Hudi 偏增量更新，Delta 与 Spark 生态绑定紧密。'],
        [
            ('## 一、为什么需要表格式', '''
直接在对象存储上放 Parquet 文件有三大问题：**无 ACID**（写入中途失败留下脏数据）、**无 schema 演进**（改字段困难）、**无快照隔离**（读写互相干扰）。

表格式通过「数据文件 + 元数据文件 + 提交协议」解决这些问题的同时，保留对象存储的低成本与弹性。

''' + FIG_SNAPSHOT_COMMIT + '''

核心机制只有一条：**提交 = 原子地换一次快照指针**。数据文件可以慢慢写、分批写，只要指针没切，读者看到的始终是上一个完整版本；指针一切，新版本整体生效。写到一半失败，指针没动，脏文件就是一堆没人引用的垃圾，清理掉即可。

旧快照默认保留，这同时带来两个能力：**回滚**（指针换回去）和**时间旅行**（直接读旧 snapshot）。代价是要定期做过期清理，否则元数据和孤儿文件会越积越多。'''),
            ('## 二、三者对比', '''
| 维度 | Iceberg | Hudi | Delta Lake |
| --- | --- | --- | --- |
| 元数据 | 分层 manifest + snapshot | timeline + commit 元数据 | transaction log（_delta_log） |
| 强项 | 引擎中立、分区演进、快照管理 | 增量更新、Upsert/Delete、近实时 | Spark 集成、批流统一 |
| 并发 | 乐观并发控制 | 乐观并发 + 锁 | 乐观并发控制 |
| 典型场景 | 多引擎共享湖 | CDC 更新频繁 | Spark 数仓 |'''),
            ('## 三、关键能力', '''
- **时间旅行**：按 snapshot 读取历史版本，支持回滚与审计。
- **Schema 演进**：加列、改列名不重写数据。
- **分区演进**：调整分区策略无需迁移历史数据（Iceberg 强项）。
- **ACID 提交**：原子切换 snapshot，读者不会看到半写状态。'''),
        ],
        fig([(20,60,170,44,'数据文件','Parquet/ORC','b1'),(215,60,170,44,'元数据层','manifest/log','b2'),(410,60,170,44,'提交协议','原子换快照','b3'),(605,60,135,44,'引擎','Flink/Spark','b5')],
            [(190,82,215,82,'l'),(385,82,410,82,'l'),(580,82,605,82,'l')],
            '图 1：湖表格式在数据文件与引擎之间的元数据层',
            foot='原子切换快照替代目录 rename'),
        ('元数据层 + 原子提交 + 快照 = 数据湖的表语义',
         ['三者差异在元数据组织与强项场景，本质都在解决对象存储上的表语义。',
          'Iceberg 的分区演进与引擎中立性突出；Hudi 擅长频繁 upsert；Delta 与 Spark 最紧密。',
          '时间旅行让数据可回滚，是数据质量治理的重要抓手。'],
         ('湖表格式不等于数据库', '它提供表级 ACID 与快照，但不提供行级事务与索引，也不要当 OLTP 用。')),
        [
            '把湖表当数据库做高频单行更新，性能与成本失控。',
            '直接操作底层文件绕过表格式元数据，破坏 ACID。',
            '忽略小文件 compaction，元数据膨胀拖慢查询。',
        ],
        [
            ('为什么数据湖需要表格式？', '对象存储缺乏 ACID、schema 演进与快照隔离；表格式用元数据层与提交协议补上这些表语义。'),
            ('Iceberg、Hudi、Delta 各自强项是什么？', 'Iceberg 引擎中立与分区演进；Hudi 增量更新与 upsert；Delta 与 Spark 生态深度集成。'),
            ('什么是时间旅行？有什么用？', '按快照读取历史版本数据，用于回滚、审计与问题复现。'),
            ('为什么湖表格式能规避对象存储 rename 问题？', '它通过原子切换元数据快照来提交变更，而不是对目录做 rename。'),
        ],
        ('先理解元数据层，再比较三者强项',
         '这能避免陷入 API 细节，抓住湖仓一体的本质。'))

    write(
        'storage/lakehouse-arch', '进阶', ['湖仓一体', '数据治理', '元数据', '架构'],
        '湖仓一体架构与治理：分层设计、元数据管理与数据质量',
        '湖仓一体架构与治理',
        ['湖仓一体 = 数据湖的开放低成本存储 + 数据仓库的治理与性能。',
         '核心是统一存储层（湖表）+ 多引擎访问 + 元数据与治理贯穿。',
         '架构成败常取决于治理（血缘、质量、权限），而不是引擎选型。'],
        [
            ('## 一、典型分层', '''
| 层 | 内容 | 特点 |
| --- | --- | --- |
| ODS | 原始数据（CDC、日志） | 保真、可回放 |
| DWD | 清洗后的明细 | 一致口径 |
| DWS | 轻度汇总 | 复用度高 |
| ADS | 应用数据集市 | 面向具体场景 |

与传统数仓不同，湖仓各层通常落在**统一的湖表存储**上，通过元数据管理而非物理搬迁区分层级。

''' + FIG_LAKEHOUSE_LAYERS + '''

分层还是那四层，变的是**层与层之间不再需要把数据搬一遍**。ODS 到 ADS 都在同一套湖表上，靠表和元数据区分，省掉了传统数仓里大量的导入导出作业。

这也是判断"是不是真的湖仓"的标准：同一张表能不能既被 Flink 实时写入、又被 Spark 离线重算和 Trino 查询。做不到，就还是实时一套、离线一套的 Lambda，只是换了个名字。'''),
            ('## 二、治理三件套', '''
- **元数据与血缘**：字段级血缘让变更影响可评估，表结构可发现。
- **数据质量**：空值率、唯一性、波动检测；在进入下游前拦截脏数据。
- **权限与合规**：列级权限、脱敏、审计日志，满足监管要求。'''),
            ('## 三、实时与离线融合', '''
湖表格式让 Flink 实时写入与 Spark 离线修正落到同一张表：

- 实时链路写入 ODS/DWD，分钟级可见。
- 离线任务做全量校正与重算，写入同一表的不同 snapshot。
- 对外通过统一查询引擎（Trino/Spark）提供一致口径。

> [!TIP] 避免新 Lambda
> 湖仓的目标是让实时与离线共享存储与口径，而不是两套存储两套表。判断标准：同一张表能否同时被实时写与离线读。'''),
        ],
        fig([(20,60,150,44,'ODS','原始/可回放','b1'),(195,60,150,44,'DWD','清洗明细','b2'),(370,60,150,44,'DWS','汇总复用','b3'),(545,60,195,44,'ADS','应用场景','b5')],
            [(170,82,195,82,'l'),(345,82,370,82,'l'),(520,82,545,82,'l')],
            '图 1：湖仓分层，各层共享统一湖表存储',
            foot='治理（血缘/质量/权限）横切所有层'),
        ('统一存储 + 多引擎 + 强治理是湖仓一体的三要素',
         ['分层是逻辑组织，物理上共享湖表存储避免数据重复。',
          '治理决定平台能否长期可维护，不是附加选项。',
          '实时与离线写同一张表，才能真正避免新 Lambda。'],
         ('湖仓不是把数据湖改名', '没有表格式、元数据与治理支撑，只是把文件堆在对象存储上。')),
        [
            '实时与离线各建一套表，形成新的 Lambda 架构。',
            '缺少血缘，上游字段变更导致下游大面积事故。',
            '忽略权限与脱敏，数据开放带来合规风险。',
        ],
        [
            ('湖仓一体的核心特征是什么？', '统一湖表存储、多引擎访问、治理横切各层；兼具数据湖的开放性与数仓的治理能力。'),
            ('为什么说治理决定架构成败？', '缺乏血缘、质量与权限，数据会变成不可信的沼泽，平台无法规模化与合规使用。'),
            ('如何避免「新 Lambda」？', '让实时与离线写入同一张湖表、共享口径与存储，而不是两套链路两套表。'),
            ('湖仓分层为什么是逻辑分层？', '各层通过元数据与表组织区分，物理上共享统一存储，避免数据搬迁与重复。'),
        ],
        ('先建统一存储与治理，再谈实时离线融合',
         '这是湖仓落地的正确顺序，反过来容易造出更复杂的新 Lambda。'))

if __name__ == '__main__':
    gen()
    print('gen_storage done')
