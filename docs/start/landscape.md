---
level: 基础
tags: [大数据, 学习路线, 生态]
summary: 大数据技术全景：数据从产生到价值输出的链路，主流引擎分工与学习路线
---

# 大数据技术全景与学习路线

> [!ABSTRACT] 一句话版本
> - 大数据不是一个框架，而是一条从采集、存储、计算到服务的数据链路；理解分工比记住 API 更重要。
> - 流批一体是当前主线：Flink 管实时、Spark 管离线与迭代、Kafka 管日志、数据湖管统一存储。
> - 学习顺序建议：先建版图，再攻一门引擎（Flink），最后补存储与平台。

## 一、大数据解决什么问题

单机处理不了的数据有两类特征：**量大**（超出单机内存/磁盘）和**持续产生**（数据像水流一样不断到来）。前者靠分布式并行计算，后者靠流式处理。大数据技术栈的所有组件，都是围绕「把数据切开并行处理」和「在数据不断到来时持续计算」这两件事展开。

典型链路：**采集**（Kafka / Flume / CDC）→ **存储**（HDFS / 对象存储 / 数据湖表）→ **计算**（Flink / Spark / Hive / Trino）→ **服务**（OLAP / 应用 / 推荐）。每一层都有多种选择，理解它们各自解决哪一段，是建立版图的第一步。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：大数据链路的四段，每段都有多种技术可选">
<text class="ts" x="380" y="24" text-anchor="middle">从数据产生到价值输出</text>
<rect class="b1" x="20" y="60" width="140" height="44" rx="9"/>
<rect class="b2" x="185" y="60" width="140" height="44" rx="9"/>
<rect class="b3" x="350" y="60" width="140" height="44" rx="9"/>
<rect class="b5" x="515" y="60" width="140" height="44" rx="9"/>
<line class="l" x1="160" y1="82" x2="185" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="325" y1="82" x2="350" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="490" y1="82" x2="515" y2="82" marker-end="url(#arr)"/>
<text class="ts" x="90" y="73" text-anchor="middle" dominant-baseline="middle">采集</text>
<text class="ts" x="90" y="92" text-anchor="middle" dominant-baseline="middle">Kafka / CDC</text>
<text class="ts" x="255" y="73" text-anchor="middle" dominant-baseline="middle">存储</text>
<text class="ts" x="255" y="92" text-anchor="middle" dominant-baseline="middle">HDFS / 湖表</text>
<text class="ts" x="420" y="73" text-anchor="middle" dominant-baseline="middle">计算</text>
<text class="ts" x="420" y="92" text-anchor="middle" dominant-baseline="middle">Flink / Spark</text>
<text class="ts" x="585" y="73" text-anchor="middle" dominant-baseline="middle">服务</text>
<text class="ts" x="585" y="92" text-anchor="middle" dominant-baseline="middle">OLAP / 应用</text>
</svg>
<figcaption>图 1：大数据链路的四段，每段都有多种技术可选</figcaption>
</figure>

## 二、主流技术分工版图

| 层次 | 代表技术 | 解决什么 | 典型场景 |
| --- | --- | --- | --- |
| 消息与采集 | Kafka、Pulsar、Debezium | 削峰、解耦、变更捕获 | 日志汇聚、CDC 入湖 |
| 存储底座 | HDFS、S3/OSS、数据湖表 | 廉价可靠地存海量数据 | 明细存档、历史回放 |
| 流式计算 | Flink、Spark Streaming | 低延迟持续计算 | 实时大屏、风控告警 |
| 离线计算 | Spark、Hive、Trino | 高吞吐批处理与交互查询 | 报表、特征工程、即席查询 |
| 调度与治理 | YARN、K8s、Airflow、DolphinScheduler | 资源分配与任务编排 | 集群管理、依赖调度 |

> [!TIP] 一条判断线索
> 问一个问题：这份数据「多久要出结果」？秒级/毫秒级 → 流式；分钟到小时 → 批处理；不确定、要反复查 → 存到数据湖用交互引擎查。

<figure class="fig">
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
</figure>

这一句话能定掉大半的技术选型，因为**延迟要求决定的是计算模型，而不只是组件**。模型选错了，后面怎么调优都追不回来：微批再怎么压批间隔也到不了毫秒级，流式作业再怎么扩容也跑不过批处理的吞吐性价比。

所以顺序是先定延迟目标，再挑组件；反过来「先选了 Flink 再想用它跑报表」，往往会很别扭。

## 三、学习路线与阅读方法

1. **先全景**：知道每一层有哪些角色、彼此怎么协作（本页）。
2. **再主线**：以 Flink 为主引擎，理解架构 → 时间/窗口 → 状态/容错 → SQL（本笔记第二大板块）。
3. **补存储**：Kafka 与数据湖是 Flink 上下游最常打交道的组件。
4. **最后平台**：部署、调度、监控决定系统能不能稳定跑。
5. **做项目**：实时数仓是检验综合能力的试金石。

## 例子：数据从哪来、多久出结果、错了会怎样

这三个问题决定了延迟架构、一致性方案与存储选型，是所有大数据设计的起点。

## 深化：把「SELECT 结果」变成「持续更新的结果」

- 流处理不是批处理的加速版：它把无界数据看成不断追加的表，输出也是不断更新的表。
- 批是流的特例（有界流），流是批的一般化——这是 Flink 设计哲学的起点。
- 技术选型先看延迟需求与一致性要求，再看团队栈与运维能力。

> [!TIP] 别一上来就学 API
> 先问清楚：数据从哪来、要多久出结果、错了会怎样。这三个问题的答案决定技术栈。

## 常见坑

1. 把 Kafka 当成流处理系统的「内存」，只存短周期数据，长期历史必须落存储。
2. Flink 与 Spark 不是替代关系：实时与离线常共存，用同一套湖表存储形成 lambda 的现代化版本。
3. 数据湖表格式（Iceberg 等）解决的是「存储层的表语义」，不是计算引擎，别混为一谈。

## 自测题

> [!QUESTION] 什么是流批一体？它的价值是什么？
> 把无界流与有界批用同一套引擎和 API 处理，避免维护两套代码与两套语义。价值是一致的结果口径与更低的运维成本。

> [!QUESTION] 大数据链路分哪几层？各举一个代表技术。
> 采集（Kafka/CDC）、存储（HDFS/对象存储/湖表）、计算（Flink/Spark/Trino）、服务与治理（OLAP/调度平台）。

> [!QUESTION] 技术选型时第一步应该问什么？
> 问延迟需求（秒级还是小时级）、一致性要求（是否允许重复/丢失）、团队与运维能力，而不是先挑框架。

> [!QUESTION] 为什么说数据湖表格式不是计算引擎？
> Iceberg/Hudi/Delta 提供的是表元数据、ACID、时间旅行等存储层语义；真正的计算仍由 Flink/Spark/Trino 完成。
