---
level: 基础
tags: [平台架构, 分层, 数据链路]
summary: 大数据平台的分层架构：采集、存储、计算、服务与治理五层如何协作
---

# 大数据平台的分层架构

> [!ABSTRACT] 一句话版本
> - 把大数据平台按职责分层，能快速定位「某个问题属于哪一层」，避免所有问题都往计算引擎上找。
> - 每层都有明确的输入输出约定；层与层之间用 schema 与协议解耦。
> - 治理贯穿所有层：元数据、权限、质量、血缘是平台长期可维护的关键。

## 一、五层职责划分

| 层 | 职责 | 常见组件 | 关键约定 |
| --- | --- | --- | --- |
| 采集层 | 把源系统数据接入平台 | Kafka、Debezium、Flume | 数据不丢、可重放 |
| 存储层 | 可靠、廉价地保存数据 | HDFS、S3、Iceberg | Schema 演进、分区设计 |
| 计算层 | 转换、聚合、关联数据 | Flink、Spark、Trino | 一致性语义、资源管理 |
| 服务层 | 把结果提供给上层应用 | ClickHouse、Redis、API | 延迟与并发 SLA |
| 治理层 | 元数据、权限、质量、血缘 | Hive Metastore、Ranger、Atlas | 可发现、可审计 |

> [!TIP] 分层不是摆设
> 当「实时大屏数字不对」时，先按层排查：采集是否丢数据 → 存储是否读到正确分区 → 计算逻辑是否一致 → 服务层是否缓存旧值。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：五层平台架构，治理横切所有层">
<text class="ts" x="380" y="24" text-anchor="middle">数据流从左到右，治理贯穿全程</text>
<rect class="b1" x="20" y="55" width="130" height="40" rx="9"/>
<rect class="b2" x="175" y="55" width="130" height="40" rx="9"/>
<rect class="b3" x="330" y="55" width="130" height="40" rx="9"/>
<rect class="b5" x="485" y="55" width="130" height="40" rx="9"/>
<rect class="b1" x="640" y="55" width="100" height="40" rx="9"/>
<line class="l" x1="150" y1="75" x2="175" y2="75" marker-end="url(#arr)"/>
<line class="l" x1="305" y1="75" x2="330" y2="75" marker-end="url(#arr)"/>
<line class="l" x1="460" y1="75" x2="485" y2="75" marker-end="url(#arr)"/>
<text class="ts" x="85" y="66" text-anchor="middle" dominant-baseline="middle">采集层</text>
<text class="ts" x="85" y="85" text-anchor="middle" dominant-baseline="middle">Kafka / CDC</text>
<text class="ts" x="240" y="66" text-anchor="middle" dominant-baseline="middle">存储层</text>
<text class="ts" x="240" y="85" text-anchor="middle" dominant-baseline="middle">Lake / HDFS</text>
<text class="ts" x="395" y="66" text-anchor="middle" dominant-baseline="middle">计算层</text>
<text class="ts" x="395" y="85" text-anchor="middle" dominant-baseline="middle">Flink / Spark</text>
<text class="ts" x="550" y="66" text-anchor="middle" dominant-baseline="middle">服务层</text>
<text class="ts" x="550" y="85" text-anchor="middle" dominant-baseline="middle">OLAP / API</text>
<text class="ts" x="690" y="66" text-anchor="middle" dominant-baseline="middle">治理</text>
<text class="ts" x="690" y="85" text-anchor="middle" dominant-baseline="middle">贯穿</text>
</svg>
<figcaption>图 1：五层平台架构，治理横切所有层</figcaption>
</figure>

## 二、数据流与控制流

平台里有两条流：**数据流**（真实业务数据在各层间流动）和**控制流**（调度指令、元数据、权限校验）。数据流追求吞吐与低延迟，控制流追求准确与可审计。把两者分开设计，是平台稳定性的基础。

典型实时链路：业务库 → CDC → Kafka → Flink 清洗关联 → 写入数据湖表 + ClickHouse → BI/告警。

典型离线链路：业务库 → 定时同步 → 数据湖 → Spark 批处理 → 汇总表 → 报表。

<figure class="fig">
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
</figure>

两条流的**方向和目标都不一样**：数据流横着走，追求吞吐和低延迟；控制流竖着管，追求准确和可审计。

分开设计的好处在故障时最明显：调度系统抖一下，不该直接变成数据延迟；元数据服务挂了，不该让正在跑的作业停下来。反过来，把血缘采集塞进数据链路的同步路径里，就是在用数据的 SLA 去担保治理的可用性。

## 三、为什么需要治理层

没有治理的平台会退化为「数据沼泽」：表没人知道含义、字段改了没人通知、出了错无法追溯来源。治理层提供：

- **元数据**：表结构、Owner、更新时间，让人能找到数据。
- **血缘**：一张报表由哪些上游表计算而来，改字段时能评估影响面。
- **质量**：空值率、唯一性、波动检测，在错误数据扩散前拦截。
- **权限**：谁能读哪些数据，满足合规要求。

## 例子：数据流与控制流分离，治理横切所有层

这是平台可维护性的关键设计原则，也是排查问题时的思考框架。

## 深化：先分层定位，再深入某一层

- 80% 的「数据不对」问题都能通过分层排查定位到具体某一层。
- 层间用 schema 与协议解耦，某层替换实现不应影响上下游。
- 治理层短期看不出业务价值，长期决定平台能否规模化。

> [!TIP] 平台不是组件堆叠
> 把组件按职责分层并定义层间契约，才能避免数据沼泽与重复建设。

## 常见坑

1. 别让服务层直接读计算层的中间状态，中间表应落到存储层，便于回放与审计。
2. 采集层必须考虑可重放性，否则下游计算出错时无法回溯修复。
3. 治理容易被当成「文档工作」而忽视，血缘和质量缺失会让后期改造成本极高。

## 自测题

> [!QUESTION] 大数据平台通常分哪几层？
> 采集、存储、计算、服务、治理五层；治理横切其余四层。

> [!QUESTION] 为什么说治理层长期很重要？
> 元数据、血缘、质量、权限让数据可发现、可追溯、可信任，缺乏治理的平台会退化为数据沼泽。

> [!QUESTION] 数据不对时如何按层排查？
> 依次检查采集是否丢数据、存储分区是否正确、计算逻辑是否一致、服务层是否缓存旧值。

> [!QUESTION] 层间为什么要定义契约？
> 用 schema 与协议解耦，替换某一层实现时不影响上下游，降低系统耦合与改造成本。
