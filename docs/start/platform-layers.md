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

「实时大屏的 GMV 比离线报表少了 3%」——按层排查，每层只问一个**能被验证**的问题：

| 层 | 问什么 | 怎么验 | 这次的结果 |
| --- | --- | --- | --- |
| 采集 | 源头少没少 | 比对 binlog 条数与 Kafka topic 的消息数 | 一致，排除 |
| 存储 | 读的是不是该读的那一段 | 查消费位点落在哪个时间区间 | 一致，排除 |
| 计算 | 逻辑和离线是不是一套 | diff 两边的过滤条件 | **实时漏了「补单」这一类订单** |
| 服务 | 查到的是不是最新值 | 直接查 ClickHouse 原始表与大屏对比 | 一致，排除 |

四层里有三层十分钟就能排除，剩下的那一层才值得花时间。**分层排查省的不是找到答案的时间，是不必同时怀疑四件事的精力。**

反过来，不分层的排查长这样：「会不会是 Kafka 丢了？会不会是 Flink 状态不对？会不会是 ClickHouse 缓存？」——三个假设互相纠缠，查哪个都查不干净，最后往往靠重启碰运气。

## 深化：先分层定位，再深入某一层

- 80% 的「数据不对」问题都能通过分层排查定位到具体某一层。
- 层间用 schema 与协议解耦，某层替换实现不应影响上下游。
- 治理层短期看不出业务价值，长期决定平台能否规模化。

> [!TIP] 平台不是组件堆叠
> 把组件按职责分层并定义层间契约，才能避免数据沼泽与重复建设。

## 进阶：层间契约具体长什么样

「层间用 schema 与协议解耦」听起来很抽象，落到实处就是四个边界上各有一张可以写进文档的约定表：

<figure class="fig">
<svg viewBox="0 0 760 260" class="dg" role="img" aria-label="图 3：平台四个层间边界上各自的契约内容">
<text class="th" x="380" y="28" text-anchor="middle">四个边界，四张可以写进文档的约定表</text>
<rect class="b1" x="20" y="56" width="120" height="40" rx="8"/>
<text class="ts" x="80" y="76" text-anchor="middle" dominant-baseline="middle">源系统</text>
<rect class="b2" x="170" y="56" width="120" height="40" rx="8"/>
<text class="ts" x="230" y="76" text-anchor="middle" dominant-baseline="middle">采集层</text>
<rect class="b3" x="320" y="56" width="120" height="40" rx="8"/>
<text class="ts" x="380" y="76" text-anchor="middle" dominant-baseline="middle">存储层</text>
<rect class="b4" x="470" y="56" width="120" height="40" rx="8"/>
<text class="ts" x="530" y="76" text-anchor="middle" dominant-baseline="middle">计算层</text>
<rect class="b5" x="620" y="56" width="120" height="40" rx="8"/>
<text class="ts" x="680" y="76" text-anchor="middle" dominant-baseline="middle">服务层</text>
<line class="l" x1="140" y1="76" x2="170" y2="76" marker-end="url(#arr)"/>
<line class="l" x1="290" y1="76" x2="320" y2="76" marker-end="url(#arr)"/>
<line class="l" x1="440" y1="76" x2="470" y2="76" marker-end="url(#arr)"/>
<line class="l" x1="590" y1="76" x2="620" y2="76" marker-end="url(#arr)"/>
<line class="ld" x1="155" y1="96" x2="104" y2="112"/>
<line class="ld" x1="305" y1="96" x2="288" y2="112"/>
<line class="ld" x1="455" y1="96" x2="472" y2="112"/>
<line class="ld" x1="605" y1="96" x2="656" y2="112"/>
<rect class="bg" x="18" y="112" width="172" height="86" rx="9"/>
<text class="th" x="104" y="132" text-anchor="middle">源到采集</text>
<text class="ts" x="104" y="154" text-anchor="middle" dominant-baseline="middle">变更语义：增删改</text>
<text class="ts" x="104" y="172" text-anchor="middle" dominant-baseline="middle">主键与前后镜像</text>
<text class="ts" x="104" y="190" text-anchor="middle" dominant-baseline="middle">不丢、可重放</text>
<rect class="bg" x="202" y="112" width="172" height="86" rx="9"/>
<text class="th" x="288" y="132" text-anchor="middle">采集到存储</text>
<text class="ts" x="288" y="154" text-anchor="middle" dominant-baseline="middle">topic 与分区键</text>
<text class="ts" x="288" y="172" text-anchor="middle" dominant-baseline="middle">schema 版本</text>
<text class="ts" x="288" y="190" text-anchor="middle" dominant-baseline="middle">保留期与位点</text>
<rect class="bg" x="386" y="112" width="172" height="86" rx="9"/>
<text class="th" x="472" y="132" text-anchor="middle">存储到计算</text>
<text class="ts" x="472" y="154" text-anchor="middle" dominant-baseline="middle">表格式与分区</text>
<text class="ts" x="472" y="172" text-anchor="middle" dominant-baseline="middle">快照与时间旅行</text>
<text class="ts" x="472" y="190" text-anchor="middle" dominant-baseline="middle">读取并发上限</text>
<rect class="bg" x="570" y="112" width="172" height="86" rx="9"/>
<text class="th" x="656" y="132" text-anchor="middle">计算到服务</text>
<text class="ts" x="656" y="154" text-anchor="middle" dominant-baseline="middle">结果表结构</text>
<text class="ts" x="656" y="172" text-anchor="middle" dominant-baseline="middle">更新语义：upsert</text>
<text class="ts" x="656" y="190" text-anchor="middle" dominant-baseline="middle">延迟与并发 SLA</text>
<rect class="bg" x="40" y="210" width="680" height="44" rx="9"/>
<text class="ts" x="380" y="228" text-anchor="middle" dominant-baseline="middle">检验一个边界有没有真契约：上游能不能不通知下游就换实现</text>
<text class="ts" x="380" y="248" text-anchor="middle" dominant-baseline="middle">答案是「不能」的地方，那里只有耦合，没有分层</text>
</svg>
<figcaption>图 3：契约不是文档里的客套话，是「能不能替换」的硬指标</figcaption>
</figure>

契约的价值要到**替换**的时候才体现出来。采集层从 Flume 换成 Debezium，只要出来的消息仍然是同样的 schema、同样的分区键、同样的可重放保证，下游一行代码都不用改；反过来，如果下游代码里写死了「第 3 个字段是订单号，因为 Flume 就是这么排的」，那这不是分层，只是把代码放在了不同的目录里。

判断一个边界有没有真契约，有个很简单的检验：**上游能不能在不通知下游的前提下换实现？** 答案是「不能」的地方，那里就没有契约，只有耦合。

这也解释了为什么治理层要横切而不是叠在最上面：元数据和血缘描述的正是这些边界本身，它们如果只挂在某一层，另外几层的契约就没人记录了。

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
