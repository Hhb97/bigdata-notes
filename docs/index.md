<div class="hero">
<div class="eyebrow">BigData Notes · 大数据技术学习笔记</div>
<h1>从 Flink 出发，看懂大数据怎么跑起来</h1>
<p>以 Apache Flink 为主线，从技术全景、核心机制、状态容错，走到 Kafka、数据湖、Spark 与湖仓一体，再到部署运维与实战复盘。每篇配架构图、对比表、关键特性和自测题。</p>
<div class="hero-actions">
<a class="btn btn-primary" href="#/start/landscape">从技术全景开始</a>
<a class="btn btn-ghost" href="#/flinkcore/architecture">直接看 Flink 架构</a>
</div>
</div>

<div id="reviewBox"></div>
<div id="home-stats"></div>

## 学习地图

<figure class="fig">
<svg viewBox="0 0 760 250" class="dg" role="img" aria-label="大数据学习地图：全景、Flink 核心、状态容错、Flink 进阶、存储生态、计算引擎、平台运维、实战">
<a href="#/start/landscape"><rect class="b1" x="20" y="46" width="165" height="42" rx="9"/><text class="ts" x="102" y="67" text-anchor="middle" dominant-baseline="middle">① 技术全景</text></a>
<a href="#/flinkcore/architecture"><rect class="b2" x="205" y="46" width="165" height="42" rx="9"/><text class="ts" x="287" y="67" text-anchor="middle" dominant-baseline="middle">② Flink 核心</text></a>
<a href="#/flinkstate/checkpoint"><rect class="b3" x="390" y="46" width="165" height="42" rx="9"/><text class="ts" x="472" y="67" text-anchor="middle" dominant-baseline="middle">③ 状态与容错</text></a>
<a href="#/flinkadv/flink-sql"><rect class="b5" x="575" y="46" width="165" height="42" rx="9"/><text class="ts" x="657" y="67" text-anchor="middle" dominant-baseline="middle">④ Flink 进阶</text></a>
<line class="l" x1="185" y1="67" x2="205" y2="67" marker-end="url(#arr)"/>
<line class="l" x1="370" y1="67" x2="390" y2="67" marker-end="url(#arr)"/>
<line class="l" x1="555" y1="67" x2="575" y2="67" marker-end="url(#arr)"/>
<a href="#/storage/lakehouse"><rect class="b1" x="20" y="120" width="165" height="42" rx="9"/><text class="ts" x="102" y="141" text-anchor="middle" dominant-baseline="middle">⑤ 存储与数据湖</text></a>
<a href="#/compute/flink-vs-spark"><rect class="b2" x="205" y="120" width="165" height="42" rx="9"/><text class="ts" x="287" y="141" text-anchor="middle" dominant-baseline="middle">⑥ 计算引擎生态</text></a>
<a href="#/platform/scheduler"><rect class="b3" x="390" y="120" width="165" height="42" rx="9"/><text class="ts" x="472" y="141" text-anchor="middle" dominant-baseline="middle">⑦ 平台与运维</text></a>
<a href="#/practice/realtime-dw"><rect class="b5" x="575" y="120" width="165" height="42" rx="9"/><text class="ts" x="657" y="141" text-anchor="middle" dominant-baseline="middle">⑧ 实战与复盘</text></a>
<line class="la" x1="657" y1="88" x2="102" y2="120" marker-end="url(#arr-a)"/>
<rect class="bg" x="20" y="188" width="720" height="46" rx="10"/>
<text class="th" x="380" y="205" text-anchor="middle" dominant-baseline="middle">主线：延迟需求 → 时间语义 → 状态容错 → 存储与生态 → 落地运维</text>
<text class="ts" x="380" y="224" text-anchor="middle" dominant-baseline="middle">30 篇笔记 · 30 张图解 · 120 道自测题</text>
</svg>
<figcaption>图 1：八条分类线，以 Flink 为核心向外扩展到存储、生态与实战</figcaption>
</figure>

## 学习路线

| 目标 | 怎么读 |
| --- | --- |
| **建立版图** | [技术全景](#/start/landscape) → [批处理到流处理](#/start/batch-to-stream) → [平台分层](#/start/platform-layers) |
| **掌握 Flink 核心** | [架构](#/flinkcore/architecture) → [DataStream](#/flinkcore/datastream) → [时间与 Watermark](#/flinkcore/time-watermark) → [窗口](#/flinkcore/window) |
| **攻克一致性与容错** | [状态后端](#/flinkstate/state-backend) → [Checkpoint](#/flinkstate/checkpoint) → [Exactly-Once](#/flinkstate/exactly-once) → [Savepoint](#/flinkstate/savepoint) |
| **进阶能力** | [Flink SQL](#/flinkadv/flink-sql) → [CEP](#/flinkadv/cep) → [调优](#/flinkadv/tuning) → [Connector](#/flinkadv/connectors) |
| **理解存储生态** | [对象存储](#/storage/hdfs-object) → [Kafka](#/storage/kafka) → [列格式](#/storage/columnar) → [湖表格式](#/storage/lakehouse) → [湖仓一体](#/storage/lakehouse-arch) |
| **做选型与落地** | [Spark](#/compute/spark) → [Flink vs Spark](#/compute/flink-vs-spark) → [实时数仓](#/practice/realtime-dw) → [故障复盘](#/practice/troubleshooting) |

> [!TIP] 每章三问
> 这个组件解决什么问题？它和相邻组件怎么协作？它的代价和边界在哪？能回答这三点，就不只是记概念。

<div id="home-cats"></div>

## 阅读约定

- **核心要点**：先看一句话版本，再进入机制细节。
- **架构图解**：每张图讲清一条链路，配合对比表看差异。
- **例子 / 深化 / 进阶**：例子给做法，深化讲延伸，进阶讲边界与取舍。
- **自测题**：可标记掌握程度，按 1/3/7/14/30 天复习。
- 快捷键：<kbd>Ctrl</kbd> + <kbd>K</kbd> 或 <kbd>/</kbd> 打开搜索。
