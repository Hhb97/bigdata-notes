---
level: 进阶
tags: [湖仓一体, 数据治理, 元数据, 架构]
summary: 湖仓一体架构与治理：分层设计、元数据管理与数据质量
---

# 湖仓一体架构与治理

> [!ABSTRACT] 一句话版本
> - 湖仓一体 = 数据湖的开放低成本存储 + 数据仓库的治理与性能。
> - 核心是统一存储层（湖表）+ 多引擎访问 + 元数据与治理贯穿。
> - 架构成败常取决于治理（血缘、质量、权限），而不是引擎选型。

## 一、典型分层

| 层 | 内容 | 特点 |
| --- | --- | --- |
| ODS | 原始数据（CDC、日志） | 保真、可回放 |
| DWD | 清洗后的明细 | 一致口径 |
| DWS | 轻度汇总 | 复用度高 |
| ADS | 应用数据集市 | 面向具体场景 |

与传统数仓不同，湖仓各层通常落在**统一的湖表存储**上，通过元数据管理而非物理搬迁区分层级。

<figure class="fig">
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
</figure>

分层还是那四层，变的是**层与层之间不再需要把数据搬一遍**。ODS 到 ADS 都在同一套湖表上，靠表和元数据区分，省掉了传统数仓里大量的导入导出作业。

这也是判断"是不是真的湖仓"的标准：同一张表能不能既被 Flink 实时写入、又被 Spark 离线重算和 Trino 查询。做不到，就还是实时一套、离线一套的 Lambda，只是换了个名字。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：湖仓分层，各层共享统一湖表存储">
<rect class="b1" x="20" y="60" width="150" height="44" rx="9"/>
<rect class="b2" x="195" y="60" width="150" height="44" rx="9"/>
<rect class="b3" x="370" y="60" width="150" height="44" rx="9"/>
<rect class="b5" x="545" y="60" width="195" height="44" rx="9"/>
<line class="l" x1="170" y1="82" x2="195" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="345" y1="82" x2="370" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="520" y1="82" x2="545" y2="82" marker-end="url(#arr)"/>
<text class="ts" x="95" y="73" text-anchor="middle" dominant-baseline="middle">ODS</text>
<text class="ts" x="95" y="92" text-anchor="middle" dominant-baseline="middle">原始/可回放</text>
<text class="ts" x="270" y="73" text-anchor="middle" dominant-baseline="middle">DWD</text>
<text class="ts" x="270" y="92" text-anchor="middle" dominant-baseline="middle">清洗明细</text>
<text class="ts" x="445" y="73" text-anchor="middle" dominant-baseline="middle">DWS</text>
<text class="ts" x="445" y="92" text-anchor="middle" dominant-baseline="middle">汇总复用</text>
<text class="ts" x="642" y="73" text-anchor="middle" dominant-baseline="middle">ADS</text>
<text class="ts" x="642" y="92" text-anchor="middle" dominant-baseline="middle">应用场景</text>
<rect class="bg" x="20" y="178" width="720" height="24" rx="7"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">治理（血缘/质量/权限）横切所有层</text>
</svg>
<figcaption>图 1：湖仓分层，各层共享统一湖表存储</figcaption>
</figure>

## 二、治理三件套

- **元数据与血缘**：字段级血缘让变更影响可评估，表结构可发现。
- **数据质量**：空值率、唯一性、波动检测；在进入下游前拦截脏数据。
- **权限与合规**：列级权限、脱敏、审计日志，满足监管要求。

## 三、实时与离线融合

湖表格式让 Flink 实时写入与 Spark 离线修正落到同一张表：

- 实时链路写入 ODS/DWD，分钟级可见。
- 离线任务做全量校正与重算，写入同一表的不同 snapshot。
- 对外通过统一查询引擎（Trino/Spark）提供一致口径。

> [!TIP] 避免新 Lambda
> 湖仓的目标是让实时与离线共享存储与口径，而不是两套存储两套表。判断标准：同一张表能否同时被实时写与离线读。

## 例子：先建统一存储与治理，再谈实时离线融合

这是湖仓落地的正确顺序，反过来容易造出更复杂的新 Lambda。

## 深化：统一存储 + 多引擎 + 强治理是湖仓一体的三要素

- 分层是逻辑组织，物理上共享湖表存储避免数据重复。
- 治理决定平台能否长期可维护，不是附加选项。
- 实时与离线写同一张表，才能真正避免新 Lambda。

> [!TIP] 湖仓不是把数据湖改名
> 没有表格式、元数据与治理支撑，只是把文件堆在对象存储上。

## 常见坑

1. 实时与离线各建一套表，形成新的 Lambda 架构。
2. 缺少血缘，上游字段变更导致下游大面积事故。
3. 忽略权限与脱敏，数据开放带来合规风险。

## 自测题

> [!QUESTION] 湖仓一体的核心特征是什么？
> 统一湖表存储、多引擎访问、治理横切各层；兼具数据湖的开放性与数仓的治理能力。

> [!QUESTION] 为什么说治理决定架构成败？
> 缺乏血缘、质量与权限，数据会变成不可信的沼泽，平台无法规模化与合规使用。

> [!QUESTION] 如何避免「新 Lambda」？
> 让实时与离线写入同一张湖表、共享口径与存储，而不是两套链路两套表。

> [!QUESTION] 湖仓分层为什么是逻辑分层？
> 各层通过元数据与表组织区分，物理上共享统一存储，避免数据搬迁与重复。
