---
level: 深入
tags: [实时数仓, 分层, Lambda, 湖仓]
summary: 实时数仓分层架构设计：ODS/DWD/DWS/ADS 与实时离线融合
---

# 实时数仓分层架构设计

> [!ABSTRACT] 一句话版本
> - 实时数仓把传统数仓分层搬到流式链路：ODS 接 CDC、DWD 清洗关联、DWS 汇总、ADS 服务。
> - 分层价值是口径复用与解耦，不是为了多建几张表。
> - 实时与离线应共享存储与口径，避免新 Lambda。

## 一、分层设计

| 层 | 实时做法 | 关键点 |
| --- | --- | --- |
| ODS | CDC/日志接入湖表 | 保真、可回放 |
| DWD | Flink 清洗、维度关联 | 统一口径、维表管理 |
| DWS | 窗口聚合、轻量汇总 | 可复用指标 |
| ADS | 写入 OLAP/缓存 | 面向查询 SLA |

> [!TIP] 维表关联的两种做法
> 小维表广播或缓存查询；大维表走 temporal join 或异步 IO + 缓存，避免每条记录查库。

<figure class="fig">
<svg viewBox="0 0 760 250" class="dg" role="img" aria-label="图 2：小维表广播与大维表异步查询加缓存两种关联方式">
<text class="th" x="380" y="30" text-anchor="middle">维表关联：小表广播，大表异步查 + 缓存</text>
<rect class="bg" x="40" y="56" width="330" height="130" rx="10"/>
<text class="th" x="205" y="76" text-anchor="middle">小维表（万级以内）</text>
<rect class="b1" x="60" y="92" width="130" height="34" rx="7"/>
<text class="ts" x="125" y="109" text-anchor="middle" dominant-baseline="middle">主流</text>
<line class="la" x1="190" y1="109" x2="230" y2="109" marker-end="url(#arr-a)"/>
<rect class="b2" x="230" y="92" width="120" height="34" rx="7"/>
<text class="ts" x="290" y="109" text-anchor="middle" dominant-baseline="middle">本地副本</text>
<text class="ts" x="205" y="146" text-anchor="middle">广播到每个子任务，内存里 join</text>
<text class="ta" x="205" y="170" text-anchor="middle">零网络开销</text>
<rect class="bg" x="390" y="56" width="330" height="130" rx="10"/>
<text class="th" x="555" y="76" text-anchor="middle">大维表（千万级）</text>
<rect class="b1" x="410" y="92" width="110" height="34" rx="7"/>
<text class="ts" x="465" y="109" text-anchor="middle" dominant-baseline="middle">主流</text>
<line class="la" x1="520" y1="109" x2="550" y2="109" marker-end="url(#arr-a)"/>
<rect class="b4" x="550" y="92" width="70" height="34" rx="7"/>
<text class="ts" x="585" y="109" text-anchor="middle" dominant-baseline="middle">缓存</text>
<line class="la" x1="620" y1="109" x2="650" y2="109" marker-end="url(#arr-a)"/>
<rect class="b5" x="650" y="92" width="60" height="34" rx="7"/>
<text class="ts" x="680" y="109" text-anchor="middle" dominant-baseline="middle">DB</text>
<text class="ts" x="555" y="146" text-anchor="middle">异步 IO 查库，结果进缓存</text>
<text class="ta" x="555" y="170" text-anchor="middle">别用同步查，会卡住算子</text>
<rect class="bg" x="40" y="196" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="214" text-anchor="middle" dominant-baseline="middle">同步查库是实时数仓最常见的性能杀手：每条记录一次 RTT</text>
<text class="ts" x="380" y="234" text-anchor="middle" dominant-baseline="middle">维表有变更时还要考虑时效：temporal join 能按版本关联历史快照</text>
</svg>
<figcaption>图 2：维表多大，决定了它该被搬过来还是被查过去</figcaption>
</figure>

**维表多大，决定了它该被搬过来还是被查过去。** 万级以内的小表直接广播，每个子任务持有一份副本，关联就是一次内存查找；千万级的大表搬不动，只能异步查库并加缓存。

这里最常见的性能杀手是**同步查库**：每条记录一次 RTT，哪怕只有 2ms，百万 QPS 下也直接把算子卡死。必须用 Async I/O，让多个请求并发在途。

另外维表会变。需要"关联当时那一版维度"时，要用 **temporal join** 按事件时间匹配维表版本，而不是关联维表的最新值——后者会让历史数据的重算结果和当初不一致。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：实时数仓分层与数据流向">
<rect class="b1" x="20" y="60" width="150" height="44" rx="9"/>
<rect class="b2" x="195" y="60" width="150" height="44" rx="9"/>
<rect class="b3" x="370" y="60" width="150" height="44" rx="9"/>
<rect class="b5" x="545" y="60" width="195" height="44" rx="9"/>
<line class="l" x1="170" y1="82" x2="195" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="345" y1="82" x2="370" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="520" y1="82" x2="545" y2="82" marker-end="url(#arr)"/>
<text class="ts" x="95" y="73" text-anchor="middle" dominant-baseline="middle">ODS</text>
<text class="ts" x="95" y="92" text-anchor="middle" dominant-baseline="middle">CDC 保真</text>
<text class="ts" x="270" y="73" text-anchor="middle" dominant-baseline="middle">DWD</text>
<text class="ts" x="270" y="92" text-anchor="middle" dominant-baseline="middle">清洗关联</text>
<text class="ts" x="445" y="73" text-anchor="middle" dominant-baseline="middle">DWS</text>
<text class="ts" x="445" y="92" text-anchor="middle" dominant-baseline="middle">窗口汇总</text>
<text class="ts" x="642" y="73" text-anchor="middle" dominant-baseline="middle">ADS</text>
<text class="ts" x="642" y="92" text-anchor="middle" dominant-baseline="middle">OLAP 服务</text>
<rect class="bg" x="20" y="178" width="720" height="24" rx="7"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">各层共享湖表存储，实时与离线统一口径</text>
</svg>
<figcaption>图 1：实时数仓分层与数据流向</figcaption>
</figure>

## 二、实时与离线融合

- 实时链路持续写湖表 DWD/DWS，分钟级可见。
- 离线任务按天重算同一张表，修正实时口径偏差。
- 下游查询统一走湖表或同步到 OLAP，口径由分层定义统一维护。

关键判断：**实时与离线是否读写同一张表**，若是，则避免了传统 Lambda 的双份口径问题。

## 三、常见设计陷阱

- 每层都新建 Kafka Topic + 表，链路冗长、延迟叠加。
- DWD 做过多业务聚合，失去明细复用价值。
- ADS 直接读 DWD 大表，查询性能失控。

## 例子：先定层职责，再定存储，最后定实时离线关系

这是从零设计实时数仓的正确顺序。

## 深化：分层为了口径复用，融合靠共享存储与表

- 先定义每层的职责边界，再决定表与链路。
- 实时与离线写同一张表是避免新 Lambda 的判断标准。
- 维表关联方式取决于维表大小与更新频率。

> [!TIP] 层多不等于架构好
> 链路过长会叠加延迟与故障点，够用即可。

## 常见坑

1. 每层都建 Kafka Topic，链路冗长难以排查。
2. DWD 层塞进大量聚合，失去明细复用能力。
3. ADS 直接查大明细表，查询性能无法满足 SLA。

## 自测题

> [!QUESTION] 实时数仓分层的核心价值是什么？
> 统一口径、复用中间结果、解耦各层职责，而不是单纯多建表。

> [!QUESTION] 如何避免新 Lambda 架构？
> 让实时与离线写入同一张湖表、共享口径与存储，由分层定义统一语义。

> [!QUESTION] 维表关联有哪些做法？
> 小维表广播或缓存；大维表用 temporal join 或异步 IO + 缓存，避免逐条查库。

> [!QUESTION] 实时数仓常见的链路设计陷阱是什么？
> 每层都建 Topic 导致链路冗长、延迟叠加；DWD 做过多聚合失去明细复用价值。
