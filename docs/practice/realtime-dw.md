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
<svg viewBox="0 0 760 250" class="dg" role="img" aria-label="图 1：小维表广播与大维表异步查询加缓存两种关联方式">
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
<figcaption>图 1：维表多大，决定了它该被搬过来还是被查过去</figcaption>
</figure>

**维表多大，决定了它该被搬过来还是被查过去。** 万级以内的小表直接广播，每个子任务持有一份副本，关联就是一次内存查找；千万级的大表搬不动，只能异步查库并加缓存。

这里最常见的性能杀手是**同步查库**：每条记录一次 RTT，哪怕只有 2ms，百万 QPS 下也直接把算子卡死。必须用 Async I/O，让多个请求并发在途。

另外维表会变。需要"关联当时那一版维度"时，要用 **temporal join** 按事件时间匹配维表版本，而不是关联维表的最新值——后者会让历史数据的重算结果和当初不一致。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 2：实时数仓分层与数据流向">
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
<figcaption>图 2：实时数仓分层与数据流向</figcaption>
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

四层各自的 SLA 和读者，定清楚了才谈得上「分层」：

| 层 | 延迟 SLA | 存储 | 谁能读 |
| --- | --- | --- | --- |
| ODS | 1 分钟 | Iceberg，upsert 写入 | **只有下游作业**，不对人开放 |
| DWD | 2 分钟 | Iceberg，按天分区 | 分析师、下游作业 |
| DWS | 5 分钟 | Iceberg 汇总表 | BI、报表 |
| ADS | 10 秒 | ClickHouse | 应用、大屏 |

最容易被破坏的是第三列。典型反例：大屏嫌 DWD 慢，直接读 ODS 自己算 GMV。短期看很聪明——少一跳，快一分钟。代价有三个：

1. **口径分叉。** DWD 里有退款过滤、测试账号过滤、币种换算，大屏自己算的那份没有。于是大屏和报表又对不上，还是那个老问题。
2. **ODS 被锁死。** ODS 本来是贴源的，源库加字段、改类型就该跟着变。现在有大屏直接依赖它，每次改都要先问一句「会不会影响大屏」。
3. **没人知道有这条依赖。** 血缘里看不到，等到真要改 ODS 的那天才发现。

所以顺序是：**先定每层的职责和读者（谁能读、谁不能读），再定存储，最后才定实时和离线怎么融合**。第一步是契约，后两步只是实现——契约没定就去选存储，选出来的一定是错的。

## 深化：分层为了口径复用，融合靠共享存储与表

- 先定义每层的职责边界，再决定表与链路。
- 实时与离线写同一张表是避免新 Lambda 的判断标准。
- 维表关联方式取决于维表大小与更新频率。

> [!TIP] 层多不等于架构好
> 链路过长会叠加延迟与故障点，够用即可。

## 进阶：实时链路的重跑，不是重跑一条 SQL

离线数仓里「重跑昨天」是件很轻的事：改完 SQL，重新执行一次，覆盖那个分区，完事。它天然幂等，跑错了再跑一次就行。实时链路没有这种奢侈：

<figure class="fig">
<svg viewBox="0 0 760 268" class="dg" role="img" aria-label="图 3：实时链路重跑的四个步骤与各自的风险">
<text class="th" x="380" y="28" text-anchor="middle">实时链路的重跑，不是重跑一条 SQL</text>
<rect class="b1" x="30" y="60" width="160" height="50" rx="8"/>
<text class="ts" x="110" y="76" text-anchor="middle" dominant-baseline="middle">停作业</text>
<text class="ts" x="110" y="96" text-anchor="middle" dominant-baseline="middle">做一次 savepoint</text>
<line class="l" x1="190" y1="85" x2="208" y2="85" marker-end="url(#arr)"/>
<rect class="b2" x="210" y="60" width="160" height="50" rx="8"/>
<text class="ts" x="290" y="76" text-anchor="middle" dominant-baseline="middle">清下游</text>
<text class="ts" x="290" y="96" text-anchor="middle" dominant-baseline="middle">删掉要重算的分区</text>
<line class="l" x1="370" y1="85" x2="388" y2="85" marker-end="url(#arr)"/>
<rect class="b3" x="390" y="60" width="160" height="50" rx="8"/>
<text class="ts" x="470" y="76" text-anchor="middle" dominant-baseline="middle">改位点重启</text>
<text class="ts" x="470" y="96" text-anchor="middle" dominant-baseline="middle">从目标时间开始读</text>
<line class="l" x1="550" y1="85" x2="568" y2="85" marker-end="url(#arr)"/>
<rect class="b5" x="570" y="60" width="160" height="50" rx="8"/>
<text class="ts" x="650" y="76" text-anchor="middle" dominant-baseline="middle">等追平</text>
<text class="ts" x="650" y="96" text-anchor="middle" dominant-baseline="middle">追 7 天约 1.5 小时</text>
<rect class="bg" x="30" y="118" width="160" height="56" rx="8"/>
<text class="ts" x="110" y="138" text-anchor="middle">着急时最容易跳过</text>
<text class="ts" x="110" y="160" text-anchor="middle">跳过就回不去了</text>
<rect class="bg" x="210" y="118" width="160" height="56" rx="8"/>
<text class="ts" x="290" y="138" text-anchor="middle">清错范围 = 数据没了</text>
<text class="ts" x="290" y="160" text-anchor="middle">先备份再删</text>
<rect class="bg" x="390" y="118" width="160" height="56" rx="8"/>
<text class="ts" x="470" y="138" text-anchor="middle">位点对齐业务时间</text>
<text class="ts" x="470" y="160" text-anchor="middle">不是对齐墙上时间</text>
<rect class="bg" x="570" y="118" width="160" height="56" rx="8"/>
<text class="ts" x="650" y="138" text-anchor="middle">期间下游是半成品</text>
<text class="ts" x="650" y="160" text-anchor="middle">所以要先写影子表</text>
<text class="ta" x="380" y="200" text-anchor="middle">四步里有三步不可逆，所以要先写 runbook 再动手</text>
<rect class="bg" x="40" y="214" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="232" text-anchor="middle" dominant-baseline="middle">离线重跑是幂等的，实时重跑会改变下游看到的中间状态</text>
<text class="ts" x="380" y="252" text-anchor="middle" dominant-baseline="middle">所以每一层都要能单独重算，而不是只能整条链重来</text>
</svg>
<figcaption>图 3：三步不可逆，这就是它该写进 runbook 的理由</figcaption>
</figure>

「重算最近 7 天」意味着四个步骤，其中三个不可逆。

**一、停作业。** 必须带 savepoint，否则没法回退到原状态。这一步最容易在着急的时候被跳过，而一旦跳过，后面发现重跑方案不对时就回不去了。

**二、清下游。** 要删掉将被重算的那部分结果。删错范围等于数据直接没了，所以**先备份再删**，哪怕只是改个表名留着。

**三、改位点重启。** 位点要对齐**业务时间**，不是墙上时间——从「7 天前的那个时刻」开始读，而不是「当前时间减 7 天」。有积压的时候这两者差得很远。

**四、等追平。** 7 天 42 亿条数据用 16 个并行度追，大约一个半小时。这段时间下游拿到的是半成品，所以生产上的做法是**先写影子表，追平后再整体切换**。

三步不可逆，所以这件事的正确做法是先写 runbook 再动手，而不是在故障现场边想边敲。更进一步，设计实时数仓时就该考虑它：**每一层都要能单独重算**。如果重算 DWS 必须连带重跑 ODS 和 DWD，那这条链的可维护性已经出问题了。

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
