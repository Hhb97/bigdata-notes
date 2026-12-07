---
level: 深入
tags: [Flink, 监控, 指标, 告警, 稳定性]
summary: Flink 监控指标、告警与稳定性实践
---

# 监控指标、告警与稳定性实践

> [!ABSTRACT] 一句话版本
> - Flink 监控要覆盖：是否在处理（吞吐）、是否及时（延迟）、是否可靠（Checkpoint）、是否健康（反压/GC）。
> - 告警按症状分级，并关联到具体作业与算子，避免只报「CPU 高」。
> - 指标、日志、链路三支柱在流处理里同样适用。

## 一、核心指标清单

| 类别 | 关键指标 | 含义 |
| --- | --- | --- |
| 吞吐 | numRecordsIn/Out、busyTimeMsPerSecond | 处理速度与算子繁忙度 |
| 延迟 | 端到端延迟、Watermark 延迟 | 数据新鲜度 |
| 可靠性 | Checkpoint 成功率/时长/失败数 | 一致性保障是否可用 |
| 反压 | backPressuredTimeMsPerSecond | 是否被下游阻塞 |
| JVM | GC 时间、堆/非堆、线程数 | 运行时健康 |
| Kafka | consumer lag | 消费积压 |

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：Flink 监控链路">
<rect class="b1" x="20" y="60" width="170" height="44" rx="9"/>
<rect class="b2" x="215" y="60" width="170" height="44" rx="9"/>
<rect class="b3" x="410" y="60" width="170" height="44" rx="9"/>
<rect class="b5" x="605" y="60" width="135" height="44" rx="9"/>
<line class="l" x1="190" y1="82" x2="215" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="385" y1="82" x2="410" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="580" y1="82" x2="605" y2="82" marker-end="url(#arr)"/>
<text class="ts" x="105" y="73" text-anchor="middle" dominant-baseline="middle">指标采集</text>
<text class="ts" x="105" y="92" text-anchor="middle" dominant-baseline="middle">JMX / Reporter</text>
<text class="ts" x="300" y="73" text-anchor="middle" dominant-baseline="middle">时序存储</text>
<text class="ts" x="300" y="92" text-anchor="middle" dominant-baseline="middle">Prometheus</text>
<text class="ts" x="495" y="73" text-anchor="middle" dominant-baseline="middle">可视化</text>
<text class="ts" x="495" y="92" text-anchor="middle" dominant-baseline="middle">Grafana</text>
<text class="ts" x="672" y="73" text-anchor="middle" dominant-baseline="middle">告警</text>
<text class="ts" x="672" y="92" text-anchor="middle" dominant-baseline="middle">分级+runbook</text>
<rect class="bg" x="20" y="178" width="720" height="24" rx="7"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">指标 → 存储 → 可视化 → 告警，缺一不可</text>
</svg>
<figcaption>图 1：Flink 监控链路</figcaption>
</figure>

## 二、告警设计

- **积压告警**：consumer lag 持续增长且超过阈值 → 消费能力不足。
- **Checkpoint 告警**：连续失败或时长突增 → 可靠性风险。
- **反压告警**：某算子 backPressured 长时间 HIGH → 定位瓶颈。
- **延迟告警**：Watermark 长时间不推进 → 可能 Source 空闲或数据断流。

每条告警要带 runbook：看哪个面板、可能原因、第一步做什么。

## 三、稳定性实践

- 定期演练故障恢复（杀 TM、重启 JM），验证 Checkpoint 可用。
- 对空闲 Source 配置 idle timeout，避免 Watermark 被卡住。
- 监控状态大小增长趋势，提前处理 TTL 与倾斜。

> [!TIP] 最重要的单一指标
> 如果只能选一个：**consumer lag + Checkpoint 成功率**。前者说明有没有在干活，后者说明出了问题能不能恢复。

## 例子：先判是否在处理，再判能否恢复，最后定位瓶颈

这是流处理监控的基本顺序。

## 深化：吞吐看 lag，可靠性看 Checkpoint，瓶颈看反压

- 先确认作业是否在处理（lag），再确认能否恢复（Checkpoint）。
- 反压是现象，要定位到具体算子。
- 告警必须可行动，否则最终会被静音。

> [!TIP] Checkpoint 成功不代表延迟正常
> 快照成功只说明状态可靠，数据可能已严重积压。

## 常见坑

1. 只看 CPU 和内存，忽略 consumer lag 与 Checkpoint。
2. 告警不带 runbook，值班同学无从下手。
3. 空闲 Source 不设 idle timeout，Watermark 卡死。

## 自测题

> [!QUESTION] 如果只能监控两个指标，选什么？为什么？
> consumer lag 与 Checkpoint 成功率。前者反映是否在处理、积压是否增长；后者反映故障后能否可靠恢复。

> [!QUESTION] 反压告警说明什么？如何处理？
> 说明某算子被下游阻塞，是现象不是根因；需要通过 BackPressure 视图定位最慢算子并处理。

> [!QUESTION] 为什么空闲 Source 需要 idle timeout？
> 空闲分区不产生 Watermark 会拖住整体事件时间推进，导致窗口无法触发。

> [!QUESTION] 一条好告警应该包含什么？
> 症状触发、分级路由、关联作业与算子信息、runbook 行动指南。
