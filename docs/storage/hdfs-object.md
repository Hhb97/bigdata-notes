---
level: 进阶
tags: [HDFS, 对象存储, S3, 存储底座]
summary: HDFS 与对象存储的取舍：架构差异、一致性与在大数据栈中的定位
---

# HDFS 与对象存储的取舍

> [!ABSTRACT] 一句话版本
> - HDFS 是移动计算到数据的分布式文件系统；对象存储是廉价、无限扩展的 HTTP 存储。
> - HDFS 强一致、适合频繁读写；对象存储高持久低成本，但原子rename与随机写弱。
> - 云上数据湖普遍以对象存储为底座，计算引擎通过文件抽象访问。

## 一、架构差异

| 维度 | HDFS | 对象存储（S3/OSS） |
| --- | --- | --- |
| 命名空间 | 层级文件系统 | 扁平 bucket + key |
| 一致性 | 强一致（较新版本） | 最终一致（现代服务已改善） |
| 写入 | 支持追加，随机写弱 | 整体 PUT，不支持就地改 |
| rename | 原子且高效 | 昂贵（复制+删除） |
| 成本 | 需自建集群 | 按量付费、极低成本 |
| 扩展 | 受 NameNode 限制 | 近乎无限 |

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：从计算引擎到存储底座的层次">
<rect class="b1" x="25" y="60" width="150" height="44" rx="9"/>
<rect class="b2" x="200" y="60" width="160" height="44" rx="9"/>
<rect class="b3" x="385" y="60" width="160" height="44" rx="9"/>
<rect class="b5" x="570" y="60" width="165" height="44" rx="9"/>
<line class="l" x1="175" y1="82" x2="200" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="360" y1="82" x2="385" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="545" y1="82" x2="570" y2="82" marker-end="url(#arr)"/>
<text class="ts" x="100" y="73" text-anchor="middle" dominant-baseline="middle">计算引擎</text>
<text class="ts" x="100" y="92" text-anchor="middle" dominant-baseline="middle">Flink/Spark</text>
<text class="ts" x="280" y="73" text-anchor="middle" dominant-baseline="middle">表格式层</text>
<text class="ts" x="280" y="92" text-anchor="middle" dominant-baseline="middle">Iceberg/Hudi</text>
<text class="ts" x="465" y="73" text-anchor="middle" dominant-baseline="middle">文件抽象</text>
<text class="ts" x="465" y="92" text-anchor="middle" dominant-baseline="middle">Parquet/ORC</text>
<text class="ts" x="652" y="73" text-anchor="middle" dominant-baseline="middle">存储底座</text>
<text class="ts" x="652" y="92" text-anchor="middle" dominant-baseline="middle">HDFS/对象存储</text>
<rect class="bg" x="20" y="178" width="720" height="24" rx="7"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">表格式层屏蔽了对象存储的 rename 与一致性弱点</text>
</svg>
<figcaption>图 1：从计算引擎到存储底座的层次</figcaption>
</figure>

## 二、对计算引擎的影响

计算引擎的文件抽象必须适配对象存储特性：

- **列格式分块读取**：Parquet/ORC 可按 footer 与 row group 并行读，避免全文件扫描。
- **避免频繁 rename**：提交任务时用「写临时目录 + 元数据提交」替代目录 rename（这正是 Iceberg/Hudi 等表格式的价值之一）。
- **一致性读**：对象存储 list 操作的最终一致性可能导致「刚写的文件看不到」，需要在提交协议层面处理。

## 三、选型建议

- 自建机房、超低延迟访问、强一致需求 → HDFS。
- 云原生、弹性、成本优先、与湖表格式配合 → 对象存储。
- 混合场景常见做法：热数据用 HDFS/本地盘缓存，冷数据落对象存储。

## 例子：存储底座决定了表格式与提交协议的设计

理解对象存储的弱点，才能理解湖表格式存在的意义。

## 深化：HDFS 强一致，对象存储低成本高扩展，表格式层弥合差异

- 对象存储的 rename 昂贵，是许多提交协议优化的根源。
- 列格式 + 表格式让对象存储可以承担分析型负载。
- 云上默认选对象存储，但要注意 list 一致性与小文件问题。

> [!TIP] 对象存储不是文件系统
> 它没有真正的目录与原子 rename，套用 POSIX 语义会踩坑。

## 常见坑

1. 在对象存储上高频 rename 分区目录，导致提交极慢。
2. 忽略 list 最终一致性，任务刚写完就读导致数据缺失。
3. 小文件海量写入对象存储，元数据与请求成本失控。

## 自测题

> [!QUESTION] HDFS 与对象存储的核心差异是什么？
> HDFS 是强一致的层级文件系统、rename 高效；对象存储是扁平的 HTTP 存储、rename 昂贵但成本低且近乎无限扩展。

> [!QUESTION] 为什么对象存储上的 rename 是问题？
> 它通常要复制再删除，代价高且非原子；表格式用元数据提交替代目录 rename 来规避。

> [!QUESTION] 列格式为什么适合对象存储？
> Parquet/ORC 可按 row group 并行读取并通过 footer 定位，避免整文件扫描与随机写。

> [!QUESTION] 什么时候仍选 HDFS？
> 自建机房、要求强一致与低延迟随机读写、已有成熟 HDFS 集群时。
