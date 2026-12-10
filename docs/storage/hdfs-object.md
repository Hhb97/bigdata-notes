---
level: 进阶
tags: [HDFS, 对象存储, S3, 存储底座]
summary: HDFS 与对象存储的取舍：架构差异、一致性与在大数据栈中的定位
---

# HDFS 与对象存储的取舍

> [!ABSTRACT] 一句话版本
> - HDFS 是移动计算到数据的分布式文件系统；对象存储是廉价、无限扩展的 HTTP 存储。
> - HDFS 强一致、适合频繁读写；对象存储高持久低成本，但原子 rename 与随机写弱。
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

<figure class="fig">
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
</figure>

rename 的差距不是一个常数，而是一个量级：HDFS 只改 NameNode 里的一条元数据，对象存储却要把全部字节复制一遍再删掉原对象，耗时随文件大小线性增长，而且中途失败会留下两份数据。

这解释了为什么 Hive 那套「写临时目录，成功后 rename 到正式目录」的提交协议在对象存储上会慢到不可接受，也解释了 Iceberg/Hudi 为什么要改成「写好数据文件，再原子地换一次元数据指针」。

## 三、选型建议

- 自建机房、超低延迟访问、强一致需求 → HDFS。
- 云原生、弹性、成本优先、与湖表格式配合 → 对象存储。
- 混合场景常见做法：热数据用 HDFS/本地盘缓存，冷数据落对象存储。

## 例子：存储底座决定了表格式与提交协议的设计

一个 Spark 作业输出 10000 个 128 MB 的文件，走经典的提交协议：先写临时目录，全部成功后 rename 到正式目录。

在 HDFS 上，rename 是 NameNode 上的一次元数据操作：

```text
10000 次 rename × 约 1 ms ≈ 10 秒，而且目录级 rename 是原子的
```

在对象存储上根本没有 rename 这个操作，SDK 的 rename 实际是 COPY 加 DELETE：

```text
单文件 COPY = 128 MB ÷ 100 MB/s ≈ 1.3 s
10000 个文件，并发 64：10000 × 1.3 / 64 ≈ 203 s
```

同样的作业，提交阶段从 10 秒变成 3 分多钟，而且**不是原子的**——中途失败会留下一半在正式目录、一半在临时目录，下游读到的是半成品。

> [!NOTE] 一个常被说错的点
> S3 从 2020 年底起已经是强读后写一致性，「LIST 看不到刚写的文件」这个老问题不存在了。对象存储今天的痛点不是一致性，而是**没有原子的目录 rename**——很多老文章还停在前一个问题上。

## 深化：HDFS 强一致，对象存储低成本高扩展，表格式层弥合差异

- 对象存储的 rename 昂贵，是许多提交协议优化的根源。
- 列格式 + 表格式让对象存储可以承担分析型负载。
- 云上默认选对象存储，但要注意 list 一致性与小文件问题。

> [!TIP] 对象存储不是文件系统
> 它没有真正的目录与原子 rename，套用 POSIX 语义会踩坑。

## 进阶：提交协议是怎么绕开 rename 的

既然 rename 这么贵，三类方案分别从不同角度绕开它：

<figure class="fig">
<svg viewBox="0 0 760 290" class="dg" role="img" aria-label="图 3：三种提交协议绕开对象存储 rename 的方式对比">
<text class="th" x="380" y="28" text-anchor="middle">三种提交协议，绕开 rename 的三种办法</text>
<rect class="bg" x="20" y="52" width="232" height="170" rx="10"/>
<text class="th" x="136" y="76" text-anchor="middle">临时目录加 rename</text>
<text class="ts" x="136" y="104" text-anchor="middle">先写临时目录</text>
<text class="ts" x="136" y="126" text-anchor="middle">全部成功后 rename</text>
<text class="ts" x="136" y="148" text-anchor="middle">对象存储上退化为 COPY</text>
<text class="ts" x="136" y="170" text-anchor="middle">一万个文件约 200 秒</text>
<text class="ta" x="136" y="196" text-anchor="middle">而且不是原子的</text>
<rect class="bg" x="264" y="52" width="232" height="170" rx="10"/>
<text class="th" x="380" y="76" text-anchor="middle">magic committer</text>
<text class="ts" x="380" y="104" text-anchor="middle">直接写目标路径</text>
<text class="ts" x="380" y="126" text-anchor="middle">用 multipart 分片上传</text>
<text class="ts" x="380" y="148" text-anchor="middle">成功后才统一 complete</text>
<text class="ts" x="380" y="170" text-anchor="middle">没有 COPY，接近原子</text>
<text class="ta" x="380" y="196" text-anchor="middle">依赖 S3A 特定实现</text>
<rect class="bg" x="508" y="52" width="232" height="170" rx="10"/>
<text class="th" x="624" y="76" text-anchor="middle">表格式提交</text>
<text class="ts" x="624" y="104" text-anchor="middle">数据文件一次写定</text>
<text class="ts" x="624" y="126" text-anchor="middle">提交只换元数据指针</text>
<text class="ts" x="624" y="148" text-anchor="middle">一次 CAS，真原子</text>
<text class="ts" x="624" y="170" text-anchor="middle">Iceberg / Hudi / Delta</text>
<text class="ta" x="624" y="196" text-anchor="middle">还顺带拿到快照能力</text>
<rect class="bg" x="40" y="236" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="254" text-anchor="middle" dominant-baseline="middle">对象存储今天的痛点不是一致性，是没有原子的目录 rename</text>
<text class="ts" x="380" y="274" text-anchor="middle" dominant-baseline="middle">S3 从 2020 年底起已是强读后写一致，老文章里的 LIST 问题不存在了</text>
</svg>
<figcaption>图 3：都在回答同一个问题——怎样让一批文件同时可见</figcaption>
</figure>

**一、优化提交器（magic committer）。** 思路是不写临时目录了，直接按目标路径发起 multipart 分片上传，但**不 complete**；等作业确认成功，再统一 complete 所有分片。数据从头到尾只写一次，没有 COPY。代价是要用 S3A 的特定实现，而且依赖分片的生命周期管理——作业失败遗留的未完成分片要靠桶策略清理，否则会一直计费。

**二、表格式提交（Iceberg / Hudi / Delta）。** 更彻底：数据文件写在哪就留在哪，提交时只做一件事——把元数据指针从旧快照原子地换成新快照。这是一次 CAS，和文件数量完全无关，10000 个文件和 1 个文件的提交耗时一样。

**三、什么都不做，接受它。** 批量作业每天跑一次、提交 3 分钟也无所谓的场景，确实不值得为此引入新组件。

前两条路指向同一句话：**把「让一批文件同时可见」这件事，从文件系统操作变成一次元数据操作**。这才是湖表格式存在的根本理由，而不是「支持 ACID 听起来很厉害」。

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
