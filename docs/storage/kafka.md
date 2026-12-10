---
level: 进阶
tags: [Kafka, 日志, 分区, 消费语义]
summary: Kafka 核心机制：日志模型、分区与消费位点、幂等与事务
---

# Kafka：日志、分区与消费语义

> [!ABSTRACT] 一句话版本
> - Kafka 是分布式提交日志：append-only、按分区有序、可重放。
> - 分区是并发与扩展的基本单位，也是 Flink Source 并行度的上限来源。
> - 消费语义由位点提交方式决定；事务与幂等生产者支撑 Exactly-Once 链路。

## 一、日志与分区模型

| 概念 | 作用 |
| --- | --- |
| Topic | 一类消息的逻辑分类 |
| Partition | 并发与有序的最小单位 |
| Offset | 分区内消息的唯一位置 |
| Consumer Group | 一组消费者共同消费一个 Topic |

**分区内有序、分区间无序**：需要全局有序时只能单分区，代价是吞吐受限。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：Kafka 日志模型与 Flink 消费">
<rect class="b1" x="20" y="60" width="170" height="44" rx="9"/>
<rect class="b2" x="215" y="60" width="170" height="44" rx="9"/>
<rect class="b3" x="410" y="60" width="170" height="44" rx="9"/>
<rect class="b5" x="605" y="60" width="135" height="44" rx="9"/>
<line class="l" x1="190" y1="82" x2="215" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="385" y1="82" x2="410" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="580" y1="82" x2="605" y2="82" marker-end="url(#arr)"/>
<text class="ts" x="105" y="73" text-anchor="middle" dominant-baseline="middle">Producer</text>
<text class="ts" x="105" y="92" text-anchor="middle" dominant-baseline="middle">分区写入</text>
<text class="ts" x="300" y="73" text-anchor="middle" dominant-baseline="middle">Broker 日志</text>
<text class="ts" x="300" y="92" text-anchor="middle" dominant-baseline="middle">append-only</text>
<text class="ts" x="495" y="73" text-anchor="middle" dominant-baseline="middle">Consumer</text>
<text class="ts" x="495" y="92" text-anchor="middle" dominant-baseline="middle">按位点读取</text>
<text class="ts" x="672" y="73" text-anchor="middle" dominant-baseline="middle">Flink</text>
<text class="ts" x="672" y="92" text-anchor="middle" dominant-baseline="middle">位点入状态</text>
<rect class="bg" x="20" y="178" width="720" height="24" rx="7"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">分区数决定 Flink Source 的并行度上限</text>
</svg>
<figcaption>图 1：Kafka 日志模型与 Flink 消费</figcaption>
</figure>

## 二、消费语义

- **At-Most-Once**：先处理再提交位点，崩溃可能丢数据。
- **At-Least-Once**：先处理再提交，崩溃可能重复。
- **Exactly-Once**：幂等生产者 + 事务 + 消费者位点与处理结果在同一个事务中提交。

Flink 的 Kafka Connector 把位点作为算子状态纳入 Checkpoint，实现端到端一致性。

<figure class="fig">
<svg viewBox="0 0 760 270" class="dg" role="img" aria-label="图 2：分区数决定消费者组的并行度上限">
<text class="th" x="380" y="30" text-anchor="middle">分区数是消费并行度的上限</text>
<text class="th" x="195" y="60" text-anchor="middle">3 分区 / 2 消费者</text>
<rect class="b1" x="60" y="76" width="100" height="26" rx="6"/>
<text class="ts" x="110" y="89" text-anchor="middle" dominant-baseline="middle">P0</text>
<rect class="b1" x="60" y="108" width="100" height="26" rx="6"/>
<text class="ts" x="110" y="121" text-anchor="middle" dominant-baseline="middle">P1</text>
<rect class="b1" x="60" y="140" width="100" height="26" rx="6"/>
<text class="ts" x="110" y="153" text-anchor="middle" dominant-baseline="middle">P2</text>
<line class="la" x1="160" y1="89" x2="220" y2="88" marker-end="url(#arr-a)"/>
<line class="la" x1="160" y1="121" x2="220" y2="98" marker-end="url(#arr-a)"/>
<line class="la" x1="160" y1="153" x2="220" y2="137" marker-end="url(#arr-a)"/>
<rect class="b3" x="220" y="76" width="110" height="34" rx="7"/>
<text class="ts" x="275" y="93" text-anchor="middle" dominant-baseline="middle">C1</text>
<rect class="b3" x="220" y="120" width="110" height="34" rx="7"/>
<text class="ts" x="275" y="137" text-anchor="middle" dominant-baseline="middle">C2</text>
<text class="ts" x="195" y="186" text-anchor="middle">C1 扛 2 个分区，有倾斜</text>
<line class="ld" x1="385" y1="50" x2="385" y2="214"/>
<text class="th" x="565" y="60" text-anchor="middle">3 分区 / 4 消费者</text>
<rect class="b1" x="430" y="76" width="100" height="26" rx="6"/>
<text class="ts" x="480" y="89" text-anchor="middle" dominant-baseline="middle">P0</text>
<rect class="b1" x="430" y="108" width="100" height="26" rx="6"/>
<text class="ts" x="480" y="121" text-anchor="middle" dominant-baseline="middle">P1</text>
<rect class="b1" x="430" y="140" width="100" height="26" rx="6"/>
<text class="ts" x="480" y="153" text-anchor="middle" dominant-baseline="middle">P2</text>
<line class="la" x1="530" y1="89" x2="590" y2="84" marker-end="url(#arr-a)"/>
<line class="la" x1="530" y1="121" x2="590" y2="116" marker-end="url(#arr-a)"/>
<line class="la" x1="530" y1="153" x2="590" y2="148" marker-end="url(#arr-a)"/>
<rect class="b3" x="590" y="70" width="110" height="28" rx="6"/>
<text class="ts" x="645" y="84" text-anchor="middle" dominant-baseline="middle">C1</text>
<rect class="b3" x="590" y="102" width="110" height="28" rx="6"/>
<text class="ts" x="645" y="116" text-anchor="middle" dominant-baseline="middle">C2</text>
<rect class="b3" x="590" y="134" width="110" height="28" rx="6"/>
<text class="ts" x="645" y="148" text-anchor="middle" dominant-baseline="middle">C3</text>
<rect class="b4" x="590" y="166" width="110" height="28" rx="6"/>
<text class="ts" x="645" y="180" text-anchor="middle" dominant-baseline="middle">C4 空闲</text>
<text class="ts" x="565" y="210" text-anchor="middle">多出来的消费者分不到分区</text>
<rect class="bg" x="40" y="222" width="680" height="42" rx="9"/>
<text class="ts" x="380" y="238" text-anchor="middle" dominant-baseline="middle">要提高消费并行度，只能先加分区——分区数是硬上限</text>
<text class="ts" x="380" y="256" text-anchor="middle" dominant-baseline="middle">但分区只能加不能减，且加分区会打乱按 key 的分区归属</text>
</svg>
<figcaption>图 2：加消费者加不出并行度，分区数才是那个天花板</figcaption>
</figure>

**一个分区同一时刻只能被组内一个消费者消费。** 所以消费者比分区多时，多出来的只能空转；想提高消费并行度，唯一的办法是先加分区。

加分区本身也有代价：分区数**只能增不能减**，而且扩分区会改变 key 的哈希归属，原本落在同一分区的 key 可能分散出去，对依赖分区内有序的下游是破坏性的。容量规划时要留出余量。

## 三、关键运维参数

- `retention.ms`：保留时长决定可回放的历史窗口，直接影响 Kappa 架构可行性。
- 分区数：决定最大消费并行度，也影响 broker 负载与文件句柄数。
- `acks=all` + `min.insync.replicas`：不丢数据的前提，但增加写入延迟。

## 例子：分区定并发，位点定语义，保留期定回放能力

分区数不是拍脑袋定的，它被两头夹住。目标：峰值 60 万条/秒，单条约 1 KB。

**写入侧的下限**——单分区写入吞吐保守按 20 MB/s 估：

```text
总吞吐  = 60 万 × 1 KB ≈ 600 MB/s
分区数 ≥ 600 / 20 = 30
```

**消费侧的下限**——Flink 单并行度能处理 5 万条/秒，而消费并行度不能超过分区数：

```text
需要并行度 = 60 万 / 5 万 = 12
分区数    ≥ 12
```

取两者中的大者 30，再留出增长余量，定 48。

为什么非要留余量？因为**分区只能增不能减**，而且增加分区会改变 key 的哈希归属：原来落在分区 3 的 userId，扩容后可能落到分区 9，分区内有序的保证就此断掉。对按 key 有序的场景，扩分区等于一次破坏性变更——不如一开始就多配一点。

最后是另外两个旋钮：`auto.offset.reset` 决定没有位点时从哪开始（`earliest` 还是 `latest`，选错一次就是重算全量或丢一段），`retention.ms` 决定能回放多久。

## 深化：分区内有序、位点可重放、事务支持一致性

- 要全局有序就得单分区，吞吐与有序必须权衡。
- 位点纳入 Flink Checkpoint 是端到端一致性的关键。
- 保留时长决定 Kappa 架构能否回放足够长的历史。

> [!TIP] 消费组不是广播
> 同一消费组内分区被独占；多个组才会各自收到全量消息。

## 进阶：保留期不是一个配置项，是一张账单

接着上面的 600 MB/s 往下算：

<figure class="fig">
<svg viewBox="0 0 760 272" class="dg" role="img" aria-label="图 3：Kafka 保留期换算成磁盘占用的乘法链">
<text class="th" x="380" y="28" text-anchor="middle">保留期不是一个配置项，是一张账单</text>
<rect class="b1" x="40" y="60" width="140" height="44" rx="8"/>
<text class="ts" x="110" y="76" text-anchor="middle" dominant-baseline="middle">600 MB/s</text>
<text class="ts" x="110" y="94" text-anchor="middle" dominant-baseline="middle">峰值写入</text>
<text class="ts" x="195" y="82" text-anchor="middle" dominant-baseline="middle">×</text>
<rect class="b2" x="210" y="60" width="140" height="44" rx="8"/>
<text class="ts" x="280" y="76" text-anchor="middle" dominant-baseline="middle">86400 s</text>
<text class="ts" x="280" y="94" text-anchor="middle" dominant-baseline="middle">一天的秒数</text>
<text class="ts" x="365" y="82" text-anchor="middle" dominant-baseline="middle">×</text>
<rect class="b3" x="380" y="60" width="120" height="44" rx="8"/>
<text class="ts" x="440" y="76" text-anchor="middle" dominant-baseline="middle">7</text>
<text class="ts" x="440" y="94" text-anchor="middle" dominant-baseline="middle">保留天数</text>
<text class="ts" x="515" y="82" text-anchor="middle" dominant-baseline="middle">×</text>
<rect class="b4" x="530" y="60" width="120" height="44" rx="8"/>
<text class="ts" x="590" y="76" text-anchor="middle" dominant-baseline="middle">3</text>
<text class="ts" x="590" y="94" text-anchor="middle" dominant-baseline="middle">副本数</text>
<line class="la" x1="345" y1="108" x2="378" y2="128" marker-end="url(#arr-a)"/>
<rect class="b5" x="250" y="132" width="260" height="46" rx="9"/>
<text class="th" x="380" y="150" text-anchor="middle">约 1.09 PB</text>
<text class="ts" x="380" y="168" text-anchor="middle" dominant-baseline="middle">实际要买的磁盘</text>
<text class="ta" x="380" y="200" text-anchor="middle">压到 3 天：466 TB；再开压缩：约 160 TB</text>
<rect class="bg" x="40" y="216" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="234" text-anchor="middle" dominant-baseline="middle">能重放多久，和要买多少块盘，是同一个决定</text>
<text class="ts" x="380" y="254" text-anchor="middle" dominant-baseline="middle">先问业务真的需要几天，再去配 retention.ms</text>
</svg>
<figcaption>图 3：把保留期换算成账单，讨论就从「配多少」变成「真要几天」</figcaption>
</figure>

```text
一天   = 600 MB/s × 86400 s ≈ 51.8 TB
7 天   = 51.8 TB × 7        ≈ 363 TB
3 副本 = 363 TB × 3         ≈ 1.09 PB
```

1 PB 的集群，只为了「万一要重放 7 天」。这个数字一摆出来，讨论就从「保留期配多少」变成了「业务真的需要回放几天」——通常答案是 1 到 3 天，因为更久以前的数据本来就该从湖表里重放，而不是从消息队列。

能压的地方有三个，效果依次递减：

- **缩短保留期**：7 天压到 3 天，直接省一半多，约 466 TB。
- **开压缩**：`compression.type=lz4` 在日志类数据上常有 3 倍左右的压缩比。生产者侧压缩、broker 不解压，CPU 代价很小。
- **分层存储**：较新的版本支持把老日志段放到对象存储，本地盘只留热数据。

> [!TIP] 保留期和回放窗口是同一个数字
> 「存几天」这个决定同时定下了磁盘预算和架构的回放能力上限。改它之前先确认：Kappa 的重放依赖它，CDC 作业的恢复依赖它，故障后追积压的余地也依赖它。

## 常见坑

1. 把 Source 并行度设为远大于分区数，实例空闲。
2. 使用 acks=1 却声称不丢数据。
3. retention 设得极短，作业失败后无法回放修复。

## 自测题

> [!QUESTION] Kafka 为什么分区内有序、分区间无序？
> 每个分区是独立 append-only 日志，保证分区内 offset 顺序；跨分区无全局顺序，需要全局有序只能单分区。

> [!QUESTION] Flink 如何做到消费 Kafka 的 Exactly-Once？
> 把消费位点作为算子状态纳入 Checkpoint，配合幂等生产者与事务写入，实现端到端一致。

> [!QUESTION] 分区数为什么重要？
> 它决定最大消费并行度与吞吐上限，也影响 broker 元数据与文件句柄开销。

> [!QUESTION] retention.ms 与 Kappa 架构有什么关系？
> 它决定消息可回放的历史窗口；要让流处理重算历史，分区必须保留足够长的时间。
