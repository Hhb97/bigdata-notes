---
level: 进阶
tags: [Spark, RDD, DataFrame, 内存计算]
summary: Spark 核心与内存计算：RDD、DataFrame、执行计划与调优
---

# Spark 核心与内存计算

> [!ABSTRACT] 一句话版本
> - Spark 用内存计算与 DAG 调度替代 MapReduce 的磁盘中间结果，批处理性能大幅提升。
> - DataFrame 比 RDD 更高层， Catalyst 优化器可做列裁剪、谓词下推等自动优化。
> - 理解宽窄依赖与 Stage 划分，是理解 Spark 性能与 shuffle 的关键。

## 一、核心抽象

| 抽象 | 特点 | 适用 |
| --- | --- | --- |
| RDD | 不可变分布式数据集，函数式变换 | 精细控制、非结构化 |
| DataFrame | 带 schema 的行集合，可 SQL 查询 | 结构化分析（主流） |
| Dataset | 类型安全的 DataFrame | Scala/Java 强类型场景 |

> [!TIP] 优先 DataFrame
> Catalyst 优化器只对 DataFrame/Dataset SQL 生效；手写 RDD 逻辑无法享受自动列裁剪与谓词下推。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：Spark 从 DataFrame 到执行结果的链路">
<rect class="b1" x="20" y="60" width="140" height="44" rx="9"/>
<rect class="b2" x="185" y="60" width="140" height="44" rx="9"/>
<rect class="b3" x="350" y="60" width="140" height="44" rx="9"/>
<rect class="b5" x="515" y="60" width="160" height="44" rx="9"/>
<rect class="b1" x="700" y="60" width="50" height="44" rx="9"/>
<line class="l" x1="160" y1="82" x2="185" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="325" y1="82" x2="350" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="490" y1="82" x2="515" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="675" y1="82" x2="700" y2="82" marker-end="url(#arr)"/>
<text class="ts" x="90" y="73" text-anchor="middle" dominant-baseline="middle">RDD/DF</text>
<text class="ts" x="90" y="92" text-anchor="middle" dominant-baseline="middle">转换链</text>
<text class="ts" x="255" y="73" text-anchor="middle" dominant-baseline="middle">Catalyst</text>
<text class="ts" x="255" y="92" text-anchor="middle" dominant-baseline="middle">逻辑/物理计划</text>
<text class="ts" x="420" y="73" text-anchor="middle" dominant-baseline="middle">DAG 调度</text>
<text class="ts" x="420" y="92" text-anchor="middle" dominant-baseline="middle">切分 Stage</text>
<text class="ts" x="595" y="73" text-anchor="middle" dominant-baseline="middle">Shuffle</text>
<text class="ts" x="595" y="92" text-anchor="middle" dominant-baseline="middle">宽依赖交换</text>
<text class="ts" x="725" y="73" text-anchor="middle" dominant-baseline="middle">结果</text>
<text class="ts" x="725" y="92" text-anchor="middle" dominant-baseline="middle">输出</text>
<rect class="bg" x="20" y="178" width="720" height="24" rx="7"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">shuffle 是 Stage 边界，也是性能优化的重点</text>
</svg>
<figcaption>图 1：Spark 从 DataFrame 到执行结果的链路</figcaption>
</figure>

## 二、宽窄依赖与 Stage

- **窄依赖**：父分区只被一个子分区使用（如 map/filter），可流水线执行。
- **宽依赖**：父分区被多个子分区使用（如 groupByKey、join），必须 shuffle。

Spark 按宽依赖切分 Stage；shuffle 是主要性能开销来源，也是数据倾斜的高发区。

<figure class="fig">
<svg viewBox="0 0 760 250" class="dg" role="img" aria-label="图 2：Spark 按宽依赖切分 Stage，窄依赖在 Stage 内串成流水线">
<text class="th" x="380" y="30" text-anchor="middle">宽依赖处切 Stage，窄依赖串成流水线</text>
<rect class="bg" x="40" y="56" width="310" height="130" rx="10"/>
<text class="th" x="195" y="76" text-anchor="middle">Stage 1</text>
<rect class="b1" x="55" y="92" width="70" height="28" rx="6"/>
<text class="ts" x="90" y="106" text-anchor="middle" dominant-baseline="middle">P0</text>
<line class="la" x1="125" y1="106" x2="145" y2="106" marker-end="url(#arr-a)"/>
<rect class="b2" x="145" y="92" width="70" height="28" rx="6"/>
<text class="ts" x="180" y="106" text-anchor="middle" dominant-baseline="middle">map</text>
<line class="la" x1="215" y1="106" x2="235" y2="106" marker-end="url(#arr-a)"/>
<rect class="b2" x="235" y="92" width="100" height="28" rx="6"/>
<text class="ts" x="285" y="106" text-anchor="middle" dominant-baseline="middle">filter</text>
<rect class="b1" x="55" y="132" width="70" height="28" rx="6"/>
<text class="ts" x="90" y="146" text-anchor="middle" dominant-baseline="middle">P1</text>
<line class="la" x1="125" y1="146" x2="145" y2="146" marker-end="url(#arr-a)"/>
<rect class="b2" x="145" y="132" width="70" height="28" rx="6"/>
<text class="ts" x="180" y="146" text-anchor="middle" dominant-baseline="middle">map</text>
<line class="la" x1="215" y1="146" x2="235" y2="146" marker-end="url(#arr-a)"/>
<rect class="b2" x="235" y="132" width="100" height="28" rx="6"/>
<text class="ts" x="285" y="146" text-anchor="middle" dominant-baseline="middle">filter</text>
<text class="ts" x="195" y="174" text-anchor="middle">窄依赖：同一 Task 内流水线</text>
<text class="ts" x="390" y="78" text-anchor="middle">shuffle</text>
<line class="la" x1="335" y1="106" x2="430" y2="110" marker-end="url(#arr-a)"/>
<line class="la" x1="335" y1="106" x2="430" y2="150" marker-end="url(#arr-a)"/>
<line class="la" x1="335" y1="146" x2="430" y2="110" marker-end="url(#arr-a)"/>
<line class="la" x1="335" y1="146" x2="430" y2="150" marker-end="url(#arr-a)"/>
<rect class="bg" x="430" y="56" width="290" height="130" rx="10"/>
<text class="th" x="575" y="76" text-anchor="middle">Stage 2</text>
<rect class="b3" x="445" y="96" width="110" height="28" rx="6"/>
<text class="ts" x="500" y="110" text-anchor="middle" dominant-baseline="middle">reduce</text>
<line class="la" x1="555" y1="110" x2="570" y2="110" marker-end="url(#arr-a)"/>
<rect class="b5" x="570" y="96" width="135" height="28" rx="6"/>
<text class="ts" x="637" y="110" text-anchor="middle" dominant-baseline="middle">输出</text>
<rect class="b3" x="445" y="136" width="110" height="28" rx="6"/>
<text class="ts" x="500" y="150" text-anchor="middle" dominant-baseline="middle">reduce</text>
<line class="la" x1="555" y1="150" x2="570" y2="150" marker-end="url(#arr-a)"/>
<rect class="b5" x="570" y="136" width="135" height="28" rx="6"/>
<text class="ts" x="637" y="150" text-anchor="middle" dominant-baseline="middle">输出</text>
<text class="ts" x="575" y="176" text-anchor="middle">宽依赖：必须等上游全部写完</text>
<rect class="bg" x="40" y="196" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="214" text-anchor="middle" dominant-baseline="middle">Stage 边界 = shuffle 边界：下游必须等上游所有分区写完才能开始</text>
<text class="ts" x="380" y="234" text-anchor="middle" dominant-baseline="middle">所以 shuffle 既是性能瓶颈，也是数据倾斜最容易暴露的地方</text>
</svg>
<figcaption>图 2：中间那把交叉的箭头就是 Stage 的分界线</figcaption>
</figure>

**Stage 边界就是 shuffle 边界。** Stage 内部的窄依赖算子可以串成流水线，一条数据走完整条链再处理下一条，中间不落盘；一旦遇到宽依赖，上游所有分区必须全部写完，下游才能开始读——这是一道同步屏障。

两个后果都由此而来：shuffle 是性能瓶颈（写盘 + 网络 + 等待最慢分区），也是数据倾斜最容易暴露的地方（某个 key 特别多，对应的下游分区就拖住整个 Stage）。

## 三、常见调优

- 合理设置 `spark.sql.shuffle.partitions`，避免分区过多（调度开销）或过少（单任务过大）。
- 数据倾斜：两阶段聚合、广播小表（broadcast join）、加盐打散热点 key。
- 序列化与内存：Kryo 序列化、控制缓存级别（MEMORY_AND_DISK）。

## 例子：先选 DataFrame，再看 Stage，最后治倾斜

一个 Stage 卡住的真实样子：Spark UI 上 200 个 task，199 个 30 秒内完成，剩下 1 个跑了 40 分钟。

先看 Stage 页的那两列：

| 指标 | 中位数 | 最大值 | 说明 |
| --- | --- | --- | --- |
| Duration | 28 s | 40 min | 差了 85 倍 |
| Shuffle Read Size | 140 MB | 19 GB | 数据分布极不均 |

两条同时失衡，基本可以断定是**数据倾斜**，而不是某台机器慢——机器慢只会让 Duration 偏大，不会连 Shuffle Read Size 一起偏大。

接着找热点 key：

```sql
SELECT user_id, count(*) AS c
FROM orders
GROUP BY user_id ORDER BY c DESC LIMIT 10
```

结果通常很有戏剧性：`user_id = -1` 占了 40%——这是业务侧「未登录用户」的默认值。

三种修复，按代价从低到高：

1. **单独处理热点。** `user_id = -1` 的记录本来就不该参与用户维度的 join，直接过滤出去单算。最省事，而且往往是业务上正确的做法。
2. **开 AQE 的倾斜处理。** `spark.sql.adaptive.skewJoin.enabled=true` 会把超过中位数若干倍（`skewedPartitionFactor`，默认 5）且大于阈值（`skewedPartitionThresholdInBytes`，默认 256 MB）的分区自动拆开，不用改代码。
3. **加盐两阶段聚合。** 给热点 key 拼一个随机后缀打散，聚合完再去掉后缀二次聚合。最通用，也最啰嗦。

顺序不能乱：先确认用的是 DataFrame 或 SQL（否则 Catalyst 和 AQE 都帮不上忙），再从 Stage 定位到是哪一次 shuffle，最后才治倾斜。

## 深化：DataFrame + Catalyst + Stage 划分是 Spark 性能三要素

- 手写 RDD 放弃了优化器，除非必要否则优先 DataFrame。
- 宽依赖决定 shuffle，shuffle 决定性能与倾斜风险。
- shuffle 分区数与倾斜处理是最常见的调优点。

> [!TIP] 内存计算不等于不用磁盘
> shuffle 与缓存溢出仍会落盘，Spark 只是减少不必要的中间落盘。

## 进阶：宽依赖那次 shuffle，到底写了多少盘

窄依赖（map、filter）是本地的：一个分区算完直接给下游同一个分区，数据不离开这台机器。宽依赖（join、groupBy、repartition）要求「相同 key 的数据到同一个分区」，于是必须 shuffle：

<figure class="fig">
<svg viewBox="0 0 760 274" class="dg" role="img" aria-label="图 3：一次宽依赖 shuffle 的落盘与网络传输路径">
<text class="th" x="380" y="28" text-anchor="middle">一次宽依赖，数据要完整落一次盘再过一次网</text>
<text class="ts" x="24" y="115" dominant-baseline="middle">Map 端</text>
<rect class="b1" x="80" y="62" width="100" height="30" rx="7"/>
<text class="ts" x="130" y="77" text-anchor="middle" dominant-baseline="middle">map 1</text>
<rect class="b1" x="80" y="100" width="100" height="30" rx="7"/>
<text class="ts" x="130" y="115" text-anchor="middle" dominant-baseline="middle">map 2</text>
<rect class="b1" x="80" y="138" width="100" height="30" rx="7"/>
<text class="ts" x="130" y="153" text-anchor="middle" dominant-baseline="middle">map 3</text>
<line class="la" x1="180" y1="77" x2="246" y2="90" marker-end="url(#arr-a)"/>
<line class="la" x1="180" y1="115" x2="246" y2="118" marker-end="url(#arr-a)"/>
<line class="la" x1="180" y1="153" x2="246" y2="146" marker-end="url(#arr-a)"/>
<rect class="b4" x="250" y="62" width="170" height="116" rx="9"/>
<text class="ts" x="335" y="86" text-anchor="middle" dominant-baseline="middle">本地磁盘上的 shuffle 文件</text>
<text class="ts" x="335" y="110" text-anchor="middle" dominant-baseline="middle">每个 map 给每个 reduce</text>
<text class="ts" x="335" y="132" text-anchor="middle" dominant-baseline="middle">各写一个块</text>
<text class="ts" x="335" y="156" text-anchor="middle" dominant-baseline="middle">总量 = 全部数据</text>
<line class="la" x1="420" y1="90" x2="496" y2="77" marker-end="url(#arr-a)"/>
<line class="la" x1="420" y1="118" x2="496" y2="115" marker-end="url(#arr-a)"/>
<line class="la" x1="420" y1="146" x2="496" y2="153" marker-end="url(#arr-a)"/>
<rect class="b3" x="500" y="62" width="110" height="30" rx="7"/>
<text class="ts" x="555" y="77" text-anchor="middle" dominant-baseline="middle">reduce 1</text>
<rect class="b3" x="500" y="100" width="110" height="30" rx="7"/>
<text class="ts" x="555" y="115" text-anchor="middle" dominant-baseline="middle">reduce 2</text>
<rect class="b3" x="500" y="138" width="110" height="30" rx="7"/>
<text class="ts" x="555" y="153" text-anchor="middle" dominant-baseline="middle">reduce 3</text>
<text class="ta" x="380" y="204" text-anchor="middle">map 端写 1 TB 到本地盘，reduce 端再从网络拉 1 TB</text>
<rect class="bg" x="40" y="220" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="238" text-anchor="middle" dominant-baseline="middle">200 个 map × 200 个 reduce = 4 万个块，每块都要单独寻址</text>
<text class="ts" x="380" y="258" text-anchor="middle" dominant-baseline="middle">所以优化的第一问永远是：这次 shuffle 能不能避免</text>
</svg>
<figcaption>图 3：shuffle 的代价是一次完整落盘加一次完整网络传输</figcaption>
</figure>

shuffle 的代价是**一次完整的落盘加一次完整的网络传输**：

- Map 端：每个 task 把自己的输出按目标分区排好、写到**本地磁盘**。1 TB 的数据要 shuffle，就要在本地盘上写 1 TB。
- Reduce 端：每个 task 从所有 map 的输出里拉属于自己的那一份，1 TB 数据再过一遍网络。

块的数量也值得算一笔：200 个 map × 200 个 reduce = 4 万个 shuffle 块，每个块都要寻址、都要发起一次拉取。这就是为什么**分区数过大本身就是一种开销**——分区从 200 调到 2000，块数从 4 万变成 400 万。

所以优化 Spark 作业的第一个问题永远是：**这次 shuffle 能不能避免？**

- 小表 join 大表，用广播把小表发到每个 executor，大表不动，零 shuffle。
- 多次按同一个 key join，先 `repartition` 一次再复用，而不是每次 join 都 shuffle 一遍。
- 聚合前先做 map 端预聚合（用 `reduceByKey` 而不是 `groupByKey`），先把 shuffle 的数据量降一个量级。

## 常见坑

1. 默认 shuffle 分区数 200 不改，导致小数据任务大量空分区。
2. 大表 join 不广播小表，产生不必要 shuffle。
3. 用 RDD 实现本可用 SQL 表达的聚合，失去优化器收益。

## 自测题

> [!QUESTION] RDD 与 DataFrame 的核心区别是什么？
> RDD 是无 schema 的函数式数据集；DataFrame 带 schema 并可被 Catalyst 优化器优化，列裁剪与谓词下推自动生效。

> [!QUESTION] 宽窄依赖如何影响 Stage 划分？
> 宽依赖（shuffle）切分 Stage，窄依赖可流水线执行；减少宽依赖能降低开销。

> [!QUESTION] 数据倾斜的常见解法有哪些？
> 广播小表避免 join shuffle、两阶段聚合、对热点 key 加盐打散。

> [!QUESTION] 为什么优先使用 DataFrame API？
> 它能享受 Catalyst 优化列裁剪、谓词下推与代价优化，而 RDD 手写逻辑无法被优化。
