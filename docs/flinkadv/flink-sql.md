---
level: 进阶
tags: [Flink SQL, Table API, 动态表, CDC]
summary: Flink SQL 与 Table API：动态表、连续查询、CDC 与维表关联
---

# Flink SQL 与 Table API

> [!ABSTRACT] 一句话版本
> - Flink SQL 把流看成动态表，查询是连续查询，结果也是不断更新的动态表。
> - Table API 与 SQL 共用同一套 Catalog 与优化器，区别是编程风格。
> - CDC 接入 + 维表关联是 Flink SQL 在实时数仓中最常见的组合。

## 一、动态表与连续查询

传统 SQL 作用于静态表并返回固定结果；Flink SQL 作用于**动态表**：

- 输入表随数据到来不断变化。
- 查询是**连续查询**，永不结束，持续产出结果。
- 输出也是动态表：结果流可以是追加（append-only）或更新（changelog，含 UPDATE/DELETE）。

> [!NOTE] Changelog 模式
> 聚合结果往往是更新流（如 UV 变化），下游 Sink 必须支持 upsert（如 Kafka upsert、JDBC upsert、主键表），否则会出现重复记录。

<figure class="fig">
<svg viewBox="0 0 760 250" class="dg" role="img" aria-label="图 2：聚合查询的输出是带撤回的更新流">
<text class="th" x="380" y="30" text-anchor="middle">聚合结果是更新流，不是追加流</text>
<text class="ts" x="40" y="74" dominant-baseline="middle">输入</text>
<rect class="b1" x="110" y="58" width="130" height="30" rx="7"/>
<text class="tm" x="175" y="74" text-anchor="middle" dominant-baseline="middle">(A, 1)</text>
<rect class="b1" x="255" y="58" width="130" height="30" rx="7"/>
<text class="tm" x="320" y="74" text-anchor="middle" dominant-baseline="middle">(B, 1)</text>
<rect class="b1" x="400" y="58" width="130" height="30" rx="7"/>
<text class="tm" x="465" y="74" text-anchor="middle" dominant-baseline="middle">(A, 1)</text>
<text class="ts" x="560" y="74" dominant-baseline="middle">三条明细</text>
<text class="ts" x="40" y="134" dominant-baseline="middle">输出</text>
<rect class="b2" x="110" y="118" width="130" height="30" rx="7"/>
<text class="tm" x="175" y="134" text-anchor="middle" dominant-baseline="middle">+I (A, 1)</text>
<rect class="b2" x="255" y="118" width="130" height="30" rx="7"/>
<text class="tm" x="320" y="134" text-anchor="middle" dominant-baseline="middle">+I (B, 1)</text>
<rect class="b4" x="400" y="118" width="130" height="30" rx="7"/>
<text class="tm" x="465" y="134" text-anchor="middle" dominant-baseline="middle">-U (A, 1)</text>
<rect class="b4" x="545" y="118" width="130" height="30" rx="7"/>
<text class="tm" x="610" y="134" text-anchor="middle" dominant-baseline="middle">+U (A, 2)</text>
<text class="ts" x="690" y="134" dominant-baseline="middle">4 条</text>
<text class="ts" x="380" y="168" text-anchor="middle">A 的计数从 1 变成 2，要先撤回旧值再发新值</text>
<rect class="bg" x="40" y="186" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="204" text-anchor="middle" dominant-baseline="middle">所以 Sink 必须支持 upsert（有主键），否则 -U/+U 会变成两条重复记录</text>
<text class="ts" x="380" y="224" text-anchor="middle" dominant-baseline="middle">判断方法：查询里有没有聚合或去重——有，输出就是 changelog</text>
</svg>
<figcaption>图 2：三条输入变成四条输出，多出来的那条是撤回</figcaption>
</figure>

图里三条输入变成了四条输出，多出来的那条是**撤回**（`-U`）。A 的计数从 1 变成 2，Flink 不能只发一条新值，必须先撤回旧值再发新值，下游才能算对。

判断一个查询输出的是追加流还是更新流，看一个点就够了：**有没有聚合或去重**。`SELECT * FROM t WHERE ...` 是追加流，`GROUP BY` / `COUNT DISTINCT` / `ROW_NUMBER` 去重都是更新流。是更新流，Sink 就必须有主键并支持 upsert。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：Flink SQL 从 CDC 到 Upsert Sink 的典型链路">
<rect class="b1" x="20" y="60" width="150" height="42" rx="9"/>
<rect class="b2" x="195" y="60" width="150" height="42" rx="9"/>
<rect class="b3" x="370" y="60" width="150" height="42" rx="9"/>
<rect class="b5" x="545" y="60" width="195" height="42" rx="9"/>
<line class="l" x1="170" y1="81" x2="195" y2="81" marker-end="url(#arr)"/>
<line class="l" x1="345" y1="81" x2="370" y2="81" marker-end="url(#arr)"/>
<line class="l" x1="520" y1="81" x2="545" y2="81" marker-end="url(#arr)"/>
<text class="ts" x="95" y="72" text-anchor="middle" dominant-baseline="middle">CDC 源表</text>
<text class="ts" x="95" y="91" text-anchor="middle" dominant-baseline="middle">动态表</text>
<text class="ts" x="270" y="72" text-anchor="middle" dominant-baseline="middle">连续查询</text>
<text class="ts" x="270" y="91" text-anchor="middle" dominant-baseline="middle">SQL 逻辑</text>
<text class="ts" x="445" y="72" text-anchor="middle" dominant-baseline="middle">结果表</text>
<text class="ts" x="445" y="91" text-anchor="middle" dominant-baseline="middle">changelog</text>
<text class="ts" x="642" y="72" text-anchor="middle" dominant-baseline="middle">Upsert Sink</text>
<text class="ts" x="642" y="91" text-anchor="middle" dominant-baseline="middle">主键表</text>
<rect class="bg" x="20" y="178" width="720" height="24" rx="7"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">结果是更新流时，下游必须支持 upsert</text>
</svg>
<figcaption>图 1：Flink SQL 从 CDC 到 Upsert Sink 的典型链路</figcaption>
</figure>

## 二、典型 SQL 能力

| 能力 | 说明 | 场景 |
| --- | --- | --- |
| 窗口 TVF | TUMBLE/HOP/SESSION 表函数 | 时间窗口聚合 |
| 维表 JOIN | 流表与维度表关联 | 补商品名、用户信息 |
| Temporal Table | 按时间版本关联维表 | 关联历史快照 |
| MATCH_RECOGNIZE | SQL 版 CEP | 序列模式识别 |
| CDC Connector | 捕获数据库变更 | 实时入仓 |

时态表（Temporal Table）关联解决「用哪个时刻的维表数据」问题，避免维表更新导致历史结果被重算。

## 三、实践注意点

- 明确结果流是 append 还是 changelog，选对 Sink（upsert-Kafka / 主键表）。
- 维表关联要考虑缓存与异步 IO，避免每条记录查一次外部库。
- SQL 的 Watermark 通过 `WATERMARK FOR` 声明，语义与 DataStream 一致。

## 例子：先判结果流类型，再选 Sink，最后处理维表与时间

同一张订单表，三条 SQL，结果流的类型完全不同：

```sql
-- A：追加流（append-only）
SELECT user_id, amount FROM orders WHERE amount > 100;

-- B：更新流（撤回），没有主键
SELECT city, sum(amount) FROM orders GROUP BY city;

-- C：更新流（upsert），GROUP BY 的键就是主键
SELECT user_id, max(amount) FROM orders GROUP BY user_id;
```

然后才轮到选 Sink，因为 Sink 能不能接，取决于上面这个类型：

| 结果流 | 普通 kafka | upsert-kafka | JDBC（有主键） |
| --- | --- | --- | --- |
| A 追加 | 可以 | 可以 | 可以 |
| B 撤回 | **不行** | 不行，没有主键 | 不行 |
| C 更新 | **不行** | 可以 | 可以 |

B 和 C 写普通 Kafka 会在编译期就报错，大意是「这个 Sink 不支持消费更新消息」。很多人第一反应是去查 Kafka 配置，其实问题在 SQL 这一侧：**是查询产生了更新流，不是 Sink 坏了**。

两条出路：给结果定义主键改用 `upsert-kafka`，或者把 changelog 原样序列化出去让下游自己处理。

维表 join 是第三个坑。写成普通 join 时，Flink 会把维表也当成一条流，整张表进状态并永久保留；维表 100 万行就是 100 万条状态，而且维表更新后历史结果不会回溯。正确写法是 lookup join：

```sql
JOIN dim_user FOR SYSTEM_TIME AS OF o.proc_time AS u ON o.user_id = u.id
```

它在每条数据到来时去维表查一次（可配缓存），不进状态——语义是「用当时的维表值」，这通常也正是业务想要的。

## 深化：流是动态表，查询是连续查询，结果可能是更新流

- 先判断结果是否 upsert，再选 Sink，否则数据会重复。
- 维表关联要管理缓存与异步 IO，避免成为瓶颈。
- 时态表关联解决历史一致性，比普通 JOIN 更适合维表变更场景。

> [!TIP] Flink SQL 不等于离线 SQL
> 它永不结束、持续输出，且有时间与状态语义，拿离线 SQL 经验直接套用会出错。

## 进阶：一条 GROUP BY，下游要收到几条消息

撤回流的代价常被低估。`GROUP BY city` 这样的聚合，每来一条新数据都要修正之前发出去的结果，而修正的方式是**先撤回旧值，再发送新值**：

<figure class="fig">
<svg viewBox="0 0 760 284" class="dg" role="img" aria-label="图 3：撤回流下三条输入放大成四条输出">
<text class="th" x="380" y="28" text-anchor="middle">一条输入，下游可能收到两条消息</text>
<rect class="b1" x="60" y="62" width="200" height="28" rx="7"/>
<text class="ts" x="160" y="76" text-anchor="middle" dominant-baseline="middle">订单 1 · 北京 100</text>
<rect class="b1" x="60" y="100" width="200" height="28" rx="7"/>
<text class="ts" x="160" y="114" text-anchor="middle" dominant-baseline="middle">订单 2 · 北京 150</text>
<rect class="b1" x="60" y="138" width="200" height="28" rx="7"/>
<text class="ts" x="160" y="152" text-anchor="middle" dominant-baseline="middle">订单 3 · 上海 80</text>
<line class="la" x1="260" y1="110" x2="296" y2="114" marker-end="url(#arr-a)"/>
<rect class="b5" x="300" y="84" width="140" height="70" rx="9"/>
<text class="ts" x="370" y="108" text-anchor="middle" dominant-baseline="middle">GROUP BY city</text>
<text class="ts" x="370" y="132" text-anchor="middle" dominant-baseline="middle">撤回模式</text>
<line class="la" x1="440" y1="114" x2="476" y2="114" marker-end="url(#arr-a)"/>
<rect class="b3" x="480" y="60" width="240" height="28" rx="7"/>
<text class="ts" x="600" y="74" text-anchor="middle" dominant-baseline="middle">+I 北京 100</text>
<rect class="b4" x="480" y="96" width="240" height="28" rx="7"/>
<text class="ts" x="600" y="110" text-anchor="middle" dominant-baseline="middle">-U 北京 100 撤回</text>
<rect class="b3" x="480" y="132" width="240" height="28" rx="7"/>
<text class="ts" x="600" y="146" text-anchor="middle" dominant-baseline="middle">+U 北京 250</text>
<rect class="b3" x="480" y="168" width="240" height="28" rx="7"/>
<text class="ts" x="600" y="182" text-anchor="middle" dominant-baseline="middle">+I 上海 80</text>
<text class="ta" x="380" y="216" text-anchor="middle">3 条输入变成 4 条输出，下游写入压力接近翻倍</text>
<rect class="bg" x="40" y="230" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="248" text-anchor="middle" dominant-baseline="middle">有主键就走 upsert 语义，一个 key 只发一条最新值</text>
<text class="ts" x="380" y="268" text-anchor="middle" dominant-baseline="middle">没主键的聚合只能走撤回流，Sink 必须能消费更新消息</text>
</svg>
<figcaption>图 3：省掉的那条 -U，就是 upsert 比撤回便宜的地方</figcaption>
</figure>

3 条输入变成 4 条输出。数据越多、同一个 key 被更新得越频繁，放大比例越接近 2 倍——下游要承受的是双倍写入量，以及「同一个 key 反复被改」的压力。

能不能只发一条？能，前提是**下游认主键**。`upsert-kafka` 和带主键的 JDBC Sink 走的是 upsert 语义：同一个 key 只发最新值，收到的人按主键覆盖，省掉的正是那条 `-U`。

所以这里有一个递进的判断：

1. 查询产生的是追加流还是更新流？看有没有聚合、有没有可能修改已经发出的结果。
2. 如果是更新流，结果有没有明确的主键？有就走 upsert，消息量直接少一半。
3. 两者都没有，就只能用撤回流，并且要确认下游能正确处理 `-U`——不少存储会把它当成一条普通插入，结果是数字越算越大，而且没有任何报错。

> [!TIP] mini-batch 能压掉一部分放大
> 开启 `table.exec.mini-batch`，Flink 会把一小段时间内对同一个 key 的多次更新合并成一次再输出。对热点 key 多的聚合，这个开关常常比加并行度管用得多。

## 常见坑

1. 把聚合更新流写进 append-only Sink，产生大量重复记录。
2. 维表关联同步查库，吞吐被外部数据库拖垮。
3. 忘记声明 Watermark，窗口一直不触发。

## 自测题

> [!QUESTION] 什么是动态表与连续查询？
> 动态表是随时间变化的表，连续查询在其上运行且永不结束，持续产出更新的结果表。

> [!QUESTION] 为什么聚合结果需要 upsert Sink？
> 聚合结果是更新流（同一 key 会反复更新），若写入 append-only Sink 会产生重复记录。

> [!QUESTION] 时态表关联解决什么问题？
> 按业务时间关联维表的历史版本，避免维表后续更新导致历史结果被重算或关联错误。

> [!QUESTION] Flink SQL 中 Watermark 如何声明？
> 在建表 DDL 中用 WATERMARK FOR 语句声明时间属性与延迟策略，语义与 DataStream API 一致。
