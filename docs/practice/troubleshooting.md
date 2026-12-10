---
level: 深入
tags: [故障排查, 复盘, Flink, 数据质量]
summary: 大数据常见故障排查与复盘：积压、倾斜、Checkpoint 失败与数据不一致
---

# 常见故障排查与复盘

> [!ABSTRACT] 一句话版本
> - 大数据故障排查要按层定位：采集 → 存储 → 计算 → 服务，先缩小范围再深挖。
> - 流处理的高频问题集中在积压、倾斜、Checkpoint 失败与时间语义错误。
> - 复盘要把「发现、定位、根因、改进」沉淀为可复用的 runbook。

## 一、四类高频故障

| 现象 | 常见原因 | 排查路径 |
| --- | --- | --- |
| 消费积压持续增长 | 下游慢、并行度不足、倾斜 | 看 backPressure → busyTime → 倾斜 |
| Checkpoint 连续失败 | 反压、状态过大、存储故障 | 看时长趋势 → 状态大小 → 存储可用性 |
| 数据结果不一致 | 时间语义、重复写入、口径不同 | 查 Watermark → Sink 语义 → 分层口径 |
| 任务频繁重启 | 资源不足、OOM、依赖抖动 | 看重启原因 → 资源 limit → GC 日志 |

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：从发现到复盘的故障处理闭环">
<rect class="b1" x="20" y="60" width="140" height="44" rx="9"/>
<rect class="b2" x="185" y="60" width="140" height="44" rx="9"/>
<rect class="b3" x="350" y="60" width="140" height="44" rx="9"/>
<rect class="b5" x="515" y="60" width="140" height="44" rx="9"/>
<rect class="b1" x="680" y="60" width="70" height="44" rx="9"/>
<line class="l" x1="160" y1="82" x2="185" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="325" y1="82" x2="350" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="490" y1="82" x2="515" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="655" y1="82" x2="680" y2="82" marker-end="url(#arr)"/>
<text class="ts" x="90" y="73" text-anchor="middle" dominant-baseline="middle">发现</text>
<text class="ts" x="90" y="92" text-anchor="middle" dominant-baseline="middle">指标/告警</text>
<text class="ts" x="255" y="73" text-anchor="middle" dominant-baseline="middle">定范围</text>
<text class="ts" x="255" y="92" text-anchor="middle" dominant-baseline="middle">哪层哪算子</text>
<text class="ts" x="420" y="73" text-anchor="middle" dominant-baseline="middle">找瓶颈</text>
<text class="ts" x="420" y="92" text-anchor="middle" dominant-baseline="middle">反压/倾斜</text>
<text class="ts" x="585" y="73" text-anchor="middle" dominant-baseline="middle">恢复</text>
<text class="ts" x="585" y="92" text-anchor="middle" dominant-baseline="middle">回滚/扩容</text>
<text class="ts" x="715" y="73" text-anchor="middle" dominant-baseline="middle">复盘</text>
<text class="ts" x="715" y="92" text-anchor="middle" dominant-baseline="middle">沉淀</text>
<rect class="bg" x="20" y="178" width="720" height="24" rx="7"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">先恢复服务再查根因，复盘沉淀为平台能力</text>
</svg>
<figcaption>图 1：从发现到复盘的故障处理闭环</figcaption>
</figure>

## 二、排查方法论

1. **定范围**：先确认是哪一层、哪个作业、哪个算子。
2. **看趋势**：指标是突降还是缓慢劣化？突变多与发布/变更相关。
3. **找最慢**：沿数据流找瓶颈算子，优先处理倾斜与 IO。
4. **验证假设**：通过日志、Savepoint 回放、小流量复现验证。
5. **先恢复后根因**：紧急时先回滚/扩容恢复服务，再查根因。

<figure class="fig">
<svg viewBox="0 0 760 250" class="dg" role="img" aria-label="图 2：故障排查五步法，紧急时先恢复再查根因">
<text class="th" x="380" y="30" text-anchor="middle">出事时的顺序：先恢复，再找根因</text>
<rect class="b1" x="40" y="60" width="200" height="44" rx="9"/>
<text class="tb" x="140" y="78" text-anchor="middle" dominant-baseline="middle">① 定范围</text>
<text class="ts" x="140" y="94" text-anchor="middle" dominant-baseline="middle">哪层 / 哪个作业 / 哪个算子</text>
<line class="l" x1="240" y1="82" x2="265" y2="82" marker-end="url(#arr)"/>
<rect class="b2" x="265" y="60" width="200" height="44" rx="9"/>
<text class="tb" x="365" y="78" text-anchor="middle" dominant-baseline="middle">② 看趋势</text>
<text class="ts" x="365" y="94" text-anchor="middle" dominant-baseline="middle">突变多半跟发布有关</text>
<line class="l" x1="465" y1="82" x2="490" y2="82" marker-end="url(#arr)"/>
<rect class="b3" x="490" y="60" width="230" height="44" rx="9"/>
<text class="tb" x="605" y="78" text-anchor="middle" dominant-baseline="middle">③ 找最慢</text>
<text class="ts" x="605" y="94" text-anchor="middle" dominant-baseline="middle">沿数据流找瓶颈算子</text>
<line class="la" x1="605" y1="104" x2="605" y2="122" marker-end="url(#arr-a)"/>
<rect class="b4" x="490" y="122" width="230" height="44" rx="9"/>
<text class="tb" x="605" y="140" text-anchor="middle" dominant-baseline="middle">④ 验证假设</text>
<text class="ts" x="605" y="156" text-anchor="middle" dominant-baseline="middle">日志 / 回放 / 小流量复现</text>
<line class="la" x1="490" y1="144" x2="465" y2="144" marker-end="url(#arr-a)"/>
<rect class="b5" x="265" y="122" width="200" height="44" rx="9"/>
<text class="tb" x="365" y="140" text-anchor="middle" dominant-baseline="middle">⑤ 先恢复</text>
<text class="ts" x="365" y="156" text-anchor="middle" dominant-baseline="middle">回滚 / 扩容止血</text>
<line class="la" x1="265" y1="144" x2="240" y2="144" marker-end="url(#arr-a)"/>
<text class="ta" x="140" y="144" text-anchor="middle">再查根因</text>
<rect class="bg" x="40" y="186" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="204" text-anchor="middle" dominant-baseline="middle">紧急时第 5 步要提前做：先把服务恢复，根因可以事后慢慢查</text>
<text class="ts" x="380" y="224" text-anchor="middle" dominant-baseline="middle">但事后一定要真的去查——跳过根因的「恢复」会原样复发</text>
</svg>
<figcaption>图 2：五步有固定顺序，但第五步可以插队</figcaption>
</figure>

前四步有固定顺序，第五步可以插队：线上还在流血时，先回滚版本或扩容止血，别在故障现场纠结根因。

但插队之后一定要真的回来查。**跳过根因的"恢复"只是把问题推迟**，同样的故障会在下次流量高峰原样复发，而且那时现场证据已经没了。复盘时除了问"为什么会出",还要问"为什么监控没提前发现"——后者往往才是真正要补的东西。

## 三、复盘模板

- **时间线**：什么时候发现、什么时候定位、什么时候恢复。
- **影响面**：哪些数据、哪些用户、错误持续多久。
- **根因**：直接原因 + 系统性原因（为什么没被监控发现）。
- **改进**：监控补什么、告警怎么调、流程怎么改、是否写入 runbook。

> [!TIP] 复盘的价值
> 好的复盘不是追责，而是把一次故障变成平台的长期能力：告警更准、恢复更快、同类故障不再发生。

## 例子：把每次故障变成平台能力

一份填好的复盘，长这样。

**故障**：实时 GMV 大屏停更 47 分钟（14:03 到 14:50）。

| 时间 | 发生了什么 |
| --- | --- |
| 14:03 | 某个 TaskManager 所在节点磁盘写满，TM 退出 |
| 14:03 - 14:21 | 作业反复重启失败，新 TM 调度到同一节点又被写满 |
| 14:21 | 运营在群里问「大屏怎么不动了」 |
| 14:35 | 值班同学定位到磁盘问题 |
| 14:48 | 清理磁盘，作业恢复 |
| 14:50 | 追平积压，大屏正常 |

**影响**：大屏停更 47 分钟，下游无写入；数据未丢失，Checkpoint 完好。

**根因**：RocksDB 本地目录和系统盘共用，Checkpoint 临时文件累积未清理。

**为什么没早发现**：没有零吞吐告警，是业务方先发现的——前面那 18 分钟的「反复重启」里，监控完全沉默。

**改进项**（这一节是复盘的全部价值所在）：

| 改进 | Owner | 期限 | 怎么验收 |
| --- | --- | --- | --- |
| 加一条零吞吐持续 5 分钟的告警 | 张三 | 本周 | 手动停一次作业，看告警是否触发 |
| RocksDB 目录挪到独立数据盘 | 李四 | 下周 | 确认挂载点已分离 |
| 节点磁盘使用率超过 85% 告警 | 张三 | 本周 | 造一个测试文件触发一次 |
| runbook 增加「反复重启」排查小节 | 王五 | 两周 | 新人照着能在 10 分钟内定位 |

注意最后一列。**没有验收方式的改进项等于没有改进项**——「加强监控」「提高重视」这类结论，下一次同样的故障会原样再来一遍。

## 深化：先定范围再看趋势，先恢复服务再找根因

- 按层排查能快速缩小范围，避免盲目调参。
- 突变往往与变更相关，先查发布与配置。
- 复盘的产出是 runbook 与监控改进，而不是结论文档。

> [!TIP] 恢复优先不影响根因分析
> 保留现场（日志、Savepoint、指标快照）后再恢复，避免证据丢失。

## 进阶：从救火到少失火

衡量复盘有没有效果，不看写了多少字，看**同一类故障第二次发生时花了多久**：

<figure class="fig">
<svg viewBox="0 0 760 274" class="dg" role="img" aria-label="图 3：同类故障三次发生时恢复时长的下降">
<text class="th" x="380" y="28" text-anchor="middle">同一类故障，第三次应该只花两分钟</text>
<text class="ts" x="24" y="79" dominant-baseline="middle">第一次</text>
<rect class="b4" x="150" y="62" width="376" height="34" rx="7"/>
<text class="ts" x="338" y="79" text-anchor="middle" dominant-baseline="middle">47 分钟</text>
<text class="ta" x="545" y="84">靠人发现</text>
<text class="ts" x="24" y="123" dominant-baseline="middle">第二次</text>
<rect class="b2" x="150" y="106" width="96" height="34" rx="7"/>
<text class="ts" x="198" y="123" text-anchor="middle" dominant-baseline="middle">12 分钟</text>
<text class="ta" x="545" y="128">告警发现</text>
<text class="ts" x="24" y="167" dominant-baseline="middle">第三次</text>
<rect class="b3" x="150" y="150" width="16" height="34" rx="4"/>
<text class="ts" x="180" y="167" dominant-baseline="middle">2 分钟</text>
<text class="ta" x="545" y="172">自动预案</text>
<text class="ta" x="380" y="206" text-anchor="middle">复盘的产出不是结论，是下一次的 MTTR</text>
<rect class="bg" x="40" y="220" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="238" text-anchor="middle" dominant-baseline="middle">「加强监控」不是改进项，「零吞吐持续 5 分钟告警」才是</text>
<text class="ts" x="380" y="258" text-anchor="middle" dominant-baseline="middle">每条改进项都要能验收，否则下一次还是 47 分钟</text>
</svg>
<figcaption>图 3：衡量复盘的不是写了多少字，是同类故障第二次花了多久</figcaption>
</figure>

上面那次磁盘写满用了 47 分钟，其中 18 分钟是「没人知道出事了」，14 分钟是「不知道该查哪里」。这两段正好对应两类改进。

**监控补一条，省掉「发现」的时间。** 零吞吐持续 5 分钟就告警，18 分钟变成 5 分钟。这是最便宜的改进，而且立竿见影。

**runbook 加一节，省掉「定位」的时间。** 「作业反复重启」这个现象，下次按 runbook 走：看 TM 日志的退出原因、看节点磁盘、看 Checkpoint 目录大小。14 分钟变成 3 分钟。

**自动预案，连人都不用叫醒。** 磁盘使用率超阈值就自动清理过期的临时文件，或者直接给该节点打上污点不再调度新 Pod。这一步最贵，但做完之后这类故障的恢复时间接近于零——因为它根本不会升级成故障。

三类改进的优先级就是这个顺序：**先让它能被发现，再让它能被快速定位，最后才考虑自动化**。顺序反了很容易白做——在还没搞清楚故障模式的时候就写自动预案，预案本身往往成为下一次故障的原因。

最后一条，关于复盘的写法：**对事不对人**。时间线里写「14:21 运营发现」，而不是「值班同学 18 分钟没看监控」。这不是客气，是因为真正的问题是监控没报，而不是人没盯。一旦把问题归到人身上，改进项就会停在「加强值班」，而系统一点没变——下个月换个人值班，同样的故障照样来。

## 常见坑

1. 故障中反复调参数，却没先定位到具体算子。
2. 恢复后不保留现场，根因无法分析。
3. 复盘只写结论，没有监控与流程改进项。

## 自测题

> [!QUESTION] 大数据故障排查的基本顺序是什么？
> 定范围（哪层哪算子）→ 看趋势（突变还是劣化）→ 找瓶颈（反压/倾斜）→ 验证假设 → 先恢复后根因。

> [!QUESTION] Checkpoint 连续失败常见原因有哪些？
> 反压严重、状态过大、状态后端或存储故障；应看时长趋势、状态大小与存储可用性。

> [!QUESTION] 数据结果不一致应从哪些方面排查？
> 时间语义（Watermark）、Sink 写入语义（是否 upsert/2PC）、分层口径是否统一。

> [!QUESTION] 好的复盘应包含什么？
> 时间线、影响面、直接根因与系统性原因，以及监控/告警/流程的改进项并沉淀为 runbook。
