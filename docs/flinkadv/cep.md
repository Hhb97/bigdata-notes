---
level: 进阶
tags: [Flink, CEP, 复杂事件, 模式匹配]
summary: CEP 复杂事件处理：模式定义、匹配策略与超时处理
---

# CEP 复杂事件处理

> [!ABSTRACT] 一句话版本
> - CEP 用于在事件流中识别序列模式，如「登录后 5 分钟内连续 3 次密码错误」。
> - 模式由一系列条件与量词组成，匹配结果按严格/宽松/非确定连续性策略产出。
> - CEP 依赖状态保存部分匹配，状态随模式复杂度增长，需要控制超时与规模。

## 一、典型应用场景

- 风控：短时间多次失败登录后成功。
- 运维：告警风暴（N 分钟内同类告警超过阈值）。
- 用户行为：浏览 → 加购 → 未支付的路径识别。
- IoT：设备温度持续上升且未收到心跳。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：CEP 从事件流到模式结果的链路">
<rect class="b1" x="20" y="60" width="150" height="42" rx="9"/>
<rect class="b2" x="195" y="60" width="150" height="42" rx="9"/>
<rect class="b3" x="370" y="60" width="150" height="42" rx="9"/>
<rect class="b5" x="545" y="60" width="195" height="42" rx="9"/>
<line class="l" x1="170" y1="81" x2="195" y2="81" marker-end="url(#arr)"/>
<line class="l" x1="345" y1="81" x2="370" y2="81" marker-end="url(#arr)"/>
<line class="l" x1="520" y1="81" x2="545" y2="81" marker-end="url(#arr)"/>
<text class="ts" x="95" y="72" text-anchor="middle" dominant-baseline="middle">事件流</text>
<text class="ts" x="95" y="91" text-anchor="middle" dominant-baseline="middle">按 key 分区</text>
<text class="ts" x="270" y="72" text-anchor="middle" dominant-baseline="middle">模式匹配</text>
<text class="ts" x="270" y="91" text-anchor="middle" dominant-baseline="middle">状态保存部分匹配</text>
<text class="ts" x="445" y="72" text-anchor="middle" dominant-baseline="middle">时间约束</text>
<text class="ts" x="445" y="91" text-anchor="middle" dominant-baseline="middle">within</text>
<text class="ts" x="642" y="72" text-anchor="middle" dominant-baseline="middle">匹配结果</text>
<text class="ts" x="642" y="91" text-anchor="middle" dominant-baseline="middle">告警/画像</text>
<rect class="bg" x="20" y="178" width="720" height="24" rx="7"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">时间约束与状态控制是生产可用性的关键</text>
</svg>
<figcaption>图 1：CEP 从事件流到模式结果的链路</figcaption>
</figure>

## 二、模式定义要素

| 要素 | 说明 |
| --- | --- |
| Pattern | 定义事件条件（如 event.name = 'login_fail'） |
| 量词 | times(n)、times(n, m)、oneOrMore、optional |
| 连续性 | 严格（相邻）、宽松（允许中间事件）、非确定 |
| 时间约束 | within(Time.minutes(5)) 限定整个模式时间窗 |
| 匹配后策略 | 跳过到下一个、从当前继续等 |

> [!TIP] 连续性的选择
> 严格连续要求事件紧邻，最精确但容易漏；宽松连续允许中间有其他事件，召回高但需下游过滤误报。

<figure class="fig">
<svg viewBox="0 0 760 270" class="dg" role="img" aria-label="图 2：严格连续与宽松连续在同一事件流上的匹配差别">
<text class="th" x="380" y="30" text-anchor="middle">严格连续与宽松连续，匹配结果不一样</text>
<text class="ts" x="40" y="74" dominant-baseline="middle">事件流</text>
<rect class="b1" x="110" y="58" width="100" height="30" rx="7"/>
<text class="ts" x="160" y="74" text-anchor="middle" dominant-baseline="middle">fail</text>
<rect class="b1" x="220" y="58" width="100" height="30" rx="7"/>
<text class="ts" x="270" y="74" text-anchor="middle" dominant-baseline="middle">fail</text>
<rect class="b4" x="330" y="58" width="100" height="30" rx="7"/>
<text class="ts" x="380" y="74" text-anchor="middle" dominant-baseline="middle">logout</text>
<rect class="b1" x="440" y="58" width="100" height="30" rx="7"/>
<text class="ts" x="490" y="74" text-anchor="middle" dominant-baseline="middle">fail</text>
<rect class="b2" x="550" y="58" width="100" height="30" rx="7"/>
<text class="ts" x="600" y="74" text-anchor="middle" dominant-baseline="middle">success</text>
<text class="ts" x="40" y="110" dominant-baseline="middle">模式：fail+ → success</text>
<text class="ts" x="40" y="150" dominant-baseline="middle">严格连续</text>
<text class="ts" x="200" y="150" dominant-baseline="middle">logout 打断了前两次</text>
<rect class="b3" x="440" y="138" width="210" height="24" rx="6"/>
<text class="ts" x="545" y="150" text-anchor="middle" dominant-baseline="middle">只匹配到 1 次 fail</text>
<text class="ts" x="40" y="190" dominant-baseline="middle">宽松连续</text>
<rect class="b5" x="110" y="178" width="540" height="24" rx="6"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">跳过 logout，匹配到 3 次 fail</text>
<rect class="bg" x="40" y="214" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="232" text-anchor="middle" dominant-baseline="middle">严格连续精确但容易漏，宽松连续召回高但要下游过滤误报</text>
<text class="ts" x="380" y="252" text-anchor="middle" dominant-baseline="middle">风控场景通常用宽松连续——用户中间刷个页面不该中断失败序列</text>
</svg>
<figcaption>图 2：中间那个 logout 算不算打断，决定了匹配结果</figcaption>
</figure>

同一条事件流、同一个模式，连续性选得不同，结果差很远：严格连续下中间那个 `logout` 把前两次失败打断了，只能匹配到 1 次；宽松连续会跳过它，匹配到 3 次。

**风控场景通常用宽松连续**——用户在两次登录失败之间刷个页面是很正常的事，不该让它中断失败序列。代价是会多出一些误报，要靠下游规则再过一遍。

## 三、超时与状态控制

`within` 限定模式最长持续时间，超时后触发超时函数（如「超时未支付」）。没有时间边界的模式会让部分匹配状态无限增长——生产环境必须给模式加时间约束。

部分匹配保存在状态中，复杂模式（多量词、多分支）会显著放大状态量，需评估 key 基数与峰值流量。

## 例子：模式、连续性、时间约束三者决定 CEP 的正确性与成本

生产使用前先评估状态规模与误报率。

## 深化：模式定义事件序列，连续性决定松紧，时间约束控制状态

- CEP 的价值是从「事件」识别「行为」，比单条规则表达力强。
- 宽松连续召回高但误报多，严格连续精确但易漏。
- 没有 within 的模式会让部分匹配状态无限增长。

> [!TIP] CEP 不是 SQL 的替代品
> 简单过滤聚合用 SQL 更高效，CEP 适合跨事件的序列模式。

## 常见坑

1. 模式不加时间约束，部分匹配状态无限增长。
2. 把宽松连续用于高风险风控，误报激增。
3. CEP 与窗口混淆：CEP 关注序列顺序，窗口关注时间分桶。

## 自测题

> [!QUESTION] CEP 适合解决什么问题？
> 识别事件序列模式，如风控的连续失败登录、运维告警风暴、用户行为路径与 IoT 异常序列。

> [!QUESTION] 严格连续与宽松连续有什么区别？
> 严格连续要求事件紧邻、精度高但易漏；宽松连续允许中间事件，召回高但需过滤误报。

> [!QUESTION] 为什么 CEP 模式必须加时间约束？
> within 限定模式最长持续时间，超时清理部分匹配状态，否则状态会随流量无限增长。

> [!QUESTION] CEP 与窗口的区别是什么？
> 窗口按时间把流切成桶做聚合；CEP 关注事件之间的顺序与时序关系，识别行为模式。
