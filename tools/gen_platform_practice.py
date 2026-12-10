#!/usr/bin/env python3
"""平台与实战：调度、K8s、监控、实时数仓、E2E 案例、故障排查，共 6 篇。"""
from pagegen import write, fig

# 页内第二张图：手写 SVG（pagegen.fig 只支持单行方块流程图）。
# 注意 <figure> 内部不能有空行，check.py 会校验。
FIG_TENANCY = '''<figure class="fig">
<svg viewBox="0 0 760 240" class="dg" role="img" aria-label="图 2：YARN 队列与 Kubernetes 命名空间两种多租户隔离模型">
<text class="th" x="380" y="30" text-anchor="middle">多租户隔离：YARN 靠队列，K8s 靠命名空间</text>
<rect class="bg" x="40" y="56" width="330" height="120" rx="10"/>
<text class="th" x="205" y="76" text-anchor="middle">YARN</text>
<rect class="b1" x="60" y="90" width="290" height="30" rx="7"/>
<text class="ts" x="205" y="105" text-anchor="middle" dominant-baseline="middle">ResourceManager 全局分配</text>
<rect class="b2" x="60" y="126" width="135" height="30" rx="7"/>
<text class="ts" x="127" y="141" text-anchor="middle" dominant-baseline="middle">队列 prod</text>
<rect class="b2" x="215" y="126" width="135" height="30" rx="7"/>
<text class="ts" x="282" y="141" text-anchor="middle" dominant-baseline="middle">队列 dev</text>
<text class="ta" x="205" y="168" text-anchor="middle">容量/公平调度</text>
<rect class="bg" x="390" y="56" width="330" height="120" rx="10"/>
<text class="th" x="555" y="76" text-anchor="middle">Kubernetes</text>
<rect class="b3" x="410" y="90" width="290" height="30" rx="7"/>
<text class="ts" x="555" y="105" text-anchor="middle" dominant-baseline="middle">Pod 为最小调度单元</text>
<rect class="b4" x="410" y="126" width="135" height="30" rx="7"/>
<text class="ts" x="477" y="141" text-anchor="middle" dominant-baseline="middle">ns + Quota</text>
<rect class="b4" x="565" y="126" width="135" height="30" rx="7"/>
<text class="ts" x="632" y="141" text-anchor="middle" dominant-baseline="middle">ns + Quota</text>
<text class="ta" x="555" y="168" text-anchor="middle">声明式、可滚动升级</text>
<rect class="bg" x="40" y="186" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="204" text-anchor="middle" dominant-baseline="middle">YARN 的强项是成熟的多租户队列与容量保证，适合共享大集群</text>
<text class="ts" x="380" y="224" text-anchor="middle" dominant-baseline="middle">K8s 的强项是弹性与统一生态，但本地盘和长运行作业要额外设计</text>
</svg>
<figcaption>图 2：两种隔离单位不同，多租户能力也就落在不同的层上</figcaption>
</figure>'''

FIG_DEPLOY_MODES = '''<figure class="fig">
<svg viewBox="0 0 760 250" class="dg" role="img" aria-label="图 2：Session、Per-Job 与 Application 三种部署模式的差别">
<text class="th" x="380" y="30" text-anchor="middle">三种部署模式：JobGraph 在哪里生成</text>
<rect class="bg" x="40" y="56" width="220" height="140" rx="10"/>
<text class="th" x="150" y="76" text-anchor="middle">Session</text>
<rect class="b1" x="60" y="90" width="180" height="28" rx="6"/>
<text class="ts" x="150" y="104" text-anchor="middle" dominant-baseline="middle">Client 生成图</text>
<line class="la" x1="150" y1="118" x2="150" y2="132" marker-end="url(#arr-a)"/>
<rect class="b2" x="60" y="132" width="180" height="28" rx="6"/>
<text class="ts" x="150" y="146" text-anchor="middle" dominant-baseline="middle">共享 JM / 多作业</text>
<text class="ts" x="150" y="176" text-anchor="middle">隔离最差，起得最快</text>
<rect class="bg" x="270" y="56" width="220" height="140" rx="10"/>
<text class="th" x="380" y="76" text-anchor="middle">Per-Job</text>
<rect class="b1" x="290" y="90" width="180" height="28" rx="6"/>
<text class="ts" x="380" y="104" text-anchor="middle" dominant-baseline="middle">Client 生成图</text>
<line class="la" x1="380" y1="118" x2="380" y2="132" marker-end="url(#arr-a)"/>
<rect class="b3" x="290" y="132" width="180" height="28" rx="6"/>
<text class="ts" x="380" y="146" text-anchor="middle" dominant-baseline="middle">独占 JM / 单作业</text>
<text class="ts" x="380" y="176" text-anchor="middle">隔离好，Client 负担重</text>
<rect class="bg" x="500" y="56" width="220" height="140" rx="10"/>
<text class="th" x="610" y="76" text-anchor="middle">Application</text>
<rect class="b5" x="520" y="90" width="180" height="28" rx="6"/>
<text class="ts" x="610" y="104" text-anchor="middle" dominant-baseline="middle">JM 内生成图</text>
<line class="la" x1="610" y1="118" x2="610" y2="132" marker-end="url(#arr-a)"/>
<rect class="b3" x="520" y="132" width="180" height="28" rx="6"/>
<text class="ts" x="610" y="146" text-anchor="middle" dominant-baseline="middle">独占 JM / 单应用</text>
<text class="ta" x="610" y="176" text-anchor="middle">生产推荐</text>
<rect class="bg" x="40" y="206" width="680" height="42" rx="9"/>
<text class="ts" x="380" y="222" text-anchor="middle" dominant-baseline="middle">Application 模式把 main 放进 JM 执行，Client 不再需要本地依赖</text>
<text class="ts" x="380" y="240" text-anchor="middle" dominant-baseline="middle">这消掉了「本地能提交、CI 上提交失败」这类环境差异问题</text>
</svg>
<figcaption>图 2：差别就在第一个框——图在客户端生成，还是在集群里生成</figcaption>
</figure>'''

FIG_ALERT_RUNBOOK = '''<figure class="fig">
<svg viewBox="0 0 760 260" class="dg" role="img" aria-label="图 2：四类常见告警各自的第一排查步骤与常见根因">
<text class="th" x="380" y="30" text-anchor="middle">每条告警都要能回答：第一步看哪里</text>
<text class="ts" x="130" y="62" text-anchor="middle">告警</text>
<text class="ts" x="350" y="62" text-anchor="middle">第一步看</text>
<text class="ts" x="600" y="62" text-anchor="middle">常见根因</text>
<rect class="b4" x="40" y="76" width="180" height="30" rx="6"/>
<text class="ts" x="130" y="91" text-anchor="middle" dominant-baseline="middle">consumer lag 增长</text>
<line class="la" x1="220" y1="91" x2="240" y2="91" marker-end="url(#arr-a)"/>
<rect class="b2" x="240" y="76" width="220" height="30" rx="6"/>
<text class="ts" x="350" y="91" text-anchor="middle" dominant-baseline="middle">backPressure 面板</text>
<line class="la" x1="460" y1="91" x2="480" y2="91" marker-end="url(#arr-a)"/>
<rect class="b1" x="480" y="76" width="240" height="30" rx="6"/>
<text class="ts" x="600" y="91" text-anchor="middle" dominant-baseline="middle">下游慢 / 并行度不足 / 倾斜</text>
<rect class="b4" x="40" y="112" width="180" height="30" rx="6"/>
<text class="ts" x="130" y="127" text-anchor="middle" dominant-baseline="middle">Checkpoint 失败</text>
<line class="la" x1="220" y1="127" x2="240" y2="127" marker-end="url(#arr-a)"/>
<rect class="b2" x="240" y="112" width="220" height="30" rx="6"/>
<text class="ts" x="350" y="127" text-anchor="middle" dominant-baseline="middle">时长趋势 + 状态大小</text>
<line class="la" x1="460" y1="127" x2="480" y2="127" marker-end="url(#arr-a)"/>
<rect class="b1" x="480" y="112" width="240" height="30" rx="6"/>
<text class="ts" x="600" y="127" text-anchor="middle" dominant-baseline="middle">反压 / 状态过大 / 存储故障</text>
<rect class="b4" x="40" y="148" width="180" height="30" rx="6"/>
<text class="ts" x="130" y="163" text-anchor="middle" dominant-baseline="middle">Watermark 不推进</text>
<line class="la" x1="220" y1="163" x2="240" y2="163" marker-end="url(#arr-a)"/>
<rect class="b2" x="240" y="148" width="220" height="30" rx="6"/>
<text class="ts" x="350" y="163" text-anchor="middle" dominant-baseline="middle">Source 各分区水位</text>
<line class="la" x1="460" y1="163" x2="480" y2="163" marker-end="url(#arr-a)"/>
<rect class="b1" x="480" y="148" width="240" height="30" rx="6"/>
<text class="ts" x="600" y="163" text-anchor="middle" dominant-baseline="middle">空闲分区 / 数据断流</text>
<rect class="b4" x="40" y="184" width="180" height="30" rx="6"/>
<text class="ts" x="130" y="199" text-anchor="middle" dominant-baseline="middle">作业频繁重启</text>
<line class="la" x1="220" y1="199" x2="240" y2="199" marker-end="url(#arr-a)"/>
<rect class="b2" x="240" y="184" width="220" height="30" rx="6"/>
<text class="ts" x="350" y="199" text-anchor="middle" dominant-baseline="middle">重启原因 + GC 日志</text>
<line class="la" x1="460" y1="199" x2="480" y2="199" marker-end="url(#arr-a)"/>
<rect class="b1" x="480" y="184" width="240" height="30" rx="6"/>
<text class="ts" x="600" y="199" text-anchor="middle" dominant-baseline="middle">资源不足 / OOM / 依赖抖动</text>
<rect class="bg" x="40" y="222" width="680" height="32" rx="9"/>
<text class="ts" x="380" y="238" text-anchor="middle" dominant-baseline="middle">没有 runbook 的告警等于噪音：响半夜也没人知道第一步该做什么</text>
</svg>
<figcaption>图 2：告警的价值不在于响，在于响了知道去哪看</figcaption>
</figure>'''

FIG_DIM_JOIN = '''<figure class="fig">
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
</figure>'''

FIG_CRASH_POINTS = '''<figure class="fig">
<svg viewBox="0 0 760 250" class="dg" role="img" aria-label="图 2：两阶段提交过程中三个崩溃时间点的恢复行为">
<text class="th" x="380" y="30" text-anchor="middle">在哪一刻崩溃，决定了恢复怎么做</text>
<rect class="b1" x="40" y="62" width="150" height="36" rx="8"/>
<text class="ts" x="115" y="80" text-anchor="middle" dominant-baseline="middle">写 Kafka 事务</text>
<line class="l" x1="190" y1="80" x2="215" y2="80" marker-end="url(#arr)"/>
<rect class="b2" x="215" y="62" width="150" height="36" rx="8"/>
<text class="ts" x="290" y="80" text-anchor="middle" dominant-baseline="middle">Checkpoint 完成</text>
<line class="l" x1="365" y1="80" x2="390" y2="80" marker-end="url(#arr)"/>
<rect class="b3" x="390" y="62" width="150" height="36" rx="8"/>
<text class="ts" x="465" y="80" text-anchor="middle" dominant-baseline="middle">提交事务</text>
<line class="l" x1="540" y1="80" x2="565" y2="80" marker-end="url(#arr)"/>
<rect class="b5" x="565" y="62" width="155" height="36" rx="8"/>
<text class="ts" x="642" y="80" text-anchor="middle" dominant-baseline="middle">下游可见</text>
<line class="ld" x1="205" y1="98" x2="205" y2="128"/>
<rect class="b4" x="120" y="128" width="170" height="30" rx="7"/>
<text class="ts" x="205" y="143" text-anchor="middle" dominant-baseline="middle">① 崩在这</text>
<text class="ts" x="205" y="174" text-anchor="middle">事务未提交，回滚即可</text>
<line class="ld" x1="380" y1="98" x2="380" y2="128"/>
<rect class="b4" x="300" y="128" width="170" height="30" rx="7"/>
<text class="ts" x="385" y="143" text-anchor="middle" dominant-baseline="middle">② 崩在这</text>
<text class="ts" x="385" y="174" text-anchor="middle">重放后重新提交</text>
<line class="ld" x1="555" y1="98" x2="555" y2="128"/>
<rect class="b4" x="480" y="128" width="170" height="30" rx="7"/>
<text class="ts" x="565" y="143" text-anchor="middle" dominant-baseline="middle">③ 崩在这</text>
<text class="ts" x="565" y="174" text-anchor="middle">已提交，不会重复</text>
<rect class="bg" x="40" y="194" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="212" text-anchor="middle" dominant-baseline="middle">关键是 Flink 用 Checkpoint id 识别未完成事务：恢复时先清理再重放</text>
<text class="ts" x="380" y="232" text-anchor="middle" dominant-baseline="middle">未提交的事务数据对下游始终不可见，所以三种情况都不会产生重复</text>
</svg>
<figcaption>图 2：三个时间点崩，恢复动作不同，但结果都是不重不漏</figcaption>
</figure>'''

FIG_TROUBLESHOOT_FLOW = '''<figure class="fig">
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
</figure>'''

FIG_RESOURCE_MODEL = '''<figure class="fig">
<svg viewBox="0 0 760 308" class="dg" role="img" aria-label="图 3：YARN Container 与 Kubernetes Pod 资源模型语义差异">
<text class="th" x="380" y="28" text-anchor="middle">同样写 4 核 8 G，两边的含义不一样</text>
<rect class="bg" x="30" y="52" width="340" height="170" rx="10"/>
<text class="th" x="200" y="76" text-anchor="middle">YARN Container</text>
<text class="ts" x="200" y="106" text-anchor="middle">内存：超了直接 kill</text>
<text class="ts" x="200" y="130" text-anchor="middle">vcore：软约束，可以超用</text>
<text class="ts" x="200" y="154" text-anchor="middle">调度单位：队列与容量</text>
<text class="ts" x="200" y="178" text-anchor="middle">空闲时多用几个核没人管</text>
<text class="ta" x="200" y="204" text-anchor="middle">宽松，但隔离性弱</text>
<rect class="bg" x="390" y="52" width="340" height="170" rx="10"/>
<text class="th" x="560" y="76" text-anchor="middle">Kubernetes Pod</text>
<text class="ts" x="560" y="106" text-anchor="middle">内存：超 limit 才 OOMKill</text>
<text class="ts" x="560" y="130" text-anchor="middle">CPU：超 limit 被硬节流</text>
<text class="ts" x="560" y="154" text-anchor="middle">调度单位：节点与 QoS</text>
<text class="ts" x="560" y="178" text-anchor="middle">request 决定能不能调度上</text>
<text class="ta" x="560" y="204" text-anchor="middle">严格，但会悄悄变慢</text>
<text class="ta" x="380" y="240" text-anchor="middle">CPU 从软约束变成硬节流，是迁移后作业变慢的头号原因</text>
<rect class="bg" x="40" y="254" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="272" text-anchor="middle" dominant-baseline="middle">原来跑得好好的作业，搬过去延迟涨了一截，多半就是它</text>
<text class="ts" x="380" y="292" text-anchor="middle" dominant-baseline="middle">先把 CPU limit 放开，确认是不是节流，再谈别的调优</text>
</svg>
<figcaption>图 3：两边都叫「4 核」，一个是记账单位，一个是真闸门</figcaption>
</figure>'''

FIG_POD_EPHEMERAL = '''<figure class="fig">
<svg viewBox="0 0 760 306" class="dg" role="img" aria-label="图 3：Pod 重建时会消失的东西与必须外置的东西">
<text class="th" x="380" y="28" text-anchor="middle">Pod 随时会被重建，什么必须放在它外面</text>
<rect class="bg" x="30" y="52" width="330" height="165" rx="10"/>
<text class="th" x="195" y="76" text-anchor="middle">Pod 里面，重建即丢</text>
<text class="ts" x="195" y="106" text-anchor="middle">RocksDB 本地状态</text>
<text class="ts" x="195" y="130" text-anchor="middle">容器内的日志文件</text>
<text class="ts" x="195" y="154" text-anchor="middle">JM 内存里的作业图</text>
<text class="ts" x="195" y="178" text-anchor="middle">本地临时文件</text>
<text class="ta" x="195" y="202" text-anchor="middle">删一次就没了</text>
<rect class="bg" x="400" y="52" width="330" height="165" rx="10"/>
<text class="th" x="565" y="76" text-anchor="middle">Pod 外面，必须外置</text>
<text class="ts" x="565" y="106" text-anchor="middle">Checkpoint 到对象存储</text>
<text class="ts" x="565" y="130" text-anchor="middle">HA 元数据到 ConfigMap</text>
<text class="ts" x="565" y="154" text-anchor="middle">日志到采集系统</text>
<text class="ts" x="565" y="178" text-anchor="middle">指标到监控系统</text>
<text class="ta" x="565" y="202" text-anchor="middle">重建之后还在</text>
<text class="ta" x="380" y="238" text-anchor="middle">用 PVC 存 checkpoint，等于把可恢复性绑在一台机器上</text>
<rect class="bg" x="40" y="252" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="270" text-anchor="middle" dominant-baseline="middle">Pod 漂到别的节点，本地盘就不在了，恢复直接失败</text>
<text class="ts" x="380" y="290" text-anchor="middle" dominant-baseline="middle">判断标准只有一句：随便删一个 TM，作业能不能自己恢复</text>
</svg>
<figcaption>图 3：Pod 被重建不是故障，是常态——部署要按常态来设计</figcaption>
</figure>'''

FIG_LAG_TREND = '''<figure class="fig">
<svg viewBox="0 0 760 306" class="dg" role="img" aria-label="图 3：三种 lag 曲线与同一条阈值线的关系">
<text class="th" x="380" y="28" text-anchor="middle">同一条阈值线，三种曲线三种结论</text>
<rect class="bg" x="27" y="52" width="226" height="160" rx="10"/>
<text class="th" x="140" y="76" text-anchor="middle">高位但很平</text>
<line class="ld" x1="50" y1="130" x2="230" y2="130"/>
<line class="l" x1="52" y1="110" x2="112" y2="107"/>
<line class="l" x1="112" y1="107" x2="172" y2="111"/>
<line class="l" x1="172" y1="111" x2="230" y2="108"/>
<text class="ts" x="140" y="170" text-anchor="middle">一直在阈值之上</text>
<text class="ta" x="140" y="194" text-anchor="middle">但没有恶化</text>
<rect class="bg" x="267" y="52" width="226" height="160" rx="10"/>
<text class="th" x="380" y="76" text-anchor="middle">持续上涨</text>
<line class="ld" x1="290" y1="130" x2="470" y2="130"/>
<line class="l" x1="292" y1="148" x2="352" y2="134"/>
<line class="l" x1="352" y1="134" x2="412" y2="115"/>
<line class="l" x1="412" y1="115" x2="470" y2="96"/>
<text class="ts" x="380" y="170" text-anchor="middle">刚穿过阈值还在涨</text>
<text class="ta" x="380" y="194" text-anchor="middle">真问题</text>
<rect class="bg" x="507" y="52" width="226" height="160" rx="10"/>
<text class="th" x="620" y="76" text-anchor="middle">尖峰后回落</text>
<line class="ld" x1="530" y1="130" x2="710" y2="130"/>
<line class="l" x1="532" y1="145" x2="588" y2="144"/>
<line class="l" x1="588" y1="144" x2="610" y2="96"/>
<line class="l" x1="610" y1="96" x2="640" y2="142"/>
<line class="l" x1="640" y1="142" x2="710" y2="145"/>
<text class="ts" x="620" y="170" text-anchor="middle">十分钟就追平了</text>
<text class="ta" x="620" y="194" text-anchor="middle">一次抖动</text>
<text class="ta" x="380" y="238" text-anchor="middle">只看绝对值：第一种天天报，第三种报了没用，第二种报得太晚</text>
<rect class="bg" x="40" y="252" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="270" text-anchor="middle" dominant-baseline="middle">lag 的告警条件是「增长率为正且持续 N 分钟」，不是「大于某个数」</text>
<text class="ts" x="380" y="290" text-anchor="middle" dominant-baseline="middle">每条告警都要配持续时间，否则抖动会把真正的问题淹掉</text>
</svg>
<figcaption>图 3：绝对值告诉你落后多少，趋势才告诉你要不要管</figcaption>
</figure>'''

FIG_BACKFILL_STEPS = '''<figure class="fig">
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
</figure>'''

FIG_RECONCILE = '''<figure class="fig">
<svg viewBox="0 0 760 290" class="dg" role="img" aria-label="图 3：三个计数点两两对比定位丢数据的环节">
<text class="th" x="380" y="28" text-anchor="middle">三个计数，两两一比就知道哪一段丢了</text>
<rect class="b1" x="40" y="62" width="190" height="44" rx="8"/>
<text class="ts" x="135" y="78" text-anchor="middle" dominant-baseline="middle">源库变更数</text>
<text class="ts" x="135" y="96" text-anchor="middle" dominant-baseline="middle">binlog 条数</text>
<rect class="b3" x="285" y="62" width="190" height="44" rx="8"/>
<text class="ts" x="380" y="78" text-anchor="middle" dominant-baseline="middle">队列消息数</text>
<text class="ts" x="380" y="96" text-anchor="middle" dominant-baseline="middle">位点差值</text>
<rect class="b5" x="530" y="62" width="190" height="44" rx="8"/>
<text class="ts" x="625" y="78" text-anchor="middle" dominant-baseline="middle">结果表行数</text>
<text class="ts" x="625" y="96" text-anchor="middle" dominant-baseline="middle">去重后再数</text>
<line class="ld" x1="135" y1="106" x2="135" y2="120"/>
<line class="ld" x1="380" y1="106" x2="380" y2="120"/>
<rect class="bg" x="100" y="120" width="320" height="34" rx="8"/>
<text class="ts" x="260" y="137" text-anchor="middle" dominant-baseline="middle">源库对队列：差了就是采集段丢</text>
<line class="ld" x1="400" y1="154" x2="400" y2="164"/>
<line class="ld" x1="625" y1="106" x2="625" y2="164"/>
<rect class="bg" x="345" y="164" width="330" height="34" rx="8"/>
<text class="ts" x="510" y="181" text-anchor="middle" dominant-baseline="middle">队列对结果表：差了就是计算或写入丢</text>
<text class="ta" x="380" y="222" text-anchor="middle">两段都对得上，才算这条链真的没丢数据</text>
<rect class="bg" x="40" y="236" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="254" text-anchor="middle" dominant-baseline="middle">故障注入做完不对账，等于只验证了「作业能重启」</text>
<text class="ts" x="380" y="274" text-anchor="middle" dominant-baseline="middle">对账要在注入前后各做一次，比的是差值，不是绝对数</text>
</svg>
<figcaption>图 3：只比首尾只知道丢了多少，加一个中间点才知道丢在哪</figcaption>
</figure>'''

FIG_MTTR_DROP = '''<figure class="fig">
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
</figure>'''


def gen():
    write(
        'platform/scheduler', '进阶', ['YARN', 'Kubernetes', '资源调度', '大数据平台'],
        '资源调度：YARN 与 Kubernetes 的架构差异与大数据适配',
        '资源调度：YARN 与 Kubernetes',
        ['YARN 为 Hadoop 生态设计，以队列与资源容器为核心；Kubernetes 是通用容器编排平台。',
         'Flink/Spark 都能跑在两者之上，但资源模型与网络模型不同。',
         '云原生趋势下 Flink on K8s 越来越主流，但 YARN 在存量集群仍广泛。'],
        [
            ('## 一、YARN 架构', '''
| 组件 | 职责 |
| --- | --- |
| ResourceManager | 全局资源分配 |
| NodeManager | 单节点资源管理与容器启动 |
| ApplicationMaster | 每个应用的资源申请与监控 |

YARN 以队列组织资源，支持容量调度与公平调度，适合多租户大数据集群。'''),
            ('## 二、Kubernetes 模型', '''
K8s 以 Pod 为最小调度单元，用 Namespace/ResourceQuota 做多租户隔离，用 Operator 管理有状态应用。

- **优势**：声明式、弹性、生态统一、滚动升级。
- **挑战**：网络与本地盘、状态后端的持久化、长时间运行作业的稳定性。

''' + FIG_TENANCY + '''

两者的隔离单位不同，多租户能力也就落在不同的层：YARN 把资源切成**队列**，容量调度能给每个队列保底和上限，这套机制为多租户大集群而生，很成熟；K8s 的单位是 **Namespace + ResourceQuota**，隔离更彻底（连网络和存储都隔离），但队列式的"保底容量 + 借用空闲"语义要靠额外组件补。

所以选型往往不是看谁先进：已有大规模共享集群、租户之间要抢资源的，YARN 的队列更顺手；要弹性伸缩、和在线服务统一基础设施的，K8s 更合适。'''),
            ('## 三、选型对比', '''
| 维度 | YARN | Kubernetes |
| --- | --- | --- |
| 定位 | 大数据专用 | 通用容器编排 |
| 多租户 | 队列成熟 | Namespace/Quota |
| 弹性 | 一般 | 强（HPA/Cluster Autoscaler） |
| 生态 | Hadoop 系 | 云原生全栈 |
| 适用 | 存量 Hadoop 集群 | 新建云原生平台 |'''),
        ],
        fig([(25,60,150,44,'应用','Flink/Spark','b1'),(200,60,160,44,'调度层','YARN / K8s','b2'),(385,60,160,44,'资源层','Container/Pod','b3'),(570,60,165,44,'节点','CPU/内存/磁盘','b5')],
            [(175,82,200,82,'l'),(360,82,385,82,'l'),(545,82,570,82,'l')],
            '图 1：两种调度器在大数据栈中的同一位置',
            foot='调度器之下是资源，之上是计算引擎'),
        ('YARN 专精大数据，K8s 通用弹性，位置相同模型不同',
         ['调度器负责资源分配与应用生命周期，不负责业务计算逻辑。',
          'K8s 优势在弹性与生态统一，挑战在有状态作业的持久化。',
          '存量 Hadoop 集群用 YARN，新建平台倾向 K8s。'],
         ('容器不等于虚拟机', 'Pod 是短暂实体，作业状态必须外置到持久化存储才能可靠恢复。')),
        [
            '在 K8s 上把 Checkpoint 存在 Pod 本地盘，Pod 重建后状态丢失。',
            '忽略队列/配额设计，多租户互相抢占资源。',
            '把 YARN 与 K8s 的应用程序混在一处管理，运维模型混乱。',
        ],
        [
            ('YARN 与 Kubernetes 的核心定位差异是什么？', 'YARN 为 Hadoop 大数据生态设计、以队列与容器为核心；K8s 是通用容器编排平台、以 Pod 与声明式管理为核心。'),
            ('Flink on K8s 的主要挑战是什么？', '有状态作业的持久化、网络模型适配与长时间运行稳定性，状态必须外置到可靠存储。'),
            ('什么时候仍选 YARN？', '已有成熟 Hadoop 存量集群、队列调度体系完善、迁移成本高于收益时。'),
            ('调度器在大数据栈中的位置是什么？', '处于计算引擎之下、物理资源之上，负责资源分配与应用生命周期管理。'),
        ],
        ('先明确现状与弹性需求，再选调度平台',
         '''
一个真实的迁移决策，先把账算清楚再说。

现状：YARN 集群 200 台，白天跑 30 个 Flink 流作业，夜里跑几百个 Spark 批任务。痛点很具体——**夜间批高峰时，流作业的 Checkpoint 开始超时**，因为批任务把 CPU 和网络吃满了。

三个选项：

| 方案 | 要做的事 | 工作量 | 能解决什么 |
| --- | --- | --- | --- |
| YARN 队列隔离 | 建独立队列，配最小保障容量 | 约 1 天 | 资源抢占，但隔离粒度有限 |
| 流作业迁 K8s | 镜像、日志采集、监控三套体系 | 约 2 人月 | 彻底隔离，弹性更好 |
| 全部迁 K8s | 还要迁 Spark，重做 Shuffle Service | 半年起 | 统一技术栈 |

结论是**先做第一个**：一天的工作量，先看能不能解决八成的问题。观察一个月，如果 Checkpoint 超时消失了，后面两个方案就都不必做。

这个顺序之所以重要，是因为「流作业和批作业抢资源」这个问题，**和调度平台是谁没有必然关系**。YARN 的容量调度器配好最小保障容量，本来就能做隔离；跑去迁 K8s，只是换个地方重新解决同一个问题，而且要先交两人月的学费。

什么时候才真的该迁？两个信号：一是需要按需弹性（流量低谷想秒级缩容，YARN 做不到），二是公司其他服务已经在 K8s 上、运维体系现成。只有「听说 K8s 是趋势」不算信号。'''),
        ('同样写 4 核 8 G，两边的含义不一样',
         '''
迁移时最先撞上、也最难查的，是两边资源模型的语义差异：

''' + FIG_RESOURCE_MODEL + '''

**内存。** YARN 的 Container 内存是硬上限，超了直接被 NodeManager 杀掉，日志里能看到明确的「超出物理内存限制」。K8s 分 request 和 limit 两个值：超过 request 不会怎样，只影响调度和驱逐优先级；超过 limit 才 OOMKill。这意味着同样的内存超用，在 K8s 上**可能根本不报错，只是悄悄让节点变拥挤**。

**CPU。** 这一条是迁移后「作业莫名变慢」的头号原因。YARN 的 vcore 基本是个计数单位，调度时用来算容量，运行时很少真的限制你用多少 CPU——配了 2 vcore 的 Container，机器空闲时跑满 8 个核也没人管。K8s 的 CPU limit 是通过 cgroup 配额实现的**硬节流**：配了 2 核就是 2 核，到了配额强制让出，哪怕整台机器都闲着。

这个差异在 Flink 上尤其明显，因为 Checkpoint 的同步阶段、序列化、GC 都是突发性的 CPU 需求。YARN 上这些尖峰可以借用空闲核，K8s 上它们被节流，表现就是 Checkpoint 耗时变长、延迟抖动变大——而监控上看 CPU 使用率「没满」，因为它被限在配额线上了。

所以迁移后第一步排查永远是：**先把 CPU limit 放宽或去掉，看问题是不是消失**。是的话，再决定是给足配额，还是接受节流并相应调整 Checkpoint 参数。'''))

    write(
        'platform/flink-k8s', '进阶', ['Flink on K8s', '部署模式', 'Operator', '稳定性'],
        'Flink on Kubernetes 部署模式：Session、Per-Job 与 Application',
        'Flink on Kubernetes 部署模式',
        ['Flink 在 K8s 上有 Session、Per-Job、Application 三种部署模式，隔离性与资源效率不同。',
         'Application Mode 把 JobGraph 生成放到集群内，是当前推荐的生产模式。',
         '状态持久化、HA、优雅停机是 K8s 上稳定运行的关键配置。'],
        [
            ('## 一、三种模式对比', '''
| 模式 | 生命周期 | 隔离性 | 适用 |
| --- | --- | --- | --- |
| Session | 集群长期运行，多作业共享 | 低（JM 共享） | 开发测试、短作业 |
| Per-Job | 每个作业独立集群 | 高 | 生产（旧版本主流） |
| Application | 每个应用独立集群，main 在集群执行 | 高且更轻 | 生产推荐 |

> [!NOTE] Application Mode 的优势
> 用户 main 方法在 JobManager 中执行，避免 Client 生成 JobGraph 的本地依赖与环境差异；作业图的生成与提交都在集群侧完成。

''' + FIG_DEPLOY_MODES + '''

三种模式的差别全在第一个框：**JobGraph 是在客户端生成，还是在集群里生成**。

Session 和 Per-Job 都要求客户端拿到完整的用户 jar 和依赖才能构图，于是本地 JDK 版本、依赖冲突、网络能不能连到集群，都会变成提交失败的原因——「本地能提交、CI 上提交失败」这类问题基本都出在这里。Application Mode 把 main 方法挪进 JobManager 执行，客户端只负责把 jar 丢过去，环境差异就消失了。'''),
            ('## 二、关键配置', '''
- **状态与元数据外置**：Checkpoint/Savepoint 路径指向 S3/HDFS，绝不能放 Pod 本地盘。
- **HA**：启用 K8s HA，JM 故障后由备节点接管。
- **资源声明**：为 TM/JM 合理设置 request/limit，避免因内存 limit 过小被 OOMKilled。
- **优雅停机**：配置 terminationGracePeriodSeconds 与停止钩子，让作业先做 Savepoint 再退出。'''),
            ('## 三、常见故障', '''
- Pod 频繁重启：资源 limit 过小或 Checkpoint 失败超过阈值。
- 作业恢复慢：状态过大、对象存储吞吐不足。
- 网络不通：NetworkPolicy 或 CNI 配置阻止了 TM 与 JM 通信。'''),
        ],
        fig([(25,60,150,44,'Session','共享 JM','b1'),(200,60,160,44,'Per-Job','每作业一集群','b2'),(385,60,180,44,'Application','main 在集群','b3'),(590,60,145,44,'生产推荐','隔离+轻量','b5')],
            [(175,82,200,82,'l'),(360,82,385,82,'l'),(565,82,590,82,'l')],
            '图 1：三种部署模式的演进方向',
            foot='从共享到隔离，从 Client 生成图到集群内生成'),
        ('Application Mode 是当前生产首选，状态外置是稳定前提',
         ['Session 适开发测试，生产追求隔离与可恢复。',
          'Checkpoint 必须落在持久化存储，Pod 本地盘不可靠。',
          '资源 limit 要覆盖 JVM 堆之外的元空间、直接内存与线程栈。'],
         ('K8s 的弹性不等于作业自动恢复', '作业恢复依赖 Flink 的 Checkpoint 机制，K8s 只负责进程重启与调度。')),
        [
            'Checkpoint 写本地盘，Pod 重建后无法恢复。',
            '在生产用 Session 模式，多作业共享 JM 互相影响。',
            '内存 limit 只按堆大小设置，TM 被 OOMKilled。',
        ],
        [
            ('三种部署模式的核心区别是什么？', 'Session 共享长期集群、隔离低；Per-Job 每作业独立集群；Application 每应用独立且 main 在集群内执行，更轻量。'),
            ('为什么生产推荐 Application Mode？', 'JobGraph 在集群内生成，避免客户端环境差异，同时保留作业级隔离。'),
            ('Flink on K8s 为什么必须外置状态？', 'Pod 是短暂实体，本地盘随 Pod 重建丢失；Checkpoint/Savepoint 必须在 S3/HDFS 等可靠存储。'),
            ('TM 被 OOMKilled 的常见原因是什么？', '容器内存 limit 只按堆设置，未计入元空间、直接内存与线程栈开销。'),
        ],
        ('模式决定隔离性，状态外置决定可恢复性',
         '''
10 个流作业，两种模式的账：

| | Session 模式 | Application 模式 |
| --- | --- | --- |
| 集群数 | 1 个，10 个作业共享 | 10 个，各自独立 |
| JM 开销 | 1 份，约 1 核 2 G | 10 份，约 10 核 20 G |
| 一个作业 OOM | 打挂 TM，**同 TM 上的作业一起重启** | 只影响自己 |
| JM 挂掉 | 10 个作业一起受影响 | 只影响 1 个 |
| 依赖冲突 | 共享 classpath，版本打架 | 各自镜像，互不干涉 |

额外成本是 9 份 JM，大约 9 核 18 G，以今天的机器价格大概不到一台机器。而它买到的是「一个作业的 bug 不会波及另外九个」。生产环境这笔账基本没有争议，所以 **Application Mode 是当前的默认选择**，Per-Job 模式已经废弃。

Session 模式仍然有它的位置：开发和测试环境里作业小、起停频繁、不介意互相影响，共享一个集群能省掉大量启动时间。

第二件事是状态外置，它比模式选择更不能将就：

- **Checkpoint 必须写对象存储或 HDFS**，不能写 PVC。Pod 一旦漂到别的节点，本地盘就不在了。
- **HA 元数据**（当前 leader、最近一次 Checkpoint 的指针）要走 K8s ConfigMap 或 ZooKeeper。
- **日志要采集走**。容器删了日志就没了，而故障恢复之后最想看的，恰恰是被删掉的那个容器的日志。'''),
        ('Pod 被重建的那一刻，哪些东西会消失',
         '''
把 Flink 跑在 K8s 上，心智模型要从「一台长期在线的机器」换成「随时会被替换的一次性容器」：

''' + FIG_POD_EPHEMERAL + '''

Pod 被重建的理由很多：节点维护、资源驱逐、滚动升级、健康检查失败，甚至只是集群在自动扩缩容。**这不是故障，是常态。**

于是判断一个部署是不是真的 K8s-ready，只需要问一句：**随便删掉一个 TM Pod，作业能不能自己恢复到正确状态？**

要做到这一点，下面这些必须在 Pod 外面：

- **Checkpoint 数据。** 写 PVC 看起来也能跑，本地盘还更快，但 Pod 漂移后那块盘不跟着走，恢复直接失败。这是最典型的「测试环境好好的，生产一漂移就炸」。
- **HA 元数据。** 谁是 leader、最近一次成功的 Checkpoint 在哪，存在 ConfigMap 或 ZooKeeper 里，JM Pod 重建后靠它们找回现场。
- **日志和指标。** 容器删了就没了，而恰恰是被删掉的那个容器的日志最有价值。

RocksDB 的本地状态是个有意思的例外：它在 Pod 里，重建就没了，但这没关系——它只是 Checkpoint 的本地副本，恢复时重新从对象存储拉一份即可。代价是恢复变慢（状态下载往往是恢复时间的第二大段），所以有些部署会用本地 SSD 做缓存加速，但**绝不把它当成唯一的一份**。'''))

    write(
        'platform/observability', '深入', ['Flink', '监控', '指标', '告警', '稳定性'],
        'Flink 监控指标、告警与稳定性实践',
        '监控指标、告警与稳定性实践',
        ['Flink 监控要覆盖：是否在处理（吞吐）、是否及时（延迟）、是否可靠（Checkpoint）、是否健康（反压/GC）。',
         '告警按症状分级，并关联到具体作业与算子，避免只报「CPU 高」。',
         '指标、日志、链路三支柱在流处理里同样适用。'],
        [
            ('## 一、核心指标清单', '''
| 类别 | 关键指标 | 含义 |
| --- | --- | --- |
| 吞吐 | numRecordsIn/Out、busyTimeMsPerSecond | 处理速度与算子繁忙度 |
| 延迟 | 端到端延迟、Watermark 延迟 | 数据新鲜度 |
| 可靠性 | Checkpoint 成功率/时长/失败数 | 一致性保障是否可用 |
| 反压 | backPressuredTimeMsPerSecond | 是否被下游阻塞 |
| JVM | GC 时间、堆/非堆、线程数 | 运行时健康 |
| Kafka | consumer lag | 消费积压 |'''),
            ('## 二、告警设计', '''
- **积压告警**：consumer lag 持续增长且超过阈值 → 消费能力不足。
- **Checkpoint 告警**：连续失败或时长突增 → 可靠性风险。
- **反压告警**：某算子 backPressured 长时间 HIGH → 定位瓶颈。
- **延迟告警**：Watermark 长时间不推进 → 可能 Source 空闲或数据断流。

每条告警要带 runbook：看哪个面板、可能原因、第一步做什么。

''' + FIG_ALERT_RUNBOOK + '''

**告警的价值不在于响，在于响了之后有人知道去哪看。** 一条只写着「Checkpoint 失败」的告警，半夜叫醒人之后还要从头摸索；写清楚「先看时长趋势和状态大小」，排查就能直接从第二步开始。

配告警时顺手问一句：这条响了，值班的人第一个动作是什么？答不上来，这条告警大概率会在几周后被静音。'''),
            ('## 三、稳定性实践', '''
- 定期演练故障恢复（杀 TM、重启 JM），验证 Checkpoint 可用。
- 对空闲 Source 配置 idle timeout，避免 Watermark 被卡住。
- 监控状态大小增长趋势，提前处理 TTL 与倾斜。

> [!TIP] 最重要的单一指标
> 如果只能选一个：**consumer lag + Checkpoint 成功率**。前者说明有没有在干活，后者说明出了问题能不能恢复。'''),
        ],
        fig([(20,60,170,44,'指标采集','JMX / Reporter','b1'),(215,60,170,44,'时序存储','Prometheus','b2'),(410,60,170,44,'可视化','Grafana','b3'),(605,60,135,44,'告警','分级+runbook','b5')],
            [(190,82,215,82,'l'),(385,82,410,82,'l'),(580,82,605,82,'l')],
            '图 1：Flink 监控链路',
            foot='指标 → 存储 → 可视化 → 告警，缺一不可'),
        ('吞吐看 lag，可靠性看 Checkpoint，瓶颈看反压',
         ['先确认作业是否在处理（lag），再确认能否恢复（Checkpoint）。',
          '反压是现象，要定位到具体算子。',
          '告警必须可行动，否则最终会被静音。'],
         ('Checkpoint 成功不代表延迟正常', '快照成功只说明状态可靠，数据可能已严重积压。')),
        [
            '只看 CPU 和内存，忽略 consumer lag 与 Checkpoint。',
            '告警不带 runbook，值班同学无从下手。',
            '空闲 Source 不设 idle timeout，Watermark 卡死。',
        ],
        [
            ('如果只能监控两个指标，选什么？为什么？', 'consumer lag 与 Checkpoint 成功率。前者反映是否在处理、积压是否增长；后者反映故障后能否可靠恢复。'),
            ('反压告警说明什么？如何处理？', '说明某算子被下游阻塞，是现象不是根因；需要通过 BackPressure 视图定位最慢算子并处理。'),
            ('为什么空闲 Source 需要 idle timeout？', '空闲分区不产生 Watermark 会拖住整体事件时间推进，导致窗口无法触发。'),
            ('一条好告警应该包含什么？', '症状触发、分级路由、关联作业与算子信息、runbook 行动指南。'),
        ],
        ('先判是否在处理，再判能否恢复，最后定位瓶颈',
         '''
三层问题，每层一到两个指标，每条告警都要带「持续时间」：

| 要回答什么 | 指标 | 阈值 | 持续 | 为什么这么定 |
| --- | --- | --- | --- | --- |
| 还在不在处理 | numRecordsOutPerSecond | 等于 0 | 5 分钟 | 最硬的信号，但要避开真实低峰 |
| 落后多少 | records-lag-max | 持续上涨 | 10 分钟 | **绝对值没意义，趋势才有** |
| 能不能恢复 | lastCheckpointDuration | 超过超时时间的 0.7 倍 | 连续 3 次 | 比失败告警提前发出 |
| 能不能恢复 | numberOfFailedCheckpoints | 连续 2 次以上 | — | 离作业重启只差一次 |
| 瓶颈在哪 | backPressuredTimeMsPerSecond | 大于 500 | 15 分钟 | 短时反压本来就是正常的 |

「持续时间」这一列是告警能不能用的关键。不带持续时间的阈值告警，在流作业上几乎必然变成噪音：Checkpoint 偶尔慢一次、反压抖一下、低峰期吞吐掉到零，这些每天都在发生。告警一多就没人看，等真出事的时候，那条关键告警会淹没在三百条历史告警里。

另外注意这几条的**排列顺序本身就是排查顺序**：先确认作业还在不在处理数据，再确认它能不能从故障里恢复，最后才去定位瓶颈在哪一段。顺序反了，常见的场面是对着反压指标调了半天参数，最后发现作业早就在反复重启。

这张表里最容易配错的是 lag——它是最常被拿来做告警的指标，下一节专门说。'''),
        ('为什么 lag 的绝对值几乎没有参考价值',
         '''
三条曲线，同一条阈值线，结论完全不同：

''' + FIG_LAG_TREND + '''

**高位但很平。** 作业一直落后 50 万条，但这个数字一个月没变过。这说明处理能力和上游产出是匹配的，中间只是固定隔着一段缓冲——完全正常。按绝对值告警，这个作业天天在报，报到最后没人看。

**持续上涨。** 刚穿过阈值，斜率没有变缓的迹象。这是真问题：处理能力已经跟不上产出，不干预只会越积越多。但注意，在它穿过阈值**之前**，趋势就已经很明确了——按绝对值告警，这几十分钟的提前量全被浪费掉了。

**尖峰后回落。** 上游一次批量导入造成的突刺，作业用十分钟追平。报了也没有任何动作可做。

所以 lag 的告警条件应该写成「**增长率为正，且持续 N 分钟**」，而不是「大于某个数」：

```text
deriv(records_lag_max[10m]) > 0  且持续 10 分钟
```

绝对值仍然有用，但用在别处——用来估「如果现在停了，追平要多久」。这是故障现场决定要不要临时扩容的依据，不是日常告警的依据。

> [!TIP] 一条经验
> 一个告警如果一个月内触发超过五次而每次都不需要动作，它就该被改掉或删掉。留着它的唯一效果，是让下一条真告警更容易被忽略。'''))

    write(
        'practice/realtime-dw', '深入', ['实时数仓', '分层', 'Lambda', '湖仓'],
        '实时数仓分层架构设计：ODS/DWD/DWS/ADS 与实时离线融合',
        '实时数仓分层架构设计',
        ['实时数仓把传统数仓分层搬到流式链路：ODS 接 CDC、DWD 清洗关联、DWS 汇总、ADS 服务。',
         '分层价值是口径复用与解耦，不是为了多建几张表。',
         '实时与离线应共享存储与口径，避免新 Lambda。'],
        [
            ('## 一、分层设计', '''
| 层 | 实时做法 | 关键点 |
| --- | --- | --- |
| ODS | CDC/日志接入湖表 | 保真、可回放 |
| DWD | Flink 清洗、维度关联 | 统一口径、维表管理 |
| DWS | 窗口聚合、轻量汇总 | 可复用指标 |
| ADS | 写入 OLAP/缓存 | 面向查询 SLA |

> [!TIP] 维表关联的两种做法
> 小维表广播或缓存查询；大维表走 temporal join 或异步 IO + 缓存，避免每条记录查库。

''' + FIG_DIM_JOIN + '''

**维表多大，决定了它该被搬过来还是被查过去。** 万级以内的小表直接广播，每个子任务持有一份副本，关联就是一次内存查找；千万级的大表搬不动，只能异步查库并加缓存。

这里最常见的性能杀手是**同步查库**：每条记录一次 RTT，哪怕只有 2ms，百万 QPS 下也直接把算子卡死。必须用 Async I/O，让多个请求并发在途。

另外维表会变。需要"关联当时那一版维度"时，要用 **temporal join** 按事件时间匹配维表版本，而不是关联维表的最新值——后者会让历史数据的重算结果和当初不一致。'''),
            ('## 二、实时与离线融合', '''
- 实时链路持续写湖表 DWD/DWS，分钟级可见。
- 离线任务按天重算同一张表，修正实时口径偏差。
- 下游查询统一走湖表或同步到 OLAP，口径由分层定义统一维护。

关键判断：**实时与离线是否读写同一张表**，若是，则避免了传统 Lambda 的双份口径问题。'''),
            ('## 三、常见设计陷阱', '''
- 每层都新建 Kafka Topic + 表，链路冗长、延迟叠加。
- DWD 做过多业务聚合，失去明细复用价值。
- ADS 直接读 DWD 大表，查询性能失控。'''),
        ],
        fig([(20,60,150,44,'ODS','CDC 保真','b1'),(195,60,150,44,'DWD','清洗关联','b2'),(370,60,150,44,'DWS','窗口汇总','b3'),(545,60,195,44,'ADS','OLAP 服务','b5')],
            [(170,82,195,82,'l'),(345,82,370,82,'l'),(520,82,545,82,'l')],
            '图 1：实时数仓分层与数据流向',
            foot='各层共享湖表存储，实时与离线统一口径'),
        ('分层为了口径复用，融合靠共享存储与表',
         ['先定义每层的职责边界，再决定表与链路。',
          '实时与离线写同一张表是避免新 Lambda 的判断标准。',
          '维表关联方式取决于维表大小与更新频率。'],
         ('层多不等于架构好', '链路过长会叠加延迟与故障点，够用即可。')),
        [
            '每层都建 Kafka Topic，链路冗长难以排查。',
            'DWD 层塞进大量聚合，失去明细复用能力。',
            'ADS 直接查大明细表，查询性能无法满足 SLA。',
        ],
        [
            ('实时数仓分层的核心价值是什么？', '统一口径、复用中间结果、解耦各层职责，而不是单纯多建表。'),
            ('如何避免新 Lambda 架构？', '让实时与离线写入同一张湖表、共享口径与存储，由分层定义统一语义。'),
            ('维表关联有哪些做法？', '小维表广播或缓存；大维表用 temporal join 或异步 IO + 缓存，避免逐条查库。'),
            ('实时数仓常见的链路设计陷阱是什么？', '每层都建 Topic 导致链路冗长、延迟叠加；DWD 做过多聚合失去明细复用价值。'),
        ],
        ('先定层职责，再定存储，最后定实时离线关系',
         '''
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

所以顺序是：**先定每层的职责和读者（谁能读、谁不能读），再定存储，最后才定实时和离线怎么融合**。第一步是契约，后两步只是实现——契约没定就去选存储，选出来的一定是错的。'''),
        ('实时链路的重跑，不是重跑一条 SQL',
         '''
离线数仓里「重跑昨天」是件很轻的事：改完 SQL，重新执行一次，覆盖那个分区，完事。它天然幂等，跑错了再跑一次就行。实时链路没有这种奢侈：

''' + FIG_BACKFILL_STEPS + '''

「重算最近 7 天」意味着四个步骤，其中三个不可逆。

**一、停作业。** 必须带 savepoint，否则没法回退到原状态。这一步最容易在着急的时候被跳过，而一旦跳过，后面发现重跑方案不对时就回不去了。

**二、清下游。** 要删掉将被重算的那部分结果。删错范围等于数据直接没了，所以**先备份再删**，哪怕只是改个表名留着。

**三、改位点重启。** 位点要对齐**业务时间**，不是墙上时间——从「7 天前的那个时刻」开始读，而不是「当前时间减 7 天」。有积压的时候这两者差得很远。

**四、等追平。** 7 天 42 亿条数据用 16 个并行度追，大约一个半小时。这段时间下游拿到的是半成品，所以生产上的做法是**先写影子表，追平后再整体切换**。

三步不可逆，所以这件事的正确做法是先写 runbook 再动手，而不是在故障现场边想边敲。更进一步，设计实时数仓时就该考虑它：**每一层都要能单独重算**。如果重算 DWS 必须连带重跑 ODS 和 DWD，那这条链的可维护性已经出问题了。'''))

    write(
        'practice/e2e-case', '深入', ['Exactly-Once', '实战案例', '两阶段提交', '幂等'],
        '端到端 Exactly-Once 实战案例：从 CDC 到 Kafka 再到湖表',
        '端到端 Exactly-Once 实战案例',
        ['案例把 CDC、Flink 两阶段提交、Kafka 事务与湖表 upsert 串成一条链路。',
         '每一段的一致性职责不同，任何一环缺失都会破坏端到端语义。',
         '故障演练是验证一致性的唯一可靠手段。'],
        [
            ('## 一、案例链路与目标', '''
链路：MySQL（binlog） → Flink CDC → Flink 清洗聚合 → Kafka（事务 Sink）→ Flink 消费 → Iceberg（upsert）。

目标：作业故障重启后，下游看到的结果与「从未故障」一致，既不丢也不重。'''),
            ('## 二、每段的一致性职责', '''
| 段 | 职责 | 机制 |
| --- | --- | --- |
| CDC → Flink | 位点不丢不重 | 快照与 binlog 位点纳入状态 |
| Flink 内部 | 算子状态一致 | Checkpoint + Barrier |
| Flink → Kafka | 写入原子 | Kafka 事务 + 2PC |
| Kafka → Iceberg | 结果不重复 | upsert 主键 + 快照提交 |

> [!NOTE] 故障场景
> 若在 Checkpoint 完成后、Kafka 事务提交前崩溃：恢复后 Flink 会识别未完成事务并回滚，重放数据后重新提交，避免重复。

''' + FIG_CRASH_POINTS + '''

把崩溃时间点摆在时间轴上，三种情况的恢复动作各不相同，但结果一致：

- **①** Checkpoint 都没完成：事务还没被确认，恢复时回滚掉即可，数据从上一次 Checkpoint 重放。
- **②** Checkpoint 完成但事务未提交：Flink 按 Checkpoint id 找到这个"悬挂"事务，清理后重放并重新提交。
- **③** 事务已提交：数据已对下游可见，恢复后不会再写一遍。

支撑这三条的是同一个事实：**未提交的事务数据对下游始终不可见**。所以无论崩在哪，下游要么看到完整结果，要么什么也看不到。'''),
            ('## 三、验收方法', '''
1. 正常运行写入一批数据，记录下游结果。
2. 人为杀 TM 制造故障，等待恢复。
3. 再次写入同批数据，对比下游结果是否一致。
4. 检查是否有重复主键、丢失记录、悬挂事务。'''),
        ],
        fig([(25,60,140,44,'MySQL','binlog','b1'),(190,60,140,44,'CDC','位点入状态','b2'),(355,60,140,44,'Flink','Checkpoint','b3'),(520,60,140,44,'Kafka','事务提交','b5'),(685,60,65,44,'湖表','upsert','b1')],
            [(165,82,190,82,'l'),(330,82,355,82,'l'),(495,82,520,82,'l'),(660,82,685,82,'l')],
            '图 1：端到端一致性链路，每段各司其职',
            foot='任一段缺失机制，端到端语义即被破坏'),
        ('每一段都有明确的一致性职责，缺一环则全链失守',
         ['CDC 位点、算子状态、Kafka 事务、湖表 upsert 共同构成端到端语义。',
          '故障注入与结果比对是验收一致性的唯一可靠方式。',
          '悬挂事务清理是 2PC 的关键细节。'],
         ('链路越长越难保证', '每增加一段外部系统，就增加一个一致性责任点，设计时要刻意缩短链路。')),
        [
            '只在 Flink 开 Checkpoint，就宣称整条链路 Exactly-Once。',
            '下游是 append-only 表，重复写入无法覆盖。',
            '未做故障演练，真实故障时才发现语义被破坏。',
        ],
        [
            ('端到端 Exactly-Once 需要哪些环节配合？', 'CDC 位点入状态、Flink Checkpoint、Kafka 事务两阶段提交、下游 upsert 主键表。'),
            ('Checkpoint 后、事务提交前崩溃会怎样？', '恢复后 Flink 识别未完成事务并回滚，重放后重新提交，避免重复写入。'),
            ('如何验收端到端一致性？', '故障注入（杀 TM）后比对下游结果，检查重复主键、丢失记录与悬挂事务。'),
            ('为什么链路越短越好？', '每增加一个外部系统就增加一个一致性责任点，链路越长越难保证全局语义。'),
        ],
        ('先画每段职责，再做故障注入验收',
         '''
每一段的一致性职责，配一个可执行的故障注入和一个可验证的期望：

| 段 | 一致性职责 | 注入什么 | 期望现象 |
| --- | --- | --- | --- |
| CDC Source | 位点不丢 | 强杀 CDC 作业 | 恢复后从位点续读，不重不漏 |
| 队列 | 消息不丢 | 停掉一个 broker | min.insync.replicas 为 2，写入继续 |
| Flink 计算 | 状态一致 | 杀掉一个 TaskManager | 从 Checkpoint 恢复，结果不变 |
| Sink | 输出不重 | 恢复后重放一段 | 幂等或两阶段提交，结果表行数不变 |

这张表的价值在于它把「我们做了 Exactly-Once」这句空话，拆成了四个**可以被证伪**的断言。每一条都能在预发环境上按一遍。

验收的方式是对账，不是看日志。注入故障前记一次数，恢复稳定后再记一次：

```text
源库变更条数  ==  队列消息条数
队列消息条数  ==  结果表按主键去重后的行数变化
```

两条都成立，才算这一段真的没问题。只看作业「重启成功了」没有意义——**作业重启成功和数据正确是两件事**，而大多数一致性 bug 恰恰发生在重启成功的作业上。'''),
        ('三个计数，两两一比就知道哪一段丢了',
         '''
故障注入做完必须对账，而对账的技巧在于**取三个点的计数，而不是只比首尾**：

''' + FIG_RECONCILE + '''

只比源库和结果表，你只能知道「丢了 1000 条」，却不知道丢在哪。加一个中间点，问题立刻定位：

- **源库和队列对不上**：丢在采集段。多半是 CDC 位点管理有问题，或者快照与增量的切换处漏了一段。
- **队列和结果表对不上**：丢在计算或写入段。看 Flink 的 `numRecordsIn` 和 `numRecordsOut` 能进一步缩小到具体算子。
- **两段都对得上**：这条链真的没丢。

几个实操上的注意点：

**比差值，不比绝对数。** 线上数据一直在变，等你查完源库，队列里又多了几千条。正确做法是取两个时间点的快照比差值：源库条数的增量，对比队列位点的增量。

**结果表要按主键去重后再数。** At-Least-Once 的链路本来就允许重复，直接 count 必然对不上；去重后还对不上，才是真丢了数据。

**对账本身要常态化。** 只在演练时对一次，等于只证明了「演练那天是对的」。成熟的做法是每天跑一次对账作业，差异超过阈值就告警——**它是唯一能发现「悄悄丢数据」的手段**，因为这类问题不会触发任何异常日志，所有作业看上去都健康。'''))

    write(
        'practice/troubleshooting', '深入', ['故障排查', '复盘', 'Flink', '数据质量'],
        '大数据常见故障排查与复盘：积压、倾斜、Checkpoint 失败与数据不一致',
        '常见故障排查与复盘',
        ['大数据故障排查要按层定位：采集 → 存储 → 计算 → 服务，先缩小范围再深挖。',
         '流处理的高频问题集中在积压、倾斜、Checkpoint 失败与时间语义错误。',
         '复盘要把「发现、定位、根因、改进」沉淀为可复用的 runbook。'],
        [
            ('## 一、四类高频故障', '''
| 现象 | 常见原因 | 排查路径 |
| --- | --- | --- |
| 消费积压持续增长 | 下游慢、并行度不足、倾斜 | 看 backPressure → busyTime → 倾斜 |
| Checkpoint 连续失败 | 反压、状态过大、存储故障 | 看时长趋势 → 状态大小 → 存储可用性 |
| 数据结果不一致 | 时间语义、重复写入、口径不同 | 查 Watermark → Sink 语义 → 分层口径 |
| 任务频繁重启 | 资源不足、OOM、依赖抖动 | 看重启原因 → 资源 limit → GC 日志 |'''),
            ('## 二、排查方法论', '''
1. **定范围**：先确认是哪一层、哪个作业、哪个算子。
2. **看趋势**：指标是突降还是缓慢劣化？突变多与发布/变更相关。
3. **找最慢**：沿数据流找瓶颈算子，优先处理倾斜与 IO。
4. **验证假设**：通过日志、Savepoint 回放、小流量复现验证。
5. **先恢复后根因**：紧急时先回滚/扩容恢复服务，再查根因。

''' + FIG_TROUBLESHOOT_FLOW + '''

前四步有固定顺序，第五步可以插队：线上还在流血时，先回滚版本或扩容止血，别在故障现场纠结根因。

但插队之后一定要真的回来查。**跳过根因的"恢复"只是把问题推迟**，同样的故障会在下次流量高峰原样复发，而且那时现场证据已经没了。复盘时除了问"为什么会出",还要问"为什么监控没提前发现"——后者往往才是真正要补的东西。'''),
            ('## 三、复盘模板', '''
- **时间线**：什么时候发现、什么时候定位、什么时候恢复。
- **影响面**：哪些数据、哪些用户、错误持续多久。
- **根因**：直接原因 + 系统性原因（为什么没被监控发现）。
- **改进**：监控补什么、告警怎么调、流程怎么改、是否写入 runbook。

> [!TIP] 复盘的价值
> 好的复盘不是追责，而是把一次故障变成平台的长期能力：告警更准、恢复更快、同类故障不再发生。'''),
        ],
        fig([(20,60,140,44,'发现','指标/告警','b1'),(185,60,140,44,'定范围','哪层哪算子','b2'),(350,60,140,44,'找瓶颈','反压/倾斜','b3'),(515,60,140,44,'恢复','回滚/扩容','b5'),(680,60,70,44,'复盘','沉淀','b1')],
            [(160,82,185,82,'l'),(325,82,350,82,'l'),(490,82,515,82,'l'),(655,82,680,82,'l')],
            '图 1：从发现到复盘的故障处理闭环',
            foot='先恢复服务再查根因，复盘沉淀为平台能力'),
        ('先定范围再看趋势，先恢复服务再找根因',
         ['按层排查能快速缩小范围，避免盲目调参。',
          '突变往往与变更相关，先查发布与配置。',
          '复盘的产出是 runbook 与监控改进，而不是结论文档。'],
         ('恢复优先不影响根因分析', '保留现场（日志、Savepoint、指标快照）后再恢复，避免证据丢失。')),
        [
            '故障中反复调参数，却没先定位到具体算子。',
            '恢复后不保留现场，根因无法分析。',
            '复盘只写结论，没有监控与流程改进项。',
        ],
        [
            ('大数据故障排查的基本顺序是什么？', '定范围（哪层哪算子）→ 看趋势（突变还是劣化）→ 找瓶颈（反压/倾斜）→ 验证假设 → 先恢复后根因。'),
            ('Checkpoint 连续失败常见原因有哪些？', '反压严重、状态过大、状态后端或存储故障；应看时长趋势、状态大小与存储可用性。'),
            ('数据结果不一致应从哪些方面排查？', '时间语义（Watermark）、Sink 写入语义（是否 upsert/2PC）、分层口径是否统一。'),
            ('好的复盘应包含什么？', '时间线、影响面、直接根因与系统性原因，以及监控/告警/流程的改进项并沉淀为 runbook。'),
        ],
        ('把每次故障变成平台能力',
         '''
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

注意最后一列。**没有验收方式的改进项等于没有改进项**——「加强监控」「提高重视」这类结论，下一次同样的故障会原样再来一遍。'''),
        ('从救火到少失火',
         '''
衡量复盘有没有效果，不看写了多少字，看**同一类故障第二次发生时花了多久**：

''' + FIG_MTTR_DROP + '''

上面那次磁盘写满用了 47 分钟，其中 18 分钟是「没人知道出事了」，14 分钟是「不知道该查哪里」。这两段正好对应两类改进。

**监控补一条，省掉「发现」的时间。** 零吞吐持续 5 分钟就告警，18 分钟变成 5 分钟。这是最便宜的改进，而且立竿见影。

**runbook 加一节，省掉「定位」的时间。** 「作业反复重启」这个现象，下次按 runbook 走：看 TM 日志的退出原因、看节点磁盘、看 Checkpoint 目录大小。14 分钟变成 3 分钟。

**自动预案，连人都不用叫醒。** 磁盘使用率超阈值就自动清理过期的临时文件，或者直接给该节点打上污点不再调度新 Pod。这一步最贵，但做完之后这类故障的恢复时间接近于零——因为它根本不会升级成故障。

三类改进的优先级就是这个顺序：**先让它能被发现，再让它能被快速定位，最后才考虑自动化**。顺序反了很容易白做——在还没搞清楚故障模式的时候就写自动预案，预案本身往往成为下一次故障的原因。

最后一条，关于复盘的写法：**对事不对人**。时间线里写「14:21 运营发现」，而不是「值班同学 18 分钟没看监控」。这不是客气，是因为真正的问题是监控没报，而不是人没盯。一旦把问题归到人身上，改进项就会停在「加强值班」，而系统一点没变——下个月换个人值班，同样的故障照样来。'''))

if __name__ == '__main__':
    gen()
    print('gen_platform_practice done')
