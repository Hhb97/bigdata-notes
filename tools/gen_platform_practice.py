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
         '调度平台的选择应服务于作业特征与运维能力。'))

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
         '理解这两点，才能把 Flink 稳定地跑在 K8s 上。'))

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
         '这是流处理监控的基本顺序。'))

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
         '这是从零设计实时数仓的正确顺序。'))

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
         '这是把 Exactly-Once 从概念落到生产的唯一路径。'))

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
        ('把每次故障变成平台能力', '复盘要产出具体的监控补充、告警调整与 runbook，而不是一句「加强监控」的结论。'),
        ('从救火到少失火', '把高频故障的处置固化为自动预案与演练机制，减少对个人经验的依赖，才是稳定性的长期解法。'))

if __name__ == '__main__':
    gen()
    print('gen_platform_practice done')
