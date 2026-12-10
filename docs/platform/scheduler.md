---
level: 进阶
tags: [YARN, Kubernetes, 资源调度, 大数据平台]
summary: 资源调度：YARN 与 Kubernetes 的架构差异与大数据适配
---

# 资源调度：YARN 与 Kubernetes

> [!ABSTRACT] 一句话版本
> - YARN 为 Hadoop 生态设计，以队列与资源容器为核心；Kubernetes 是通用容器编排平台。
> - Flink/Spark 都能跑在两者之上，但资源模型与网络模型不同。
> - 云原生趋势下 Flink on K8s 越来越主流，但 YARN 在存量集群仍广泛。

## 一、YARN 架构

| 组件 | 职责 |
| --- | --- |
| ResourceManager | 全局资源分配 |
| NodeManager | 单节点资源管理与容器启动 |
| ApplicationMaster | 每个应用的资源申请与监控 |

YARN 以队列组织资源，支持容量调度与公平调度，适合多租户大数据集群。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：两种调度器在大数据栈中的同一位置">
<rect class="b1" x="25" y="60" width="150" height="44" rx="9"/>
<rect class="b2" x="200" y="60" width="160" height="44" rx="9"/>
<rect class="b3" x="385" y="60" width="160" height="44" rx="9"/>
<rect class="b5" x="570" y="60" width="165" height="44" rx="9"/>
<line class="l" x1="175" y1="82" x2="200" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="360" y1="82" x2="385" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="545" y1="82" x2="570" y2="82" marker-end="url(#arr)"/>
<text class="ts" x="100" y="73" text-anchor="middle" dominant-baseline="middle">应用</text>
<text class="ts" x="100" y="92" text-anchor="middle" dominant-baseline="middle">Flink/Spark</text>
<text class="ts" x="280" y="73" text-anchor="middle" dominant-baseline="middle">调度层</text>
<text class="ts" x="280" y="92" text-anchor="middle" dominant-baseline="middle">YARN / K8s</text>
<text class="ts" x="465" y="73" text-anchor="middle" dominant-baseline="middle">资源层</text>
<text class="ts" x="465" y="92" text-anchor="middle" dominant-baseline="middle">Container/Pod</text>
<text class="ts" x="652" y="73" text-anchor="middle" dominant-baseline="middle">节点</text>
<text class="ts" x="652" y="92" text-anchor="middle" dominant-baseline="middle">CPU/内存/磁盘</text>
<rect class="bg" x="20" y="178" width="720" height="24" rx="7"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">调度器之下是资源，之上是计算引擎</text>
</svg>
<figcaption>图 1：两种调度器在大数据栈中的同一位置</figcaption>
</figure>

## 二、Kubernetes 模型

K8s 以 Pod 为最小调度单元，用 Namespace/ResourceQuota 做多租户隔离，用 Operator 管理有状态应用。

- **优势**：声明式、弹性、生态统一、滚动升级。
- **挑战**：网络与本地盘、状态后端的持久化、长时间运行作业的稳定性。

<figure class="fig">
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
</figure>

两者的隔离单位不同，多租户能力也就落在不同的层：YARN 把资源切成**队列**，容量调度能给每个队列保底和上限，这套机制为多租户大集群而生，很成熟；K8s 的单位是 **Namespace + ResourceQuota**，隔离更彻底（连网络和存储都隔离），但队列式的"保底容量 + 借用空闲"语义要靠额外组件补。

所以选型往往不是看谁先进：已有大规模共享集群、租户之间要抢资源的，YARN 的队列更顺手；要弹性伸缩、和在线服务统一基础设施的，K8s 更合适。

## 三、选型对比

| 维度 | YARN | Kubernetes |
| --- | --- | --- |
| 定位 | 大数据专用 | 通用容器编排 |
| 多租户 | 队列成熟 | Namespace/Quota |
| 弹性 | 一般 | 强（HPA/Cluster Autoscaler） |
| 生态 | Hadoop 系 | 云原生全栈 |
| 适用 | 存量 Hadoop 集群 | 新建云原生平台 |

## 例子：先明确现状与弹性需求，再选调度平台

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

什么时候才真的该迁？两个信号：一是需要按需弹性（流量低谷想秒级缩容，YARN 做不到），二是公司其他服务已经在 K8s 上、运维体系现成。只有「听说 K8s 是趋势」不算信号。

## 深化：YARN 专精大数据，K8s 通用弹性，位置相同模型不同

- 调度器负责资源分配与应用生命周期，不负责业务计算逻辑。
- K8s 优势在弹性与生态统一，挑战在有状态作业的持久化。
- 存量 Hadoop 集群用 YARN，新建平台倾向 K8s。

> [!TIP] 容器不等于虚拟机
> Pod 是短暂实体，作业状态必须外置到持久化存储才能可靠恢复。

## 进阶：同样写 4 核 8 G，两边的含义不一样

迁移时最先撞上、也最难查的，是两边资源模型的语义差异：

<figure class="fig">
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
</figure>

**内存。** YARN 的 Container 内存是硬上限，超了直接被 NodeManager 杀掉，日志里能看到明确的「超出物理内存限制」。K8s 分 request 和 limit 两个值：超过 request 不会怎样，只影响调度和驱逐优先级；超过 limit 才 OOMKill。这意味着同样的内存超用，在 K8s 上**可能根本不报错，只是悄悄让节点变拥挤**。

**CPU。** 这一条是迁移后「作业莫名变慢」的头号原因。YARN 的 vcore 基本是个计数单位，调度时用来算容量，运行时很少真的限制你用多少 CPU——配了 2 vcore 的 Container，机器空闲时跑满 8 个核也没人管。K8s 的 CPU limit 是通过 cgroup 配额实现的**硬节流**：配了 2 核就是 2 核，到了配额强制让出，哪怕整台机器都闲着。

这个差异在 Flink 上尤其明显，因为 Checkpoint 的同步阶段、序列化、GC 都是突发性的 CPU 需求。YARN 上这些尖峰可以借用空闲核，K8s 上它们被节流，表现就是 Checkpoint 耗时变长、延迟抖动变大——而监控上看 CPU 使用率「没满」，因为它被限在配额线上了。

所以迁移后第一步排查永远是：**先把 CPU limit 放宽或去掉，看问题是不是消失**。是的话，再决定是给足配额，还是接受节流并相应调整 Checkpoint 参数。

## 常见坑

1. 在 K8s 上把 Checkpoint 存在 Pod 本地盘，Pod 重建后状态丢失。
2. 忽略队列/配额设计，多租户互相抢占资源。
3. 把 YARN 与 K8s 的应用程序混在一处管理，运维模型混乱。

## 自测题

> [!QUESTION] YARN 与 Kubernetes 的核心定位差异是什么？
> YARN 为 Hadoop 大数据生态设计、以队列与容器为核心；K8s 是通用容器编排平台、以 Pod 与声明式管理为核心。

> [!QUESTION] Flink on K8s 的主要挑战是什么？
> 有状态作业的持久化、网络模型适配与长时间运行稳定性，状态必须外置到可靠存储。

> [!QUESTION] 什么时候仍选 YARN？
> 已有成熟 Hadoop 存量集群、队列调度体系完善、迁移成本高于收益时。

> [!QUESTION] 调度器在大数据栈中的位置是什么？
> 处于计算引擎之下、物理资源之上，负责资源分配与应用生命周期管理。
