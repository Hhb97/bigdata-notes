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

调度平台的选择应服务于作业特征与运维能力。

## 深化：YARN 专精大数据，K8s 通用弹性，位置相同模型不同

- 调度器负责资源分配与应用生命周期，不负责业务计算逻辑。
- K8s 优势在弹性与生态统一，挑战在有状态作业的持久化。
- 存量 Hadoop 集群用 YARN，新建平台倾向 K8s。

> [!TIP] 容器不等于虚拟机
> Pod 是短暂实体，作业状态必须外置到持久化存储才能可靠恢复。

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
