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
