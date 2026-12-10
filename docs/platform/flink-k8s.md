---
level: 进阶
tags: [Flink on K8s, 部署模式, Operator, 稳定性]
summary: Flink on Kubernetes 部署模式：Session、Per-Job 与 Application
---

# Flink on Kubernetes 部署模式

> [!ABSTRACT] 一句话版本
> - Flink 在 K8s 上有 Session、Per-Job、Application 三种部署模式，隔离性与资源效率不同。
> - Application Mode 把 JobGraph 生成放到集群内，是当前推荐的生产模式。
> - 状态持久化、HA、优雅停机是 K8s 上稳定运行的关键配置。

## 一、三种模式对比

| 模式 | 生命周期 | 隔离性 | 适用 |
| --- | --- | --- | --- |
| Session | 集群长期运行，多作业共享 | 低（JM 共享） | 开发测试、短作业 |
| Per-Job | 每个作业独立集群 | 高 | 生产（旧版本主流） |
| Application | 每个应用独立集群，main 在集群执行 | 高且更轻 | 生产推荐 |

> [!NOTE] Application Mode 的优势
> 用户 main 方法在 JobManager 中执行，避免 Client 生成 JobGraph 的本地依赖与环境差异；作业图的生成与提交都在集群侧完成。

<figure class="fig">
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
</figure>

三种模式的差别全在第一个框：**JobGraph 是在客户端生成，还是在集群里生成**。

Session 和 Per-Job 都要求客户端拿到完整的用户 jar 和依赖才能构图，于是本地 JDK 版本、依赖冲突、网络能不能连到集群，都会变成提交失败的原因——「本地能提交、CI 上提交失败」这类问题基本都出在这里。Application Mode 把 main 方法挪进 JobManager 执行，客户端只负责把 jar 丢过去，环境差异就消失了。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：三种部署模式的演进方向">
<rect class="b1" x="25" y="60" width="150" height="44" rx="9"/>
<rect class="b2" x="200" y="60" width="160" height="44" rx="9"/>
<rect class="b3" x="385" y="60" width="180" height="44" rx="9"/>
<rect class="b5" x="590" y="60" width="145" height="44" rx="9"/>
<line class="l" x1="175" y1="82" x2="200" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="360" y1="82" x2="385" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="565" y1="82" x2="590" y2="82" marker-end="url(#arr)"/>
<text class="ts" x="100" y="73" text-anchor="middle" dominant-baseline="middle">Session</text>
<text class="ts" x="100" y="92" text-anchor="middle" dominant-baseline="middle">共享 JM</text>
<text class="ts" x="280" y="73" text-anchor="middle" dominant-baseline="middle">Per-Job</text>
<text class="ts" x="280" y="92" text-anchor="middle" dominant-baseline="middle">每作业一集群</text>
<text class="ts" x="475" y="73" text-anchor="middle" dominant-baseline="middle">Application</text>
<text class="ts" x="475" y="92" text-anchor="middle" dominant-baseline="middle">main 在集群</text>
<text class="ts" x="662" y="73" text-anchor="middle" dominant-baseline="middle">生产推荐</text>
<text class="ts" x="662" y="92" text-anchor="middle" dominant-baseline="middle">隔离+轻量</text>
<rect class="bg" x="20" y="178" width="720" height="24" rx="7"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">从共享到隔离，从 Client 生成图到集群内生成</text>
</svg>
<figcaption>图 1：三种部署模式的演进方向</figcaption>
</figure>

## 二、关键配置

- **状态与元数据外置**：Checkpoint/Savepoint 路径指向 S3/HDFS，绝不能放 Pod 本地盘。
- **HA**：启用 K8s HA，JM 故障后由备节点接管。
- **资源声明**：为 TM/JM 合理设置 request/limit，避免因内存 limit 过小被 OOMKilled。
- **优雅停机**：配置 terminationGracePeriodSeconds 与停止钩子，让作业先做 Savepoint 再退出。

## 三、常见故障

- Pod 频繁重启：资源 limit 过小或 Checkpoint 失败超过阈值。
- 作业恢复慢：状态过大、对象存储吞吐不足。
- 网络不通：NetworkPolicy 或 CNI 配置阻止了 TM 与 JM 通信。

## 例子：模式决定隔离性，状态外置决定可恢复性

理解这两点，才能把 Flink 稳定地跑在 K8s 上。

## 深化：Application Mode 是当前生产首选，状态外置是稳定前提

- Session 适开发测试，生产追求隔离与可恢复。
- Checkpoint 必须落在持久化存储，Pod 本地盘不可靠。
- 资源 limit 要覆盖 JVM 堆之外的元空间、直接内存与线程栈。

> [!TIP] K8s 的弹性不等于作业自动恢复
> 作业恢复依赖 Flink 的 Checkpoint 机制，K8s 只负责进程重启与调度。

## 常见坑

1. Checkpoint 写本地盘，Pod 重建后无法恢复。
2. 在生产用 Session 模式，多作业共享 JM 互相影响。
3. 内存 limit 只按堆大小设置，TM 被 OOMKilled。

## 自测题

> [!QUESTION] 三种部署模式的核心区别是什么？
> Session 共享长期集群、隔离低；Per-Job 每作业独立集群；Application 每应用独立且 main 在集群内执行，更轻量。

> [!QUESTION] 为什么生产推荐 Application Mode？
> JobGraph 在集群内生成，避免客户端环境差异，同时保留作业级隔离。

> [!QUESTION] Flink on K8s 为什么必须外置状态？
> Pod 是短暂实体，本地盘随 Pod 重建丢失；Checkpoint/Savepoint 必须在 S3/HDFS 等可靠存储。

> [!QUESTION] TM 被 OOMKilled 的常见原因是什么？
> 容器内存 limit 只按堆设置，未计入元空间、直接内存与线程栈开销。
