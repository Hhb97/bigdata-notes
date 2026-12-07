// 大数据技术笔记：全景 → Flink 核心 → 状态容错 → Flink 进阶 → 存储与生态 → 平台 → 实战
window.NAV = [
  {
    id: 'start', title: '入门与全景', desc: '先建立大数据技术版图：为什么流式优先、批流如何统一、典型平台长什么样',
    children: [
      { title: '建立版图', children: [
        { title: '大数据技术全景与学习路线', path: 'start/landscape' },
        { title: '从批处理到流处理：为什么需要 Flink', path: 'start/batch-to-stream' },
        { title: '大数据平台的分层架构', path: 'start/platform-layers' }
      ]}
    ]
  },
  {
    id: 'flinkcore', title: 'Flink 核心机制', desc: '架构、DataStream API、时间语义与Watermark、窗口与状态编程',
    children: [
      { title: '运行时与编程模型', children: [
        { title: 'Flink 整体架构：JobManager 与 TaskManager', path: 'flinkcore/architecture' },
        { title: 'DataStream API 与算子链', path: 'flinkcore/datastream' },
        { title: '时间语义与 Watermark 深入', path: 'flinkcore/time-watermark' },
        { title: '窗口、触发器与允许延迟', path: 'flinkcore/window' }
      ]}
    ]
  },
  {
    id: 'flinkstate', title: '状态与容错', desc: '状态后端、Checkpoint 屏障、Exactly-Once、Savepoint 与恢复',
    children: [
      { title: '一致性与恢复', children: [
        { title: '状态管理：Keyed State 与状态后端', path: 'flinkstate/state-backend' },
        { title: 'Checkpoint 与 Barrier 快照机制', path: 'flinkstate/checkpoint' },
        { title: 'Exactly-Once 与两阶段提交', path: 'flinkstate/exactly-once' },
        { title: 'Savepoint 与故障恢复实践', path: 'flinkstate/savepoint' }
      ]}
    ]
  },
  {
    id: 'flinkadv', title: 'Flink 进阶', desc: 'Flink SQL、CEP、并行度与背压、连接器生态',
    children: [
      { title: '高级能力', children: [
        { title: 'Flink SQL 与 Table API', path: 'flinkadv/flink-sql' },
        { title: 'CEP 复杂事件处理', path: 'flinkadv/cep' },
        { title: '并行度、反压与性能调优', path: 'flinkadv/tuning' },
        { title: 'Connector 生态与 CDC 接入', path: 'flinkadv/connectors' }
      ]}
    ]
  },
  {
    id: 'storage', title: '存储与数据湖', desc: 'HDFS 与对象存储、Kafka、Parquet/ORC、Iceberg/Hudi/Delta 与湖仓一体',
    children: [
      { title: '存储底座', children: [
        { title: 'HDFS 与对象存储的取舍', path: 'storage/hdfs-object' },
        { title: 'Kafka：日志、分区与消费语义', path: 'storage/kafka' },
        { title: '列式存储格式：Parquet 与 ORC', path: 'storage/columnar' }
      ]},
      { title: '数据湖与湖仓', children: [
        { title: '数据湖表格式：Iceberg、Hudi、Delta', path: 'storage/lakehouse' },
        { title: '湖仓一体架构与治理', path: 'storage/lakehouse-arch' }
      ]}
    ]
  },
  {
    id: 'compute', title: '计算引擎生态', desc: 'Spark、Hive、Trino/Presto 与 Flink 的对比和协作',
    children: [
      { title: '引擎对比', children: [
        { title: 'Spark 核心与内存计算', path: 'compute/spark' },
        { title: 'Flink 与 Spark 的对比与选型', path: 'compute/flink-vs-spark' },
        { title: 'Hive 与离线数仓', path: 'compute/hive' },
        { title: 'Trino/Presto 交互式查询', path: 'compute/trino' }
      ]}
    ]
  },
  {
    id: 'platform', title: '平台与运维', desc: 'YARN/K8s 调度、Flink on K8s、监控指标与稳定性',
    children: [
      { title: '部署与稳定性', children: [
        { title: '资源调度：YARN 与 Kubernetes', path: 'platform/scheduler' },
        { title: 'Flink on Kubernetes 部署模式', path: 'platform/flink-k8s' },
        { title: '监控指标、告警与稳定性实践', path: 'platform/observability' }
      ]}
    ]
  },
  {
    id: 'practice', title: '实战与考点', desc: '实时数仓架构、端到端一致性案例、故障排查与高频考点',
    children: [
      { title: '落地与复盘', children: [
        { title: '实时数仓分层架构设计', path: 'practice/realtime-dw' },
        { title: '端到端 Exactly-Once 实战案例', path: 'practice/e2e-case' },
        { title: '常见故障排查与复盘', path: 'practice/troubleshooting' }
      ]}
    ]
  }
];
