# BigData Notes · 大数据技术学习笔记

在线阅读：https://hhb97.github.io/bigdata-notes/

以 Apache Flink 为主线的大数据学习笔记，覆盖核心概念、技术背景、典型架构、适用场景、关键特性、优势与局限、生态协作关系和实践注意点。共 **4 个顶部标签 / 8 个分类 / 30 篇 / 90 张图解 / 120 道自测题**，每篇 12 KB 左右。

## 分类与篇目

| 顶部标签 | 分类（篇数） | 主题 |
| --- | --- | --- |
| 入门与全景 | 入门与全景（3） | 技术版图、批到流的演进、平台分层 |
| Flink 核心 | Flink 核心机制（4）、状态与容错（4）、Flink 进阶（4） | 架构、DataStream、时间语义、窗口、状态后端、Checkpoint、Exactly-Once、Savepoint、SQL、CEP、调优、Connector |
| 生态与存储 | 存储与数据湖（5）、计算引擎生态（4） | HDFS/对象存储、Kafka、列格式、Iceberg/Hudi/Delta、湖仓一体、Spark、Flink vs Spark、Hive、Trino |
| 平台与实战 | 平台与运维（3）、实战与考点（3） | 资源调度、Flink on K8s、监控告警、实时数仓、端到端案例、故障复盘 |

## 每页结构

- 一句话版本（ABSTRACT）：先给结论与边界
- 分节正文：核心概念、架构图、对比表、关键特性、适用场景
- **例子**：带具体数字的实例，可照着算一遍
- **深化 / 进阶**：本页延伸与工程取舍
- **常见坑** / **自测题**：易错点与掌握度检验

## 仓库目录

```
bigdata-notes/
├── index.html / docs/index.md   # 站点入口与首页
├── docs/<分类>/*.md             # 笔记正文（8 个分类）
├── assets/nav.js                # 目录登记（新增笔记必改）
├── assets/app.js / style.css    # 站点逻辑与样式
├── tools/gen_*.py               # 分批内容生成器
├── tools/pagegen.py             # 统一页面骨架与图解生成
├── tools/build_index.py         # 搜索索引构建
├── tools/check.py / svgcheck.py # 结构与图解校验
└── .github/workflows/check.yml  # CI 校验
```

## 本地预览与校验

```bash
python -m http.server 8000
python tools/gen_start.py && python tools/gen_flink_core.py  # 重新生成（按需）
python tools/build_index.py && python tools/check.py && python tools/svgcheck.py
```

## 如何补充笔记

1. 用 `pagegen.write()` 在对应 `tools/gen_*.py` 中新增一页，或直接在 `docs/<分类>/` 建 `.md`。
2. 在 `assets/nav.js` 登记标题与 path。
3. 运行校验命令，确认 `NO PROBLEMS` 后推送。

## 写作约定

- 不罗列定义：讲清「解决什么问题、怎么协作、代价是什么」。
- 每页至少三张 SVG 图解（概览 + 正文 + 进阶各一），颜色走 CSS 变量，适配明暗主题。
- 技术版本与参数以所用环境为准，示例中的类名、指标名仅作示意。
