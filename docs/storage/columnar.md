---
level: 进阶
tags: [Parquet, ORC, 列式存储, 谓词下推]
summary: 列式存储格式：Parquet 与 ORC 的原理、压缩与查询优化
---

# 列式存储格式：Parquet 与 ORC

> [!ABSTRACT] 一句话版本
> - 分析型查询只读少数列，列式存储把同列数据连续存放，大幅减少 IO。
> - Parquet 与 ORC 都支持分区统计信息、谓词下推与谓词列裁剪。
> - 小文件与分区设计不当会抵消列式存储的优势。

## 一、为什么列式更快

行式存储（如 CSV）读一列要扫描整行；列式存储（Parquet/ORC）按列连续存放：

- **列裁剪**：查询只涉及 3 列，只读这 3 列的数据。
- **压缩更高效**：同列数据类型相同、重复度高，字典编码与 RLE 效果好。
- **向量化**：列式布局便于 CPU 批量处理。

<figure class="fig">
<svg viewBox="0 0 760 240" class="dg" role="img" aria-label="图 2：查三列时行式要扫全部而列式只读三列">
<text class="th" x="380" y="30" text-anchor="middle">查 3 列时，行式要扫全部，列式只读 3 列</text>
<text class="ts" x="40" y="76" dominant-baseline="middle">行式</text>
<rect class="b4" x="150" y="62" width="85" height="28" rx="6"/>
<text class="tm" x="192" y="76" text-anchor="middle" dominant-baseline="middle">c1</text>
<rect class="b4" x="240" y="62" width="85" height="28" rx="6"/>
<text class="tm" x="282" y="76" text-anchor="middle" dominant-baseline="middle">c2</text>
<rect class="b4" x="330" y="62" width="85" height="28" rx="6"/>
<text class="tm" x="372" y="76" text-anchor="middle" dominant-baseline="middle">c3</text>
<rect class="b4" x="420" y="62" width="85" height="28" rx="6"/>
<text class="tm" x="462" y="76" text-anchor="middle" dominant-baseline="middle">c4</text>
<rect class="b4" x="510" y="62" width="85" height="28" rx="6"/>
<text class="tm" x="552" y="76" text-anchor="middle" dominant-baseline="middle">c5</text>
<rect class="b4" x="600" y="62" width="85" height="28" rx="6"/>
<text class="tm" x="642" y="76" text-anchor="middle" dominant-baseline="middle">c6</text>
<text class="ta" x="700" y="76" dominant-baseline="middle">100%</text>
<text class="ts" x="40" y="130" dominant-baseline="middle">列式</text>
<rect class="b2" x="150" y="116" width="85" height="28" rx="6"/>
<text class="tm" x="192" y="130" text-anchor="middle" dominant-baseline="middle">c1</text>
<rect class="b2" x="240" y="116" width="85" height="28" rx="6"/>
<text class="tm" x="282" y="130" text-anchor="middle" dominant-baseline="middle">c2</text>
<rect class="b2" x="330" y="116" width="85" height="28" rx="6"/>
<text class="tm" x="372" y="130" text-anchor="middle" dominant-baseline="middle">c3</text>
<rect class="bg" x="420" y="116" width="85" height="28" rx="6"/>
<text class="tm" x="462" y="130" text-anchor="middle" dominant-baseline="middle">c4</text>
<rect class="bg" x="510" y="116" width="85" height="28" rx="6"/>
<text class="tm" x="552" y="130" text-anchor="middle" dominant-baseline="middle">c5</text>
<rect class="bg" x="600" y="116" width="85" height="28" rx="6"/>
<text class="tm" x="642" y="130" text-anchor="middle" dominant-baseline="middle">c6</text>
<text class="ta" x="700" y="130" dominant-baseline="middle">50%</text>
<text class="ts" x="380" y="168" text-anchor="middle">虚线框的列根本不从磁盘读出来</text>
<rect class="bg" x="40" y="186" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="204" text-anchor="middle" dominant-baseline="middle">再加上同列数据类型相同、重复度高，字典编码和 RLE 的压缩率远胜行式</text>
<text class="ts" x="380" y="224" text-anchor="middle" dominant-baseline="middle">footer 里的 min/max 还能让整个 Row Group 被跳过，这叫谓词下推</text>
</svg>
<figcaption>图 2：列裁剪省的是 IO，压缩省的是空间，下推省的是整块数据</figcaption>
</figure>

三种收益叠加在一起才是列式的真正优势：**列裁剪省 IO**（不读的列不从磁盘出来）、**压缩省空间**（同列类型相同、重复度高，字典编码和 RLE 效果远好于混合类型的行）、**谓词下推省整块**（footer 里的 min/max 让不满足条件的整个 Row Group 被跳过）。

反过来看也能解释列式不适合什么：逐行的点查和频繁的单行更新，在列式上要拼装多个列块，反而比行式慢。

<figure class="fig">
<svg viewBox="0 0 760 210" class="dg" role="img" aria-label="图 1：从文件到列块再到谓词下推">
<rect class="b1" x="20" y="60" width="180" height="44" rx="9"/>
<rect class="b2" x="225" y="60" width="180" height="44" rx="9"/>
<rect class="b3" x="430" y="60" width="150" height="44" rx="9"/>
<rect class="b5" x="605" y="60" width="135" height="44" rx="9"/>
<line class="l" x1="200" y1="82" x2="225" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="405" y1="82" x2="430" y2="82" marker-end="url(#arr)"/>
<line class="l" x1="580" y1="82" x2="605" y2="82" marker-end="url(#arr)"/>
<text class="ts" x="110" y="73" text-anchor="middle" dominant-baseline="middle">Parquet 文件</text>
<text class="ts" x="110" y="92" text-anchor="middle" dominant-baseline="middle">Row Group × N</text>
<text class="ts" x="315" y="73" text-anchor="middle" dominant-baseline="middle">列块</text>
<text class="ts" x="315" y="92" text-anchor="middle" dominant-baseline="middle">按列连续</text>
<text class="ts" x="505" y="73" text-anchor="middle" dominant-baseline="middle">统计信息</text>
<text class="ts" x="505" y="92" text-anchor="middle" dominant-baseline="middle">min/max</text>
<text class="ts" x="672" y="73" text-anchor="middle" dominant-baseline="middle">查询</text>
<text class="ts" x="672" y="92" text-anchor="middle" dominant-baseline="middle">列裁剪+下推</text>
<rect class="bg" x="20" y="178" width="720" height="24" rx="7"/>
<text class="ts" x="380" y="190" text-anchor="middle" dominant-baseline="middle">只读需要的列，并跳过不满足条件的行组</text>
</svg>
<figcaption>图 1：从文件到列块再到谓词下推</figcaption>
</figure>

## 二、核心概念

| 概念 | 说明 |
| --- | --- |
| Row Group / Stripe | 行的水平切分，是读写与并行的基本单位 |
| Column Chunk | Row Group 内某一列的数据块 |
| Page | 最小编码单位 |
| Footer | 元数据：schema、统计信息（min/max） |
| 谓词下推 | 用统计信息跳过不满足条件的 Row Group |

## 三、实践注意点

- **小文件问题**：文件过小导致元数据膨胀与大量 IO；通过合并（compaction）控制文件大小（通常 128MB~1GB）。
- **分区设计**：按高价值过滤字段分区（如日期），避免分区过细（目录爆炸）或过粗（扫描量大）。
- **排序与 Z-Order**：按常用过滤列排序，提升谓词下推命中率。

## 例子：列裁剪看布局，下推看统计，性能看文件大小

这三点决定列式存储能否真正发挥作用。

## 深化：列裁剪、压缩编码与谓词下推是列式存储的三板斧

- 分析查询天然只读少数列，列式存储减少的是无效 IO。
- 统计信息越准确，越能跳过无关数据。
- 小文件会吞噬列式存储的优势，compaction 必不可少。

> [!TIP] 列式不适合高频单行更新
> 更新一行要重写整个 row group，OLTP 场景请用行式存储。

## 常见坑

1. 把大量小文件写入对象存储，查询时元数据开销巨大。
2. 按高基数字段（如 userId）分区，产生海量小目录。
3. 假设谓词下推一定生效，忽略统计信息缺失的情况。

## 自测题

> [!QUESTION] 列式存储为什么适合分析查询？
> 分析查询通常只读少数列，列式布局支持列裁剪、高效压缩与向量化处理，显著减少 IO。

> [!QUESTION] 谓词下推依赖什么？
> 依赖文件 footer 中保存的列统计信息（min/max 等），据此跳过不满足条件的 Row Group。

> [!QUESTION] 什么是小文件问题？如何缓解？
> 文件过小导致元数据膨胀与大量 IO；通过 compaction 合并到合理大小（如 128MB~1GB）。

> [!QUESTION] 分区设计的关键原则是什么？
> 按高价值过滤字段（如日期）分区，避免分区过细导致目录爆炸或过粗导致扫描量大。
