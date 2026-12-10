#!/usr/bin/env python3
"""存储与数据湖：HDFS/对象存储、Kafka、列格式、湖表格式、湖仓架构，共 5 篇。"""
from pagegen import write, fig

# 页内第二张图：手写 SVG（pagegen.fig 只支持单行方块流程图）。
# 注意 <figure> 内部不能有空行，check.py 会校验。
FIG_RENAME_COST = '''<figure class="fig">
<svg viewBox="0 0 760 230" class="dg" role="img" aria-label="图 2：HDFS 与对象存储上 rename 代价的差别">
<text class="th" x="380" y="30" text-anchor="middle">rename：HDFS 改指针，对象存储搬数据</text>
<rect class="bg" x="40" y="56" width="330" height="110" rx="10"/>
<text class="th" x="205" y="78" text-anchor="middle">HDFS</text>
<rect class="b1" x="60" y="92" width="290" height="30" rx="7"/>
<text class="ts" x="205" y="107" text-anchor="middle" dominant-baseline="middle">NameNode 改一条元数据</text>
<text class="ta" x="205" y="144" text-anchor="middle">原子、毫秒级</text>
<rect class="bg" x="390" y="56" width="330" height="110" rx="10"/>
<text class="th" x="555" y="78" text-anchor="middle">对象存储</text>
<rect class="b5" x="410" y="92" width="290" height="30" rx="7"/>
<text class="ts" x="555" y="107" text-anchor="middle" dominant-baseline="middle">复制全部字节 → 删除原对象</text>
<text class="ta" x="555" y="144" text-anchor="middle">非原子、随数据量线性增长</text>
<rect class="bg" x="40" y="176" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="194" text-anchor="middle" dominant-baseline="middle">所以在对象存储上提交任务，不能靠「写临时目录再 rename」这套老办法</text>
<text class="ts" x="380" y="214" text-anchor="middle" dominant-baseline="middle">表格式层改用「写文件 + 原子换元数据指针」，这正是它存在的理由之一</text>
</svg>
<figcaption>图 2：一个改元数据，一个搬字节——差的不是常数，是量级</figcaption>
</figure>'''

FIG_KAFKA_GROUP = '''<figure class="fig">
<svg viewBox="0 0 760 270" class="dg" role="img" aria-label="图 2：分区数决定消费者组的并行度上限">
<text class="th" x="380" y="30" text-anchor="middle">分区数是消费并行度的上限</text>
<text class="th" x="195" y="60" text-anchor="middle">3 分区 / 2 消费者</text>
<rect class="b1" x="60" y="76" width="100" height="26" rx="6"/>
<text class="ts" x="110" y="89" text-anchor="middle" dominant-baseline="middle">P0</text>
<rect class="b1" x="60" y="108" width="100" height="26" rx="6"/>
<text class="ts" x="110" y="121" text-anchor="middle" dominant-baseline="middle">P1</text>
<rect class="b1" x="60" y="140" width="100" height="26" rx="6"/>
<text class="ts" x="110" y="153" text-anchor="middle" dominant-baseline="middle">P2</text>
<line class="la" x1="160" y1="89" x2="220" y2="88" marker-end="url(#arr-a)"/>
<line class="la" x1="160" y1="121" x2="220" y2="98" marker-end="url(#arr-a)"/>
<line class="la" x1="160" y1="153" x2="220" y2="137" marker-end="url(#arr-a)"/>
<rect class="b3" x="220" y="76" width="110" height="34" rx="7"/>
<text class="ts" x="275" y="93" text-anchor="middle" dominant-baseline="middle">C1</text>
<rect class="b3" x="220" y="120" width="110" height="34" rx="7"/>
<text class="ts" x="275" y="137" text-anchor="middle" dominant-baseline="middle">C2</text>
<text class="ts" x="195" y="186" text-anchor="middle">C1 扛 2 个分区，有倾斜</text>
<line class="ld" x1="385" y1="50" x2="385" y2="214"/>
<text class="th" x="565" y="60" text-anchor="middle">3 分区 / 4 消费者</text>
<rect class="b1" x="430" y="76" width="100" height="26" rx="6"/>
<text class="ts" x="480" y="89" text-anchor="middle" dominant-baseline="middle">P0</text>
<rect class="b1" x="430" y="108" width="100" height="26" rx="6"/>
<text class="ts" x="480" y="121" text-anchor="middle" dominant-baseline="middle">P1</text>
<rect class="b1" x="430" y="140" width="100" height="26" rx="6"/>
<text class="ts" x="480" y="153" text-anchor="middle" dominant-baseline="middle">P2</text>
<line class="la" x1="530" y1="89" x2="590" y2="84" marker-end="url(#arr-a)"/>
<line class="la" x1="530" y1="121" x2="590" y2="116" marker-end="url(#arr-a)"/>
<line class="la" x1="530" y1="153" x2="590" y2="148" marker-end="url(#arr-a)"/>
<rect class="b3" x="590" y="70" width="110" height="28" rx="6"/>
<text class="ts" x="645" y="84" text-anchor="middle" dominant-baseline="middle">C1</text>
<rect class="b3" x="590" y="102" width="110" height="28" rx="6"/>
<text class="ts" x="645" y="116" text-anchor="middle" dominant-baseline="middle">C2</text>
<rect class="b3" x="590" y="134" width="110" height="28" rx="6"/>
<text class="ts" x="645" y="148" text-anchor="middle" dominant-baseline="middle">C3</text>
<rect class="b4" x="590" y="166" width="110" height="28" rx="6"/>
<text class="ts" x="645" y="180" text-anchor="middle" dominant-baseline="middle">C4 空闲</text>
<text class="ts" x="565" y="210" text-anchor="middle">多出来的消费者分不到分区</text>
<rect class="bg" x="40" y="222" width="680" height="42" rx="9"/>
<text class="ts" x="380" y="238" text-anchor="middle" dominant-baseline="middle">要提高消费并行度，只能先加分区——分区数是硬上限</text>
<text class="ts" x="380" y="256" text-anchor="middle" dominant-baseline="middle">但分区只能加不能减，且加分区会打乱按 key 的分区归属</text>
</svg>
<figcaption>图 2：加消费者加不出并行度，分区数才是那个天花板</figcaption>
</figure>'''

FIG_COLUMNAR_LAYOUT = '''<figure class="fig">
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
</figure>'''

FIG_SNAPSHOT_COMMIT = '''<figure class="fig">
<svg viewBox="0 0 760 238" class="dg" role="img" aria-label="图 2：表格式通过原子切换快照指针实现提交与时间旅行">
<text class="th" x="380" y="30" text-anchor="middle">原子提交：读者要么看到旧快照，要么看到新快照</text>
<rect class="b1" x="50" y="62" width="150" height="44" rx="9"/>
<text class="tb" x="125" y="78" text-anchor="middle" dominant-baseline="middle">Snapshot 1</text>
<text class="ts" x="125" y="96" text-anchor="middle" dominant-baseline="middle">file A, B</text>
<line class="l" x1="200" y1="84" x2="240" y2="84" marker-end="url(#arr)"/>
<rect class="b2" x="240" y="62" width="150" height="44" rx="9"/>
<text class="tb" x="315" y="78" text-anchor="middle" dominant-baseline="middle">Snapshot 2</text>
<text class="ts" x="315" y="96" text-anchor="middle" dominant-baseline="middle">+ file C</text>
<line class="l" x1="390" y1="84" x2="430" y2="84" marker-end="url(#arr)"/>
<rect class="b3" x="430" y="62" width="150" height="44" rx="9"/>
<text class="tb" x="505" y="78" text-anchor="middle" dominant-baseline="middle">Snapshot 3</text>
<text class="ts" x="505" y="96" text-anchor="middle" dominant-baseline="middle">- B, + D</text>
<text class="ta" x="600" y="84" dominant-baseline="middle">当前版本</text>
<text class="ts" x="125" y="126" text-anchor="middle">旧快照保留</text>
<text class="ts" x="315" y="126" text-anchor="middle">旧快照保留</text>
<line class="la" x1="505" y1="144" x2="505" y2="110" marker-end="url(#arr-a)"/>
<rect class="b4" x="420" y="144" width="170" height="32" rx="7"/>
<text class="ts" x="505" y="160" text-anchor="middle" dominant-baseline="middle">元数据指针（原子切换）</text>
<rect class="bg" x="40" y="188" width="680" height="42" rx="9"/>
<text class="ts" x="380" y="204" text-anchor="middle" dominant-baseline="middle">提交就是把指针从 snapshot 2 换成 snapshot 3，这一步是原子的</text>
<text class="ts" x="380" y="222" text-anchor="middle" dominant-baseline="middle">读者在切换前后各自看到完整版本，永远不会读到写了一半的状态</text>
</svg>
<figcaption>图 2：旧快照不删，所以既能回滚，也能时间旅行</figcaption>
</figure>'''

FIG_LAKEHOUSE_LAYERS = '''<figure class="fig">
<svg viewBox="0 0 760 250" class="dg" role="img" aria-label="图 2：湖仓分层落在统一存储上，实时与离线写同一张表">
<text class="th" x="380" y="30" text-anchor="middle">实时与离线写同一张表，而不是两套存储</text>
<rect class="b1" x="40" y="62" width="160" height="46" rx="9"/>
<text class="tb" x="120" y="78" text-anchor="middle" dominant-baseline="middle">ODS</text>
<text class="ts" x="120" y="96" text-anchor="middle" dominant-baseline="middle">原始、可回放</text>
<line class="l" x1="200" y1="85" x2="225" y2="85" marker-end="url(#arr)"/>
<rect class="b2" x="225" y="62" width="160" height="46" rx="9"/>
<text class="tb" x="305" y="78" text-anchor="middle" dominant-baseline="middle">DWD</text>
<text class="ts" x="305" y="96" text-anchor="middle" dominant-baseline="middle">清洗后明细</text>
<line class="l" x1="385" y1="85" x2="410" y2="85" marker-end="url(#arr)"/>
<rect class="b3" x="410" y="62" width="160" height="46" rx="9"/>
<text class="tb" x="490" y="78" text-anchor="middle" dominant-baseline="middle">DWS</text>
<text class="ts" x="490" y="96" text-anchor="middle" dominant-baseline="middle">轻度汇总</text>
<line class="l" x1="570" y1="85" x2="595" y2="85" marker-end="url(#arr)"/>
<rect class="b5" x="595" y="62" width="125" height="46" rx="9"/>
<text class="tb" x="657" y="78" text-anchor="middle" dominant-baseline="middle">ADS</text>
<text class="ts" x="657" y="96" text-anchor="middle" dominant-baseline="middle">应用集市</text>
<line class="la" x1="120" y1="108" x2="120" y2="124" marker-end="url(#arr-a)"/>
<line class="la" x1="305" y1="108" x2="305" y2="124" marker-end="url(#arr-a)"/>
<line class="la" x1="490" y1="108" x2="490" y2="124" marker-end="url(#arr-a)"/>
<line class="la" x1="657" y1="108" x2="657" y2="124" marker-end="url(#arr-a)"/>
<rect class="bg" x="40" y="124" width="680" height="56" rx="10"/>
<text class="th" x="380" y="144" text-anchor="middle">统一湖表存储（Iceberg / Hudi / Delta）</text>
<text class="ts" x="380" y="166" text-anchor="middle" dominant-baseline="middle">分层靠元数据区分，不靠物理搬迁</text>
<line class="la" x1="250" y1="190" x2="250" y2="182" marker-end="url(#arr-a)"/>
<rect class="b4" x="150" y="190" width="200" height="34" rx="7"/>
<text class="ts" x="250" y="207" text-anchor="middle" dominant-baseline="middle">Flink 实时写：分钟级可见</text>
<line class="la" x1="510" y1="190" x2="510" y2="182" marker-end="url(#arr-a)"/>
<rect class="b4" x="410" y="190" width="200" height="34" rx="7"/>
<text class="ts" x="510" y="207" text-anchor="middle" dominant-baseline="middle">Spark 离线修正：重算全量</text>
<text class="ta" x="380" y="242" text-anchor="middle">判断标准：同一张表能不能既被实时写、又被离线读</text>
</svg>
<figcaption>图 2：两条链路写同一张表，才叫湖仓；写两套表就还是 Lambda</figcaption>
</figure>'''

FIG_COMMIT_PROTOCOL = '''<figure class="fig">
<svg viewBox="0 0 760 290" class="dg" role="img" aria-label="图 3：三种提交协议绕开对象存储 rename 的方式对比">
<text class="th" x="380" y="28" text-anchor="middle">三种提交协议，绕开 rename 的三种办法</text>
<rect class="bg" x="20" y="52" width="232" height="170" rx="10"/>
<text class="th" x="136" y="76" text-anchor="middle">临时目录加 rename</text>
<text class="ts" x="136" y="104" text-anchor="middle">先写临时目录</text>
<text class="ts" x="136" y="126" text-anchor="middle">全部成功后 rename</text>
<text class="ts" x="136" y="148" text-anchor="middle">对象存储上退化为 COPY</text>
<text class="ts" x="136" y="170" text-anchor="middle">一万个文件约 200 秒</text>
<text class="ta" x="136" y="196" text-anchor="middle">而且不是原子的</text>
<rect class="bg" x="264" y="52" width="232" height="170" rx="10"/>
<text class="th" x="380" y="76" text-anchor="middle">magic committer</text>
<text class="ts" x="380" y="104" text-anchor="middle">直接写目标路径</text>
<text class="ts" x="380" y="126" text-anchor="middle">用 multipart 分片上传</text>
<text class="ts" x="380" y="148" text-anchor="middle">成功后才统一 complete</text>
<text class="ts" x="380" y="170" text-anchor="middle">没有 COPY，接近原子</text>
<text class="ta" x="380" y="196" text-anchor="middle">依赖 S3A 特定实现</text>
<rect class="bg" x="508" y="52" width="232" height="170" rx="10"/>
<text class="th" x="624" y="76" text-anchor="middle">表格式提交</text>
<text class="ts" x="624" y="104" text-anchor="middle">数据文件一次写定</text>
<text class="ts" x="624" y="126" text-anchor="middle">提交只换元数据指针</text>
<text class="ts" x="624" y="148" text-anchor="middle">一次 CAS，真原子</text>
<text class="ts" x="624" y="170" text-anchor="middle">Iceberg / Hudi / Delta</text>
<text class="ta" x="624" y="196" text-anchor="middle">还顺带拿到快照能力</text>
<rect class="bg" x="40" y="236" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="254" text-anchor="middle" dominant-baseline="middle">对象存储今天的痛点不是一致性，是没有原子的目录 rename</text>
<text class="ts" x="380" y="274" text-anchor="middle" dominant-baseline="middle">S3 从 2020 年底起已是强读后写一致，老文章里的 LIST 问题不存在了</text>
</svg>
<figcaption>图 3：都在回答同一个问题——怎样让一批文件同时可见</figcaption>
</figure>'''

FIG_RETENTION_MATH = '''<figure class="fig">
<svg viewBox="0 0 760 272" class="dg" role="img" aria-label="图 3：Kafka 保留期换算成磁盘占用的乘法链">
<text class="th" x="380" y="28" text-anchor="middle">保留期不是一个配置项，是一张账单</text>
<rect class="b1" x="40" y="60" width="140" height="44" rx="8"/>
<text class="ts" x="110" y="76" text-anchor="middle" dominant-baseline="middle">600 MB/s</text>
<text class="ts" x="110" y="94" text-anchor="middle" dominant-baseline="middle">峰值写入</text>
<text class="ts" x="195" y="82" text-anchor="middle" dominant-baseline="middle">×</text>
<rect class="b2" x="210" y="60" width="140" height="44" rx="8"/>
<text class="ts" x="280" y="76" text-anchor="middle" dominant-baseline="middle">86400 s</text>
<text class="ts" x="280" y="94" text-anchor="middle" dominant-baseline="middle">一天的秒数</text>
<text class="ts" x="365" y="82" text-anchor="middle" dominant-baseline="middle">×</text>
<rect class="b3" x="380" y="60" width="120" height="44" rx="8"/>
<text class="ts" x="440" y="76" text-anchor="middle" dominant-baseline="middle">7</text>
<text class="ts" x="440" y="94" text-anchor="middle" dominant-baseline="middle">保留天数</text>
<text class="ts" x="515" y="82" text-anchor="middle" dominant-baseline="middle">×</text>
<rect class="b4" x="530" y="60" width="120" height="44" rx="8"/>
<text class="ts" x="590" y="76" text-anchor="middle" dominant-baseline="middle">3</text>
<text class="ts" x="590" y="94" text-anchor="middle" dominant-baseline="middle">副本数</text>
<line class="la" x1="345" y1="108" x2="378" y2="128" marker-end="url(#arr-a)"/>
<rect class="b5" x="250" y="132" width="260" height="46" rx="9"/>
<text class="th" x="380" y="150" text-anchor="middle">约 1.09 PB</text>
<text class="ts" x="380" y="168" text-anchor="middle" dominant-baseline="middle">实际要买的磁盘</text>
<text class="ta" x="380" y="200" text-anchor="middle">压到 3 天：466 TB；再开压缩：约 160 TB</text>
<rect class="bg" x="40" y="216" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="234" text-anchor="middle" dominant-baseline="middle">能重放多久，和要买多少块盘，是同一个决定</text>
<text class="ts" x="380" y="254" text-anchor="middle" dominant-baseline="middle">先问业务真的需要几天，再去配 retention.ms</text>
</svg>
<figcaption>图 3：把保留期换算成账单，讨论就从「配多少」变成「真要几天」</figcaption>
</figure>'''

FIG_FILE_SIZE = '''<figure class="fig">
<svg viewBox="0 0 760 290" class="dg" role="img" aria-label="图 3：同样 1 TB 数据切成不同文件大小对查询的影响">
<text class="th" x="380" y="28" text-anchor="middle">同样 1 TB 数据，切成多大的文件</text>
<rect class="bg" x="27" y="52" width="226" height="168" rx="10"/>
<text class="th" x="140" y="76" text-anchor="middle">每个 2 MB</text>
<text class="ts" x="140" y="104" text-anchor="middle">文件数 50 万</text>
<text class="ts" x="140" y="126" text-anchor="middle">要 open 50 万次</text>
<text class="ts" x="140" y="148" text-anchor="middle">元数据开销压垮查询</text>
<text class="ts" x="140" y="170" text-anchor="middle">调度任务数也爆炸</text>
<text class="ta" x="140" y="196" text-anchor="middle">太碎</text>
<rect class="bg" x="267" y="52" width="226" height="168" rx="10"/>
<text class="th" x="380" y="76" text-anchor="middle">每个 256 MB</text>
<text class="ts" x="380" y="104" text-anchor="middle">文件数 4000</text>
<text class="ts" x="380" y="126" text-anchor="middle">扫描开销可以忽略</text>
<text class="ts" x="380" y="148" text-anchor="middle">row group 裁剪有效</text>
<text class="ts" x="380" y="170" text-anchor="middle">并行度够用</text>
<text class="ta" x="380" y="196" text-anchor="middle">甜点区</text>
<rect class="bg" x="507" y="52" width="226" height="168" rx="10"/>
<text class="th" x="620" y="76" text-anchor="middle">每个 4 GB</text>
<text class="ts" x="620" y="104" text-anchor="middle">文件数 250</text>
<text class="ts" x="620" y="126" text-anchor="middle">并行度上限只有 250</text>
<text class="ts" x="620" y="148" text-anchor="middle">裁剪粒度太粗</text>
<text class="ts" x="620" y="170" text-anchor="middle">单个任务要读很久</text>
<text class="ta" x="620" y="196" text-anchor="middle">太大</text>
<rect class="bg" x="40" y="236" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="254" text-anchor="middle" dominant-baseline="middle">128 MB 到 512 MB 是经验区间，和块大小、分片建议都对得上</text>
<text class="ts" x="380" y="274" text-anchor="middle" dominant-baseline="middle">流式写入天然产生小文件，所以湖表必须配周期性 compaction</text>
</svg>
<figcaption>图 3：文件切多大，是查询性能里最被低估的一个数</figcaption>
</figure>'''

FIG_ICEBERG_CAS = '''<figure class="fig">
<svg viewBox="0 0 760 290" class="dg" role="img" aria-label="图 3：两个写者在快照指针上的乐观并发与重试">
<text class="th" x="380" y="28" text-anchor="middle">提交是一次 CAS：谁先换掉指针，谁就赢</text>
<rect class="b1" x="30" y="62" width="200" height="34" rx="8"/>
<text class="ts" x="130" y="79" text-anchor="middle" dominant-baseline="middle">作业 A 读到 snapshot 7</text>
<rect class="b3" x="30" y="108" width="200" height="34" rx="8"/>
<text class="ts" x="130" y="125" text-anchor="middle" dominant-baseline="middle">作业 B 读到 snapshot 7</text>
<line class="la" x1="230" y1="79" x2="286" y2="92" marker-end="url(#arr-a)"/>
<line class="la" x1="230" y1="125" x2="286" y2="114" marker-end="url(#arr-a)"/>
<rect class="b5" x="290" y="70" width="180" height="64" rx="9"/>
<text class="ts" x="380" y="92" text-anchor="middle" dominant-baseline="middle">CAS：期望还是 7</text>
<text class="ts" x="380" y="114" text-anchor="middle" dominant-baseline="middle">成功则写成 8</text>
<line class="l" x1="470" y1="92" x2="516" y2="79" marker-end="url(#arr)"/>
<line class="l" x1="470" y1="114" x2="516" y2="125" marker-end="url(#arr)"/>
<rect class="b2" x="520" y="62" width="210" height="34" rx="8"/>
<text class="ts" x="625" y="79" text-anchor="middle" dominant-baseline="middle">A 成功，snapshot = 8</text>
<rect class="b4" x="520" y="108" width="210" height="34" rx="8"/>
<text class="ts" x="625" y="125" text-anchor="middle" dominant-baseline="middle">B 失败，期望值已变</text>
<line class="la" x1="625" y1="142" x2="560" y2="150" marker-end="url(#arr-a)"/>
<rect class="bg" x="290" y="152" width="380" height="46" rx="9"/>
<text class="ts" x="480" y="170" text-anchor="middle" dominant-baseline="middle">B 重读 snapshot 8，重算冲突，再提交</text>
<text class="ts" x="480" y="190" text-anchor="middle" dominant-baseline="middle">默认最多重试 4 次，撑不住就直接报错</text>
<text class="ta" x="380" y="222" text-anchor="middle">提交耗时 × 并发写者数 大于提交间隔，就开始雪崩</text>
<rect class="bg" x="40" y="236" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="254" text-anchor="middle" dominant-baseline="middle">10 个作业各自每分钟提交一次，就是每分钟 10 次 CAS</text>
<text class="ts" x="380" y="274" text-anchor="middle" dominant-baseline="middle">降冲突要减少写者或拉长间隔，而不是加大重试次数</text>
</svg>
<figcaption>图 3：单写者时毫无存在感的机制，多写者时会互相顶掉</figcaption>
</figure>'''

FIG_COMPACTION = '''<figure class="fig">
<svg viewBox="0 0 760 260" class="dg" role="img" aria-label="图 3：流式入湖产生的小文件与周期性合并的效果">
<text class="th" x="380" y="28" text-anchor="middle">小文件是按分钟长出来的，要按小时收</text>
<text class="ts" x="24" y="78" dominant-baseline="middle">写入</text>
<rect class="b1" x="90" y="66" width="14" height="24" rx="3"/>
<rect class="b1" x="108" y="66" width="14" height="24" rx="3"/>
<rect class="b1" x="126" y="66" width="14" height="24" rx="3"/>
<rect class="b1" x="144" y="66" width="14" height="24" rx="3"/>
<rect class="b1" x="162" y="66" width="14" height="24" rx="3"/>
<rect class="b1" x="180" y="66" width="14" height="24" rx="3"/>
<rect class="b1" x="198" y="66" width="14" height="24" rx="3"/>
<rect class="b1" x="216" y="66" width="14" height="24" rx="3"/>
<rect class="b1" x="234" y="66" width="14" height="24" rx="3"/>
<rect class="b1" x="252" y="66" width="14" height="24" rx="3"/>
<rect class="b1" x="270" y="66" width="14" height="24" rx="3"/>
<rect class="b1" x="288" y="66" width="14" height="24" rx="3"/>
<text class="ta" x="440" y="78" text-anchor="middle">每分钟 12 个文件，每天 17280 个</text>
<line class="la" x1="200" y1="96" x2="200" y2="124" marker-end="url(#arr-a)"/>
<text class="ts" x="280" y="112" dominant-baseline="middle">每小时 compaction 一次</text>
<rect class="b3" x="90" y="128" width="100" height="24" rx="4"/>
<rect class="b3" x="200" y="128" width="100" height="24" rx="4"/>
<text class="ta" x="440" y="140" text-anchor="middle">合成 256 MB，每天约 94 个</text>
<text class="ta" x="380" y="180" text-anchor="middle">要 open 的文件数从 17280 降到 94</text>
<rect class="bg" x="40" y="196" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="214" text-anchor="middle" dominant-baseline="middle">提交间隔越短，延迟越低，小文件越多，这是同一个旋钮</text>
<text class="ts" x="380" y="234" text-anchor="middle" dominant-baseline="middle">compaction 不是可选项，是流式入湖必须一起上线的配套</text>
</svg>
<figcaption>图 3：每天多一万七千个碎片，一个月后查询就开始喘</figcaption>
</figure>'''


def gen():
    write(
        'storage/hdfs-object', '进阶', ['HDFS', '对象存储', 'S3', '存储底座'],
        'HDFS 与对象存储的取舍：架构差异、一致性与在大数据栈中的定位',
        'HDFS 与对象存储的取舍',
        ['HDFS 是移动计算到数据的分布式文件系统；对象存储是廉价、无限扩展的 HTTP 存储。',
         'HDFS 强一致、适合频繁读写；对象存储高持久低成本，但原子 rename 与随机写弱。',
         '云上数据湖普遍以对象存储为底座，计算引擎通过文件抽象访问。'],
        [
            ('## 一、架构差异', '''
| 维度 | HDFS | 对象存储（S3/OSS） |
| --- | --- | --- |
| 命名空间 | 层级文件系统 | 扁平 bucket + key |
| 一致性 | 强一致（较新版本） | 最终一致（现代服务已改善） |
| 写入 | 支持追加，随机写弱 | 整体 PUT，不支持就地改 |
| rename | 原子且高效 | 昂贵（复制+删除） |
| 成本 | 需自建集群 | 按量付费、极低成本 |
| 扩展 | 受 NameNode 限制 | 近乎无限 |'''),
            ('## 二、对计算引擎的影响', '''
计算引擎的文件抽象必须适配对象存储特性：

- **列格式分块读取**：Parquet/ORC 可按 footer 与 row group 并行读，避免全文件扫描。
- **避免频繁 rename**：提交任务时用「写临时目录 + 元数据提交」替代目录 rename（这正是 Iceberg/Hudi 等表格式的价值之一）。
- **一致性读**：对象存储 list 操作的最终一致性可能导致「刚写的文件看不到」，需要在提交协议层面处理。

''' + FIG_RENAME_COST + '''

rename 的差距不是一个常数，而是一个量级：HDFS 只改 NameNode 里的一条元数据，对象存储却要把全部字节复制一遍再删掉原对象，耗时随文件大小线性增长，而且中途失败会留下两份数据。

这解释了为什么 Hive 那套「写临时目录，成功后 rename 到正式目录」的提交协议在对象存储上会慢到不可接受，也解释了 Iceberg/Hudi 为什么要改成「写好数据文件，再原子地换一次元数据指针」。'''),
            ('## 三、选型建议', '''
- 自建机房、超低延迟访问、强一致需求 → HDFS。
- 云原生、弹性、成本优先、与湖表格式配合 → 对象存储。
- 混合场景常见做法：热数据用 HDFS/本地盘缓存，冷数据落对象存储。'''),
        ],
        fig([(25,60,150,44,'计算引擎','Flink/Spark','b1'),(200,60,160,44,'表格式层','Iceberg/Hudi','b2'),(385,60,160,44,'文件抽象','Parquet/ORC','b3'),(570,60,165,44,'存储底座','HDFS/对象存储','b5')],
            [(175,82,200,82,'l'),(360,82,385,82,'l'),(545,82,570,82,'l')],
            '图 1：从计算引擎到存储底座的层次',
            foot='表格式层屏蔽了对象存储的 rename 与一致性弱点'),
        ('HDFS 强一致，对象存储低成本高扩展，表格式层弥合差异',
         ['对象存储的 rename 昂贵，是许多提交协议优化的根源。',
          '列格式 + 表格式让对象存储可以承担分析型负载。',
          '云上默认选对象存储，但要注意 list 一致性与小文件问题。'],
         ('对象存储不是文件系统', '它没有真正的目录与原子 rename，套用 POSIX 语义会踩坑。')),
        [
            '在对象存储上高频 rename 分区目录，导致提交极慢。',
            '忽略 list 最终一致性，任务刚写完就读导致数据缺失。',
            '小文件海量写入对象存储，元数据与请求成本失控。',
        ],
        [
            ('HDFS 与对象存储的核心差异是什么？', 'HDFS 是强一致的层级文件系统、rename 高效；对象存储是扁平的 HTTP 存储、rename 昂贵但成本低且近乎无限扩展。'),
            ('为什么对象存储上的 rename 是问题？', '它通常要复制再删除，代价高且非原子；表格式用元数据提交替代目录 rename 来规避。'),
            ('列格式为什么适合对象存储？', 'Parquet/ORC 可按 row group 并行读取并通过 footer 定位，避免整文件扫描与随机写。'),
            ('什么时候仍选 HDFS？', '自建机房、要求强一致与低延迟随机读写、已有成熟 HDFS 集群时。'),
        ],
        ('存储底座决定了表格式与提交协议的设计',
         '''
一个 Spark 作业输出 10000 个 128 MB 的文件，走经典的提交协议：先写临时目录，全部成功后 rename 到正式目录。

在 HDFS 上，rename 是 NameNode 上的一次元数据操作：

```text
10000 次 rename × 约 1 ms ≈ 10 秒，而且目录级 rename 是原子的
```

在对象存储上根本没有 rename 这个操作，SDK 的 rename 实际是 COPY 加 DELETE：

```text
单文件 COPY = 128 MB ÷ 100 MB/s ≈ 1.3 s
10000 个文件，并发 64：10000 × 1.3 / 64 ≈ 203 s
```

同样的作业，提交阶段从 10 秒变成 3 分多钟，而且**不是原子的**——中途失败会留下一半在正式目录、一半在临时目录，下游读到的是半成品。

> [!NOTE] 一个常被说错的点
> S3 从 2020 年底起已经是强读后写一致性，「LIST 看不到刚写的文件」这个老问题不存在了。对象存储今天的痛点不是一致性，而是**没有原子的目录 rename**——很多老文章还停在前一个问题上。'''),
        ('提交协议是怎么绕开 rename 的',
         '''
既然 rename 这么贵，三类方案分别从不同角度绕开它：

''' + FIG_COMMIT_PROTOCOL + '''

**一、优化提交器（magic committer）。** 思路是不写临时目录了，直接按目标路径发起 multipart 分片上传，但**不 complete**；等作业确认成功，再统一 complete 所有分片。数据从头到尾只写一次，没有 COPY。代价是要用 S3A 的特定实现，而且依赖分片的生命周期管理——作业失败遗留的未完成分片要靠桶策略清理，否则会一直计费。

**二、表格式提交（Iceberg / Hudi / Delta）。** 更彻底：数据文件写在哪就留在哪，提交时只做一件事——把元数据指针从旧快照原子地换成新快照。这是一次 CAS，和文件数量完全无关，10000 个文件和 1 个文件的提交耗时一样。

**三、什么都不做，接受它。** 批量作业每天跑一次、提交 3 分钟也无所谓的场景，确实不值得为此引入新组件。

前两条路指向同一句话：**把「让一批文件同时可见」这件事，从文件系统操作变成一次元数据操作**。这才是湖表格式存在的根本理由，而不是「支持 ACID 听起来很厉害」。'''))

    write(
        'storage/kafka', '进阶', ['Kafka', '日志', '分区', '消费语义'],
        'Kafka 核心机制：日志模型、分区与消费位点、幂等与事务',
        'Kafka：日志、分区与消费语义',
        ['Kafka 是分布式提交日志：append-only、按分区有序、可重放。',
         '分区是并发与扩展的基本单位，也是 Flink Source 并行度的上限来源。',
         '消费语义由位点提交方式决定；事务与幂等生产者支撑 Exactly-Once 链路。'],
        [
            ('## 一、日志与分区模型', '''
| 概念 | 作用 |
| --- | --- |
| Topic | 一类消息的逻辑分类 |
| Partition | 并发与有序的最小单位 |
| Offset | 分区内消息的唯一位置 |
| Consumer Group | 一组消费者共同消费一个 Topic |

**分区内有序、分区间无序**：需要全局有序时只能单分区，代价是吞吐受限。'''),
            ('## 二、消费语义', '''
- **At-Most-Once**：先处理再提交位点，崩溃可能丢数据。
- **At-Least-Once**：先处理再提交，崩溃可能重复。
- **Exactly-Once**：幂等生产者 + 事务 + 消费者位点与处理结果在同一个事务中提交。

Flink 的 Kafka Connector 把位点作为算子状态纳入 Checkpoint，实现端到端一致性。

''' + FIG_KAFKA_GROUP + '''

**一个分区同一时刻只能被组内一个消费者消费。** 所以消费者比分区多时，多出来的只能空转；想提高消费并行度，唯一的办法是先加分区。

加分区本身也有代价：分区数**只能增不能减**，而且扩分区会改变 key 的哈希归属，原本落在同一分区的 key 可能分散出去，对依赖分区内有序的下游是破坏性的。容量规划时要留出余量。'''),
            ('## 三、关键运维参数', '''
- `retention.ms`：保留时长决定可回放的历史窗口，直接影响 Kappa 架构可行性。
- 分区数：决定最大消费并行度，也影响 broker 负载与文件句柄数。
- `acks=all` + `min.insync.replicas`：不丢数据的前提，但增加写入延迟。'''),
        ],
        fig([(20,60,170,44,'Producer','分区写入','b1'),(215,60,170,44,'Broker 日志','append-only','b2'),(410,60,170,44,'Consumer','按位点读取','b3'),(605,60,135,44,'Flink','位点入状态','b5')],
            [(190,82,215,82,'l'),(385,82,410,82,'l'),(580,82,605,82,'l')],
            '图 1：Kafka 日志模型与 Flink 消费',
            foot='分区数决定 Flink Source 的并行度上限'),
        ('分区内有序、位点可重放、事务支持一致性',
         ['要全局有序就得单分区，吞吐与有序必须权衡。',
          '位点纳入 Flink Checkpoint 是端到端一致性的关键。',
          '保留时长决定 Kappa 架构能否回放足够长的历史。'],
         ('消费组不是广播', '同一消费组内分区被独占；多个组才会各自收到全量消息。')),
        [
            '把 Source 并行度设为远大于分区数，实例空闲。',
            '使用 acks=1 却声称不丢数据。',
            'retention 设得极短，作业失败后无法回放修复。',
        ],
        [
            ('Kafka 为什么分区内有序、分区间无序？', '每个分区是独立 append-only 日志，保证分区内 offset 顺序；跨分区无全局顺序，需要全局有序只能单分区。'),
            ('Flink 如何做到消费 Kafka 的 Exactly-Once？', '把消费位点作为算子状态纳入 Checkpoint，配合幂等生产者与事务写入，实现端到端一致。'),
            ('分区数为什么重要？', '它决定最大消费并行度与吞吐上限，也影响 broker 元数据与文件句柄开销。'),
            ('retention.ms 与 Kappa 架构有什么关系？', '它决定消息可回放的历史窗口；要让流处理重算历史，分区必须保留足够长的时间。'),
        ],
        ('分区定并发，位点定语义，保留期定回放能力',
         '''
分区数不是拍脑袋定的，它被两头夹住。目标：峰值 60 万条/秒，单条约 1 KB。

**写入侧的下限**——单分区写入吞吐保守按 20 MB/s 估：

```text
总吞吐  = 60 万 × 1 KB ≈ 600 MB/s
分区数 ≥ 600 / 20 = 30
```

**消费侧的下限**——Flink 单并行度能处理 5 万条/秒，而消费并行度不能超过分区数：

```text
需要并行度 = 60 万 / 5 万 = 12
分区数    ≥ 12
```

取两者中的大者 30，再留出增长余量，定 48。

为什么非要留余量？因为**分区只能增不能减**，而且增加分区会改变 key 的哈希归属：原来落在分区 3 的 userId，扩容后可能落到分区 9，分区内有序的保证就此断掉。对按 key 有序的场景，扩分区等于一次破坏性变更——不如一开始就多配一点。

最后是另外两个旋钮：`auto.offset.reset` 决定没有位点时从哪开始（`earliest` 还是 `latest`，选错一次就是重算全量或丢一段），`retention.ms` 决定能回放多久。'''),
        ('保留期不是一个配置项，是一张账单',
         '''
接着上面的 600 MB/s 往下算：

''' + FIG_RETENTION_MATH + '''

```text
一天   = 600 MB/s × 86400 s ≈ 51.8 TB
7 天   = 51.8 TB × 7        ≈ 363 TB
3 副本 = 363 TB × 3         ≈ 1.09 PB
```

1 PB 的集群，只为了「万一要重放 7 天」。这个数字一摆出来，讨论就从「保留期配多少」变成了「业务真的需要回放几天」——通常答案是 1 到 3 天，因为更久以前的数据本来就该从湖表里重放，而不是从消息队列。

能压的地方有三个，效果依次递减：

- **缩短保留期**：7 天压到 3 天，直接省一半多，约 466 TB。
- **开压缩**：`compression.type=lz4` 在日志类数据上常有 3 倍左右的压缩比。生产者侧压缩、broker 不解压，CPU 代价很小。
- **分层存储**：较新的版本支持把老日志段放到对象存储，本地盘只留热数据。

> [!TIP] 保留期和回放窗口是同一个数字
> 「存几天」这个决定同时定下了磁盘预算和架构的回放能力上限。改它之前先确认：Kappa 的重放依赖它，CDC 作业的恢复依赖它，故障后追积压的余地也依赖它。'''))

    write(
        'storage/columnar', '进阶', ['Parquet', 'ORC', '列式存储', '谓词下推'],
        '列式存储格式：Parquet 与 ORC 的原理、压缩与查询优化',
        '列式存储格式：Parquet 与 ORC',
        ['分析型查询只读少数列，列式存储把同列数据连续存放，大幅减少 IO。',
         'Parquet 与 ORC 都支持分区统计信息、谓词下推与谓词列裁剪。',
         '小文件与分区设计不当会抵消列式存储的优势。'],
        [
            ('## 一、为什么列式更快', '''
行式存储（如 CSV）读一列要扫描整行；列式存储（Parquet/ORC）按列连续存放：

- **列裁剪**：查询只涉及 3 列，只读这 3 列的数据。
- **压缩更高效**：同列数据类型相同、重复度高，字典编码与 RLE 效果好。
- **向量化**：列式布局便于 CPU 批量处理。

''' + FIG_COLUMNAR_LAYOUT + '''

三种收益叠加在一起才是列式的真正优势：**列裁剪省 IO**（不读的列不从磁盘出来）、**压缩省空间**（同列类型相同、重复度高，字典编码和 RLE 效果远好于混合类型的行）、**谓词下推省整块**（footer 里的 min/max 让不满足条件的整个 Row Group 被跳过）。

反过来看也能解释列式不适合什么：逐行的点查和频繁的单行更新，在列式上要拼装多个列块，反而比行式慢。'''),
            ('## 二、核心概念', '''
| 概念 | 说明 |
| --- | --- |
| Row Group / Stripe | 行的水平切分，是读写与并行的基本单位 |
| Column Chunk | Row Group 内某一列的数据块 |
| Page | 最小编码单位 |
| Footer | 元数据：schema、统计信息（min/max） |
| 谓词下推 | 用统计信息跳过不满足条件的 Row Group |'''),
            ('## 三、实践注意点', '''
- **小文件问题**：文件过小导致元数据膨胀与大量 IO；通过合并（compaction）控制文件大小（通常 128MB~1GB）。
- **分区设计**：按高价值过滤字段分区（如日期），避免分区过细（目录爆炸）或过粗（扫描量大）。
- **排序与 Z-Order**：按常用过滤列排序，提升谓词下推命中率。'''),
        ],
        fig([(20,60,180,44,'Parquet 文件','Row Group × N','b1'),(225,60,180,44,'列块','按列连续','b2'),(430,60,150,44,'统计信息','min/max','b3'),(605,60,135,44,'查询','列裁剪+下推','b5')],
            [(200,82,225,82,'l'),(405,82,430,82,'l'),(580,82,605,82,'l')],
            '图 1：从文件到列块再到谓词下推',
            foot='只读需要的列，并跳过不满足条件的行组'),
        ('列裁剪、压缩编码与谓词下推是列式存储的三板斧',
         ['分析查询天然只读少数列，列式存储减少的是无效 IO。',
          '统计信息越准确，越能跳过无关数据。',
          '小文件会吞噬列式存储的优势，compaction 必不可少。'],
         ('列式不适合高频单行更新', '更新一行要重写整个 row group，OLTP 场景请用行式存储。')),
        [
            '把大量小文件写入对象存储，查询时元数据开销巨大。',
            '按高基数字段（如 userId）分区，产生海量小目录。',
            '假设谓词下推一定生效，忽略统计信息缺失的情况。',
        ],
        [
            ('列式存储为什么适合分析查询？', '分析查询通常只读少数列，列式布局支持列裁剪、高效压缩与向量化处理，显著减少 IO。'),
            ('谓词下推依赖什么？', '依赖文件 footer 中保存的列统计信息（min/max 等），据此跳过不满足条件的 Row Group。'),
            ('什么是小文件问题？如何缓解？', '文件过小导致元数据膨胀与大量 IO；通过 compaction 合并到合理大小（如 128MB~1GB）。'),
            ('分区设计的关键原则是什么？', '按高价值过滤字段（如日期）分区，避免分区过细导致目录爆炸或过粗导致扫描量大。'),
        ],
        ('列裁剪看布局，下推看统计，性能看文件大小',
         '''
一张 200 列、10 亿行的事实表，列式存储后约 1 TB。典型查询：

```sql
SELECT user_id, amount, city
FROM orders
WHERE dt = '2024-06-01'
```

三层削减，每一层砍掉一个数量级：

| 阶段 | 读取量 | 靠什么 |
| --- | --- | --- |
| 行式存储 | 1 TB | 必须整行读出来，再丢掉 197 列 |
| 列裁剪 | 约 15 GB | 只读 3 列，3/200 ≈ 1.5% |
| 谓词下推 | 约 1.5 GB | row group 的 min/max 统计把 90% 的块整块跳过 |

从 1 TB 到 1.5 GB，差了近 700 倍，而 SQL 一个字没改。

但第三层有个前提很容易被忽略：**统计信息能不能用，取决于数据有没有按过滤列聚集**。如果 `dt` 在文件里是随机分布的，每个 row group 的 min/max 都横跨整个日期范围，下推就一个块都跳不掉。所以写入时按 `dt` 分区或排序，和建索引是一个性质的事——**它不是查询优化，是写入时就要做的决定**。'''),
        ('文件切多大，是查询性能里最被低估的一个数',
         '''
同样 1 TB 数据，切成不同大小，差别不在存储，在查询：

''' + FIG_FILE_SIZE + '''

**2 MB 一个，50 万个文件。** 每读一个 Parquet 文件至少要：open、读 footer（几 KB 的元数据）、解析 schema 和统计。在对象存储上一次 open 的往返就是几十毫秒，50 万次即使并发 100 也要分钟级，而真正读数据可能只要几秒。更糟的是调度：引擎要为这些文件生成几十万个 task，光调度开销就压垮了作业。

**4 GB 一个，250 个文件。** 另一个极端。并行度被文件数卡死在 250，加再多机器也没用；row group 的裁剪虽然还在，但一个任务要串行读完 4 GB，长尾很明显。

**256 MB 一个，4000 个文件。** 元数据开销可以忽略，并行度够用，和 HDFS block 大小、对象存储的分片建议也都对得上。经验区间是 128 MB 到 512 MB。

流式写入天然产生小文件：每次 checkpoint 提交一批，间隔越短文件越碎。所以**凡是有流式写入的湖表，compaction 就不是可选项**，而是和写入作业一起上线的配套设施。'''))

    write(
        'storage/lakehouse', '深入', ['Iceberg', 'Hudi', 'Delta Lake', 'ACID'],
        '数据湖表格式对比：Iceberg、Hudi、Delta Lake 的核心机制',
        '数据湖表格式：Iceberg、Hudi、Delta',
        ['湖表格式在对象存储之上提供 ACID、schema 演进与时间旅行，让数据湖具备表语义。',
         '三者都通过元数据层管理文件清单，避免昂贵且非原子的目录 rename。',
         'Iceberg 偏通用与引擎中立，Hudi 偏增量更新，Delta 与 Spark 生态绑定紧密。'],
        [
            ('## 一、为什么需要表格式', '''
直接在对象存储上放 Parquet 文件有三大问题：**无 ACID**（写入中途失败留下脏数据）、**无 schema 演进**（改字段困难）、**无快照隔离**（读写互相干扰）。

表格式通过「数据文件 + 元数据文件 + 提交协议」解决这些问题的同时，保留对象存储的低成本与弹性。

''' + FIG_SNAPSHOT_COMMIT + '''

核心机制只有一条：**提交 = 原子地换一次快照指针**。数据文件可以慢慢写、分批写，只要指针没切，读者看到的始终是上一个完整版本；指针一切，新版本整体生效。写到一半失败，指针没动，脏文件就是一堆没人引用的垃圾，清理掉即可。

旧快照默认保留，这同时带来两个能力：**回滚**（指针换回去）和**时间旅行**（直接读旧 snapshot）。代价是要定期做过期清理，否则元数据和孤儿文件会越积越多。'''),
            ('## 二、三者对比', '''
| 维度 | Iceberg | Hudi | Delta Lake |
| --- | --- | --- | --- |
| 元数据 | 分层 manifest + snapshot | timeline + commit 元数据 | transaction log（_delta_log） |
| 强项 | 引擎中立、分区演进、快照管理 | 增量更新、Upsert/Delete、近实时 | Spark 集成、批流统一 |
| 并发 | 乐观并发控制 | 乐观并发 + 锁 | 乐观并发控制 |
| 典型场景 | 多引擎共享湖 | CDC 更新频繁 | Spark 数仓 |'''),
            ('## 三、关键能力', '''
- **时间旅行**：按 snapshot 读取历史版本，支持回滚与审计。
- **Schema 演进**：加列、改列名不重写数据。
- **分区演进**：调整分区策略无需迁移历史数据（Iceberg 强项）。
- **ACID 提交**：原子切换 snapshot，读者不会看到半写状态。'''),
        ],
        fig([(20,60,170,44,'数据文件','Parquet/ORC','b1'),(215,60,170,44,'元数据层','manifest/log','b2'),(410,60,170,44,'提交协议','原子换快照','b3'),(605,60,135,44,'引擎','Flink/Spark','b5')],
            [(190,82,215,82,'l'),(385,82,410,82,'l'),(580,82,605,82,'l')],
            '图 1：湖表格式在数据文件与引擎之间的元数据层',
            foot='原子切换快照替代目录 rename'),
        ('元数据层 + 原子提交 + 快照 = 数据湖的表语义',
         ['三者差异在元数据组织与强项场景，本质都在解决对象存储上的表语义。',
          'Iceberg 的分区演进与引擎中立性突出；Hudi 擅长频繁 upsert；Delta 与 Spark 最紧密。',
          '时间旅行让数据可回滚，是数据质量治理的重要抓手。'],
         ('湖表格式不等于数据库', '它提供表级 ACID 与快照，但不提供行级事务与索引，也不要当 OLTP 用。')),
        [
            '把湖表当数据库做高频单行更新，性能与成本失控。',
            '直接操作底层文件绕过表格式元数据，破坏 ACID。',
            '忽略小文件 compaction，元数据膨胀拖慢查询。',
        ],
        [
            ('为什么数据湖需要表格式？', '对象存储缺乏 ACID、schema 演进与快照隔离；表格式用元数据层与提交协议补上这些表语义。'),
            ('Iceberg、Hudi、Delta 各自强项是什么？', 'Iceberg 引擎中立与分区演进；Hudi 增量更新与 upsert；Delta 与 Spark 生态深度集成。'),
            ('什么是时间旅行？有什么用？', '按快照读取历史版本数据，用于回滚、审计与问题复现。'),
            ('为什么湖表格式能规避对象存储 rename 问题？', '它通过原子切换元数据快照来提交变更，而不是对目录做 rename。'),
        ],
        ('先理解元数据层，再比较三者强项',
         '''
Iceberg 的一次提交，元数据是一条链：

```text
catalog 里的指针
  └─ metadata.json     表的当前状态，含快照列表
       └─ manifest list  这个快照包含哪些 manifest
            └─ manifest    各自管哪些数据文件，附带列统计
                 └─ data files  真正的 Parquet
```

读的时候自顶向下走，每一层都能剪枝：manifest list 按分区范围剪，manifest 按列统计剪，真正打开的数据文件可能只占总数的百分之几。

写的时候反过来：先把数据文件写好（这一步可以很慢，不影响任何读者），然后生成新的 manifest 和 manifest list，最后**把 catalog 里的指针从旧 metadata.json 原子地换成新的**。整个提交的原子性，就落在最后这一次指针替换上。

这条链同时解释了三件事：为什么提交耗时和文件数无关（只换指针），为什么能时间旅行（旧快照的 manifest 还在），以及为什么会有「孤儿文件」（提交失败时数据文件已经写出去了，但没人引用）——所以 Iceberg 要配 `remove_orphan_files` 定期清理。'''),
        ('乐观并发：写的人一多，就开始互相顶掉',
         '''
那次「原子地换指针」是一个 compare-and-swap：

''' + FIG_ICEBERG_CAS + '''

作业读到当前快照是 7，算完之后尝试把指针从 7 换成 8。如果这期间别人已经换成了 8，CAS 失败，它必须重读、重新生成元数据、再试一次。

单写者的时候这套机制毫无存在感。多写者就不一样了，把数字代进去：

```text
10 个 Flink 作业写同一张表
每个作业每 1 分钟 commit 一次
→ 每分钟 10 次提交，平均间隔 6 秒
```

只要一次 commit 的耗时明显小于 6 秒，大家错峰就过去了。但 commit 耗时会随表的 manifest 数量增长——表越大、小文件越多，读写元数据越慢。等它涨到 6 秒以上，冲突就开始常态化：重试本身又占用时间，进一步推高耗时，形成正反馈。默认重试次数只有 4，撑不住就直接报错。

解法的方向是**减少写者或拉长间隔**，不是加大重试次数：

- 区分操作类型：纯追加的提交冲突后重试通常能很快合并通过，真正难受的是 overwrite、delete 这类要做校验的提交——把它们错开排期，别和流式写入挤在一起。
- 多个作业写同一张表时，让它们各自写不重叠的分区，减少校验范围。
- 把 commit 间隔从 1 分钟拉到 5 分钟，用延迟换提交频率。
- 定期 compaction 和过期快照，控制 manifest 数量，让单次 commit 一直很快。'''))

    write(
        'storage/lakehouse-arch', '进阶', ['湖仓一体', '数据治理', '元数据', '架构'],
        '湖仓一体架构与治理：分层设计、元数据管理与数据质量',
        '湖仓一体架构与治理',
        ['湖仓一体 = 数据湖的开放低成本存储 + 数据仓库的治理与性能。',
         '核心是统一存储层（湖表）+ 多引擎访问 + 元数据与治理贯穿。',
         '架构成败常取决于治理（血缘、质量、权限），而不是引擎选型。'],
        [
            ('## 一、典型分层', '''
| 层 | 内容 | 特点 |
| --- | --- | --- |
| ODS | 原始数据（CDC、日志） | 保真、可回放 |
| DWD | 清洗后的明细 | 一致口径 |
| DWS | 轻度汇总 | 复用度高 |
| ADS | 应用数据集市 | 面向具体场景 |

与传统数仓不同，湖仓各层通常落在**统一的湖表存储**上，通过元数据管理而非物理搬迁区分层级。

''' + FIG_LAKEHOUSE_LAYERS + '''

分层还是那四层，变的是**层与层之间不再需要把数据搬一遍**。ODS 到 ADS 都在同一套湖表上，靠表和元数据区分，省掉了传统数仓里大量的导入导出作业。

这也是判断"是不是真的湖仓"的标准：同一张表能不能既被 Flink 实时写入、又被 Spark 离线重算和 Trino 查询。做不到，就还是实时一套、离线一套的 Lambda，只是换了个名字。'''),
            ('## 二、治理三件套', '''
- **元数据与血缘**：字段级血缘让变更影响可评估，表结构可发现。
- **数据质量**：空值率、唯一性、波动检测；在进入下游前拦截脏数据。
- **权限与合规**：列级权限、脱敏、审计日志，满足监管要求。'''),
            ('## 三、实时与离线融合', '''
湖表格式让 Flink 实时写入与 Spark 离线修正落到同一张表：

- 实时链路写入 ODS/DWD，分钟级可见。
- 离线任务做全量校正与重算，写入同一表的不同 snapshot。
- 对外通过统一查询引擎（Trino/Spark）提供一致口径。

> [!TIP] 避免新 Lambda
> 湖仓的目标是让实时与离线共享存储与口径，而不是两套存储两套表。判断标准：同一张表能否同时被实时写与离线读。'''),
        ],
        fig([(20,60,150,44,'ODS','原始/可回放','b1'),(195,60,150,44,'DWD','清洗明细','b2'),(370,60,150,44,'DWS','汇总复用','b3'),(545,60,195,44,'ADS','应用场景','b5')],
            [(170,82,195,82,'l'),(345,82,370,82,'l'),(520,82,545,82,'l')],
            '图 1：湖仓分层，各层共享统一湖表存储',
            foot='治理（血缘/质量/权限）横切所有层'),
        ('统一存储 + 多引擎 + 强治理是湖仓一体的三要素',
         ['分层是逻辑组织，物理上共享湖表存储避免数据重复。',
          '治理决定平台能否长期可维护，不是附加选项。',
          '实时与离线写同一张表，才能真正避免新 Lambda。'],
         ('湖仓不是把数据湖改名', '没有表格式、元数据与治理支撑，只是把文件堆在对象存储上。')),
        [
            '实时与离线各建一套表，形成新的 Lambda 架构。',
            '缺少血缘，上游字段变更导致下游大面积事故。',
            '忽略权限与脱敏，数据开放带来合规风险。',
        ],
        [
            ('湖仓一体的核心特征是什么？', '统一湖表存储、多引擎访问、治理横切各层；兼具数据湖的开放性与数仓的治理能力。'),
            ('为什么说治理决定架构成败？', '缺乏血缘、质量与权限，数据会变成不可信的沼泽，平台无法规模化与合规使用。'),
            ('如何避免「新 Lambda」？', '让实时与离线写入同一张湖表、共享口径与存储，而不是两套链路两套表。'),
            ('湖仓分层为什么是逻辑分层？', '各层通过元数据与表组织区分，物理上共享统一存储，避免数据搬迁与重复。'),
        ],
        ('先建统一存储与治理，再谈实时离线融合',
         '''
湖仓分层落在 Iceberg 上，四层各自是什么样：

| 层 | 内容 | 写入方式 | 刷新频率 | 谁读 |
| --- | --- | --- | --- | --- |
| ODS | 贴源明细，不做加工 | Flink CDC 入湖，upsert | 分钟级 | 下游计算，不对业务开放 |
| DWD | 清洗、打平、补维度 | Flink 流式 + Spark 回补 | 分钟级 | 分析师、下游作业 |
| DWS | 轻度汇总，按主题组织 | Spark 批或 Flink 窗口 | 小时级 | BI、报表 |
| ADS | 面向应用的结果表 | 批或流，视场景 | 分钟到小时 | 应用、大屏 |

顺序很重要：**先把 ODS 和 DWD 建在同一套存储和同一套治理上，再谈实时离线融合**。

反过来做是什么样子？为了快速出成果，先搭一条 Flink 实时链路直通 ADS，离线那条还留在 Hive 上。两条链路各有各的表、各有各的口径、各有各的权限。半年后想统一，才发现两边的 DWD 根本对不上——于是造出了一个比 Lambda 更复杂的新 Lambda，只是中间换成了湖表。

判断有没有走偏，有个很简单的问题：**同一个指标，实时和离线读的是不是同一张 DWD 表？** 答案是「不是」的话，融合就还没发生。'''),
        ('流式入湖的小文件，是按分钟长出来的',
         '''
实时链路和湖表的第一个摩擦点就是文件粒度：

''' + FIG_COMPACTION + '''

Flink 每次 checkpoint 提交一批数据文件。并行度 12、checkpoint 间隔 1 分钟：

```text
每分钟 12 个文件 × 60 × 24 = 17280 个文件/天
日流量 24 GB  →  平均每个文件约 1.4 MB
```

这些文件单看都没问题，加起来就是一张「每天多一万七千个碎片」的表。一个月后查询要 open 五十多万个文件，而数据总共才 700 GB。

compaction 按小时跑，把每小时的 720 个碎片合成 256 MB 的文件：

```text
24 GB / 256 MB ≈ 94 个文件/天
```

从 17280 降到 94，查询侧的元数据开销基本消失。

配套还有两件事常被漏掉：

- **过期快照（expire_snapshots）**：compaction 之后旧文件还被老快照引用着，不过期就一个字节都删不掉，存储只增不减。
- **清理孤儿文件（remove_orphan_files）**：失败的提交会留下没人引用的数据文件，它们不在任何快照里，只能靠这个命令扫出来。

这三件事——合并、过期、清理——是湖表的日常运维，和「建表」这种一次性动作不同。**没有人跑它们，湖仓半年后就会变成一个又慢又贵的沼泽。**'''))

if __name__ == '__main__':
    gen()
    print('gen_storage done')
