#!/usr/bin/env python3
"""计算引擎生态：Spark、Flink vs Spark、Hive、Trino，共 4 篇。"""
from pagegen import write, fig

# 页内第二张图：手写 SVG（pagegen.fig 只支持单行方块流程图）。
# 注意 <figure> 内部不能有空行，check.py 会校验。
FIG_STAGE_SPLIT = '''<figure class="fig">
<svg viewBox="0 0 760 250" class="dg" role="img" aria-label="图 2：Spark 按宽依赖切分 Stage，窄依赖在 Stage 内串成流水线">
<text class="th" x="380" y="30" text-anchor="middle">宽依赖处切 Stage，窄依赖串成流水线</text>
<rect class="bg" x="40" y="56" width="310" height="130" rx="10"/>
<text class="th" x="195" y="76" text-anchor="middle">Stage 1</text>
<rect class="b1" x="55" y="92" width="70" height="28" rx="6"/>
<text class="ts" x="90" y="106" text-anchor="middle" dominant-baseline="middle">P0</text>
<line class="la" x1="125" y1="106" x2="145" y2="106" marker-end="url(#arr-a)"/>
<rect class="b2" x="145" y="92" width="70" height="28" rx="6"/>
<text class="ts" x="180" y="106" text-anchor="middle" dominant-baseline="middle">map</text>
<line class="la" x1="215" y1="106" x2="235" y2="106" marker-end="url(#arr-a)"/>
<rect class="b2" x="235" y="92" width="100" height="28" rx="6"/>
<text class="ts" x="285" y="106" text-anchor="middle" dominant-baseline="middle">filter</text>
<rect class="b1" x="55" y="132" width="70" height="28" rx="6"/>
<text class="ts" x="90" y="146" text-anchor="middle" dominant-baseline="middle">P1</text>
<line class="la" x1="125" y1="146" x2="145" y2="146" marker-end="url(#arr-a)"/>
<rect class="b2" x="145" y="132" width="70" height="28" rx="6"/>
<text class="ts" x="180" y="146" text-anchor="middle" dominant-baseline="middle">map</text>
<line class="la" x1="215" y1="146" x2="235" y2="146" marker-end="url(#arr-a)"/>
<rect class="b2" x="235" y="132" width="100" height="28" rx="6"/>
<text class="ts" x="285" y="146" text-anchor="middle" dominant-baseline="middle">filter</text>
<text class="ts" x="195" y="174" text-anchor="middle">窄依赖：同一 Task 内流水线</text>
<text class="ts" x="390" y="78" text-anchor="middle">shuffle</text>
<line class="la" x1="335" y1="106" x2="430" y2="110" marker-end="url(#arr-a)"/>
<line class="la" x1="335" y1="106" x2="430" y2="150" marker-end="url(#arr-a)"/>
<line class="la" x1="335" y1="146" x2="430" y2="110" marker-end="url(#arr-a)"/>
<line class="la" x1="335" y1="146" x2="430" y2="150" marker-end="url(#arr-a)"/>
<rect class="bg" x="430" y="56" width="290" height="130" rx="10"/>
<text class="th" x="575" y="76" text-anchor="middle">Stage 2</text>
<rect class="b3" x="445" y="96" width="110" height="28" rx="6"/>
<text class="ts" x="500" y="110" text-anchor="middle" dominant-baseline="middle">reduce</text>
<line class="la" x1="555" y1="110" x2="570" y2="110" marker-end="url(#arr-a)"/>
<rect class="b5" x="570" y="96" width="135" height="28" rx="6"/>
<text class="ts" x="637" y="110" text-anchor="middle" dominant-baseline="middle">输出</text>
<rect class="b3" x="445" y="136" width="110" height="28" rx="6"/>
<text class="ts" x="500" y="150" text-anchor="middle" dominant-baseline="middle">reduce</text>
<line class="la" x1="555" y1="150" x2="570" y2="150" marker-end="url(#arr-a)"/>
<rect class="b5" x="570" y="136" width="135" height="28" rx="6"/>
<text class="ts" x="637" y="150" text-anchor="middle" dominant-baseline="middle">输出</text>
<text class="ts" x="575" y="176" text-anchor="middle">宽依赖：必须等上游全部写完</text>
<rect class="bg" x="40" y="196" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="214" text-anchor="middle" dominant-baseline="middle">Stage 边界 = shuffle 边界：下游必须等上游所有分区写完才能开始</text>
<text class="ts" x="380" y="234" text-anchor="middle" dominant-baseline="middle">所以 shuffle 既是性能瓶颈，也是数据倾斜最容易暴露的地方</text>
</svg>
<figcaption>图 2：中间那把交叉的箭头就是 Stage 的分界线</figcaption>
</figure>'''

FIG_MICROBATCH_VS_EVENT = '''<figure class="fig">
<svg viewBox="0 0 760 240" class="dg" role="img" aria-label="图 2：微批处理与逐事件处理在延迟上的差别">
<text class="th" x="380" y="30" text-anchor="middle">微批攒一攒再算，逐条来一条算一条</text>
<text class="ts" x="40" y="82" dominant-baseline="middle">Spark 微批</text>
<rect class="b4" x="130" y="66" width="150" height="32" rx="7"/>
<text class="ts" x="205" y="82" text-anchor="middle" dominant-baseline="middle">攒 1 秒</text>
<line class="la" x1="280" y1="82" x2="305" y2="82" marker-end="url(#arr-a)"/>
<rect class="b4" x="305" y="66" width="150" height="32" rx="7"/>
<text class="ts" x="380" y="82" text-anchor="middle" dominant-baseline="middle">一次性算完</text>
<line class="la" x1="455" y1="82" x2="480" y2="82" marker-end="url(#arr-a)"/>
<rect class="b4" x="480" y="66" width="130" height="32" rx="7"/>
<text class="ts" x="545" y="82" text-anchor="middle" dominant-baseline="middle">输出</text>
<text class="ta" x="630" y="82" dominant-baseline="middle">延迟≈批间隔</text>
<text class="ts" x="40" y="142" dominant-baseline="middle">Flink 逐条</text>
<rect class="b2" x="130" y="126" width="150" height="32" rx="7"/>
<text class="ts" x="205" y="142" text-anchor="middle" dominant-baseline="middle">来一条</text>
<line class="la" x1="280" y1="142" x2="305" y2="142" marker-end="url(#arr-a)"/>
<rect class="b2" x="305" y="126" width="150" height="32" rx="7"/>
<text class="ts" x="380" y="142" text-anchor="middle" dominant-baseline="middle">立即处理</text>
<line class="la" x1="455" y1="142" x2="480" y2="142" marker-end="url(#arr-a)"/>
<rect class="b2" x="480" y="126" width="130" height="32" rx="7"/>
<text class="ts" x="545" y="142" text-anchor="middle" dominant-baseline="middle">立即输出</text>
<text class="ta" x="630" y="142" dominant-baseline="middle">延迟≈毫秒级</text>
<rect class="bg" x="40" y="176" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="194" text-anchor="middle" dominant-baseline="middle">微批的延迟下限就是批间隔，调小批间隔会让调度开销占比急升</text>
<text class="ts" x="380" y="214" text-anchor="middle" dominant-baseline="middle">所以「Spark 也能实时」没错，但秒级以下和精细事件时间是另一回事</text>
</svg>
<figcaption>图 2：延迟差的不是实现快慢，是模型本身的下限</figcaption>
</figure>'''

FIG_PARTITION_BUCKET = '''<figure class="fig">
<svg viewBox="0 0 760 290" class="dg" role="img" aria-label="图 2：Hive 分区分目录、分桶在目录内分文件">
<text class="th" x="380" y="30" text-anchor="middle">分区是分目录，分桶是目录内分文件</text>
<rect class="b1" x="310" y="56" width="140" height="32" rx="7"/>
<text class="ts" x="380" y="72" text-anchor="middle" dominant-baseline="middle">表 orders</text>
<line class="la" x1="380" y1="88" x2="150" y2="116" marker-end="url(#arr-a)"/>
<line class="la" x1="380" y1="88" x2="380" y2="116" marker-end="url(#arr-a)"/>
<line class="la" x1="380" y1="88" x2="610" y2="116" marker-end="url(#arr-a)"/>
<rect class="b2" x="60" y="116" width="180" height="32" rx="7"/>
<text class="ts" x="150" y="132" text-anchor="middle" dominant-baseline="middle">dt=2024-01-01</text>
<rect class="b2" x="290" y="116" width="180" height="32" rx="7"/>
<text class="ts" x="380" y="132" text-anchor="middle" dominant-baseline="middle">dt=2024-01-02</text>
<rect class="b2" x="520" y="116" width="180" height="32" rx="7"/>
<text class="ts" x="610" y="132" text-anchor="middle" dominant-baseline="middle">dt=2024-01-03</text>
<text class="ts" x="380" y="164" text-anchor="middle">① 分区：按 dt 分目录，查询时裁剪掉无关目录</text>
<line class="la" x1="380" y1="148" x2="380" y2="176" marker-end="url(#arr-a)"/>
<rect class="b3" x="200" y="176" width="110" height="30" rx="7"/>
<text class="ts" x="255" y="191" text-anchor="middle" dominant-baseline="middle">bucket 0</text>
<rect class="b3" x="325" y="176" width="110" height="30" rx="7"/>
<text class="ts" x="380" y="191" text-anchor="middle" dominant-baseline="middle">bucket 1</text>
<rect class="b3" x="450" y="176" width="110" height="30" rx="7"/>
<text class="ts" x="505" y="191" text-anchor="middle" dominant-baseline="middle">bucket 2</text>
<text class="ts" x="380" y="222" text-anchor="middle">② 分桶：按 user_id 哈希分文件，join 和采样能少扫很多</text>
<rect class="bg" x="40" y="232" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="250" text-anchor="middle" dominant-baseline="middle">分区字段基数要低（日期好，userId 灾难）——高基数会造出海量小目录</text>
<text class="ts" x="380" y="270" text-anchor="middle" dominant-baseline="middle">分桶数一旦定下就不好改，改了要重写数据</text>
</svg>
<figcaption>图 2：分区裁掉的是目录，分桶裁掉的是目录里的文件</figcaption>
</figure>'''

FIG_FEDERATION = '''<figure class="fig">
<svg viewBox="0 0 760 300" class="dg" role="img" aria-label="图 2：Trino 用一条 SQL 关联三个不同数据源">
<text class="th" x="380" y="30" text-anchor="middle">一条 SQL 跨三个源，数据不用先搬到一起</text>
<rect class="b1" x="250" y="56" width="260" height="38" rx="8"/>
<text class="tm" x="380" y="75" text-anchor="middle" dominant-baseline="middle">SELECT * FROM hive.o JOIN mysql.u</text>
<line class="la" x1="380" y1="94" x2="380" y2="116" marker-end="url(#arr-a)"/>
<rect class="b2" x="280" y="116" width="200" height="34" rx="8"/>
<text class="ts" x="380" y="133" text-anchor="middle" dominant-baseline="middle">Trino Coordinator</text>
<line class="la" x1="330" y1="150" x2="160" y2="180" marker-end="url(#arr-a)"/>
<line class="la" x1="380" y1="150" x2="380" y2="180" marker-end="url(#arr-a)"/>
<line class="la" x1="430" y1="150" x2="600" y2="180" marker-end="url(#arr-a)"/>
<rect class="b3" x="60" y="180" width="200" height="34" rx="8"/>
<text class="ts" x="160" y="197" text-anchor="middle" dominant-baseline="middle">Hive Connector</text>
<rect class="b3" x="280" y="180" width="200" height="34" rx="8"/>
<text class="ts" x="380" y="197" text-anchor="middle" dominant-baseline="middle">MySQL Connector</text>
<rect class="b3" x="500" y="180" width="200" height="34" rx="8"/>
<text class="ts" x="600" y="197" text-anchor="middle" dominant-baseline="middle">Kafka Connector</text>
<text class="ts" x="160" y="232" text-anchor="middle">事实表，大</text>
<text class="ts" x="380" y="232" text-anchor="middle">维表，小</text>
<text class="ts" x="600" y="232" text-anchor="middle">实时流</text>
<rect class="bg" x="40" y="244" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="262" text-anchor="middle" dominant-baseline="middle">省掉了把维表 ETL 到数仓的链路，适合临时分析和跨源核对</text>
<text class="ts" x="380" y="282" text-anchor="middle" dominant-baseline="middle">但跨源 join 的速度由最慢的那个源决定，高频稳定查询还是该落到统一存储</text>
</svg>
<figcaption>图 2：省掉的是搬运，付出的是"最慢的源说了算"</figcaption>
</figure>'''

FIG_SHUFFLE_IO = '''<figure class="fig">
<svg viewBox="0 0 760 274" class="dg" role="img" aria-label="图 3：一次宽依赖 shuffle 的落盘与网络传输路径">
<text class="th" x="380" y="28" text-anchor="middle">一次宽依赖，数据要完整落一次盘再过一次网</text>
<text class="ts" x="24" y="115" dominant-baseline="middle">Map 端</text>
<rect class="b1" x="80" y="62" width="100" height="30" rx="7"/>
<text class="ts" x="130" y="77" text-anchor="middle" dominant-baseline="middle">map 1</text>
<rect class="b1" x="80" y="100" width="100" height="30" rx="7"/>
<text class="ts" x="130" y="115" text-anchor="middle" dominant-baseline="middle">map 2</text>
<rect class="b1" x="80" y="138" width="100" height="30" rx="7"/>
<text class="ts" x="130" y="153" text-anchor="middle" dominant-baseline="middle">map 3</text>
<line class="la" x1="180" y1="77" x2="246" y2="90" marker-end="url(#arr-a)"/>
<line class="la" x1="180" y1="115" x2="246" y2="118" marker-end="url(#arr-a)"/>
<line class="la" x1="180" y1="153" x2="246" y2="146" marker-end="url(#arr-a)"/>
<rect class="b4" x="250" y="62" width="170" height="116" rx="9"/>
<text class="ts" x="335" y="86" text-anchor="middle" dominant-baseline="middle">本地磁盘上的 shuffle 文件</text>
<text class="ts" x="335" y="110" text-anchor="middle" dominant-baseline="middle">每个 map 给每个 reduce</text>
<text class="ts" x="335" y="132" text-anchor="middle" dominant-baseline="middle">各写一个块</text>
<text class="ts" x="335" y="156" text-anchor="middle" dominant-baseline="middle">总量 = 全部数据</text>
<line class="la" x1="420" y1="90" x2="496" y2="77" marker-end="url(#arr-a)"/>
<line class="la" x1="420" y1="118" x2="496" y2="115" marker-end="url(#arr-a)"/>
<line class="la" x1="420" y1="146" x2="496" y2="153" marker-end="url(#arr-a)"/>
<rect class="b3" x="500" y="62" width="110" height="30" rx="7"/>
<text class="ts" x="555" y="77" text-anchor="middle" dominant-baseline="middle">reduce 1</text>
<rect class="b3" x="500" y="100" width="110" height="30" rx="7"/>
<text class="ts" x="555" y="115" text-anchor="middle" dominant-baseline="middle">reduce 2</text>
<rect class="b3" x="500" y="138" width="110" height="30" rx="7"/>
<text class="ts" x="555" y="153" text-anchor="middle" dominant-baseline="middle">reduce 3</text>
<text class="ta" x="380" y="204" text-anchor="middle">map 端写 1 TB 到本地盘，reduce 端再从网络拉 1 TB</text>
<rect class="bg" x="40" y="220" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="238" text-anchor="middle" dominant-baseline="middle">200 个 map × 200 个 reduce = 4 万个块，每块都要单独寻址</text>
<text class="ts" x="380" y="258" text-anchor="middle" dominant-baseline="middle">所以优化的第一问永远是：这次 shuffle 能不能避免</text>
</svg>
<figcaption>图 3：shuffle 的代价是一次完整落盘加一次完整网络传输</figcaption>
</figure>'''

FIG_MIGRATION_PORT = '''<figure class="fig">
<svg viewBox="0 0 760 316" class="dg" role="img" aria-label="图 3：Spark 到 Flink 迁移时各部分的可移植程度">
<text class="th" x="380" y="28" text-anchor="middle">迁移时真正贵的，不是 API</text>
<rect class="b2" x="40" y="58" width="180" height="30" rx="7"/>
<text class="ts" x="130" y="73" text-anchor="middle" dominant-baseline="middle">业务逻辑与 UDF</text>
<text class="ta" x="240" y="78">大体可移植，改的是算子名</text>
<rect class="b3" x="40" y="96" width="180" height="30" rx="7"/>
<text class="ts" x="130" y="111" text-anchor="middle" dominant-baseline="middle">SQL</text>
<text class="ta" x="240" y="116">语法接近，时间函数与窗口要逐条核</text>
<rect class="b4" x="40" y="134" width="180" height="30" rx="7"/>
<text class="ts" x="130" y="149" text-anchor="middle" dominant-baseline="middle">时间语义</text>
<text class="ta" x="240" y="154">事件时间、水位、迟到策略整体重设计</text>
<rect class="b4" x="40" y="172" width="180" height="30" rx="7"/>
<text class="ts" x="130" y="187" text-anchor="middle" dominant-baseline="middle">状态</text>
<text class="ta" x="240" y="192">迁不过去，只能从历史数据重跑一遍</text>
<rect class="b4" x="40" y="210" width="180" height="30" rx="7"/>
<text class="ts" x="130" y="225" text-anchor="middle" dominant-baseline="middle">快照</text>
<text class="ta" x="240" y="230">两边的快照格式跨引擎完全不兼容</text>
<text class="ta" x="380" y="256" text-anchor="middle">前两项是工作量，后三项是必须重新来过</text>
<rect class="bg" x="40" y="264" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="282" text-anchor="middle" dominant-baseline="middle">状态迁不过去，意味着切换当天要留出重跑历史的时间窗</text>
<text class="ts" x="380" y="302" text-anchor="middle" dominant-baseline="middle">更现实的做法是两边并行跑一段，对完数再切流量</text>
</svg>
<figcaption>图 3：先估 API 改写量，恰恰是把最便宜的一块当成了全部</figcaption>
</figure>'''

FIG_METASTORE_HUB = '''<figure class="fig">
<svg viewBox="0 0 760 316" class="dg" role="img" aria-label="图 3：Metastore 作为多引擎共享的元数据中枢与单点">
<text class="th" x="380" y="28" text-anchor="middle">Metastore 是中枢，也是单点</text>
<rect class="b1" x="60" y="56" width="130" height="32" rx="8"/>
<text class="ts" x="125" y="72" text-anchor="middle" dominant-baseline="middle">Hive</text>
<rect class="b1" x="570" y="56" width="130" height="32" rx="8"/>
<text class="ts" x="635" y="72" text-anchor="middle" dominant-baseline="middle">Spark SQL</text>
<rect class="b1" x="60" y="192" width="130" height="32" rx="8"/>
<text class="ts" x="125" y="208" text-anchor="middle" dominant-baseline="middle">Flink SQL</text>
<rect class="b1" x="570" y="192" width="130" height="32" rx="8"/>
<text class="ts" x="635" y="208" text-anchor="middle" dominant-baseline="middle">Trino</text>
<line class="la" x1="190" y1="72" x2="296" y2="124" marker-end="url(#arr-a)"/>
<line class="la" x1="570" y1="72" x2="464" y2="124" marker-end="url(#arr-a)"/>
<line class="la" x1="190" y1="208" x2="296" y2="158" marker-end="url(#arr-a)"/>
<line class="la" x1="570" y1="208" x2="464" y2="158" marker-end="url(#arr-a)"/>
<rect class="b5" x="300" y="112" width="160" height="56" rx="9"/>
<text class="ts" x="380" y="132" text-anchor="middle" dominant-baseline="middle">Hive Metastore</text>
<text class="ts" x="380" y="154" text-anchor="middle" dominant-baseline="middle">表、分区、字段</text>
<text class="ta" x="380" y="248" text-anchor="middle">它挂了，四个引擎一起查不了表</text>
<rect class="bg" x="40" y="262" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="280" text-anchor="middle" dominant-baseline="middle">一张表 10 万分区，一次查询就要从它拉 10 万条分区记录</text>
<text class="ts" x="380" y="300" text-anchor="middle" dominant-baseline="middle">所以它要做高可用，而且分区数要控制在万级以内</text>
</svg>
<figcaption>图 3：Hive 最有生命力的不是执行引擎，是这张共享的元数据表</figcaption>
</figure>'''

FIG_SPILL_VS_FAIL = '''<figure class="fig">
<svg viewBox="0 0 760 306" class="dg" role="img" aria-label="图 3：内存放不下时 Spark 落盘重试与 Trino 直接失败的对比">
<text class="th" x="380" y="28" text-anchor="middle">放不下的时候，两个引擎的反应不一样</text>
<rect class="b1" x="270" y="56" width="220" height="36" rx="8"/>
<text class="ts" x="380" y="74" text-anchor="middle" dominant-baseline="middle">build 端放得进内存吗</text>
<line class="la" x1="340" y1="92" x2="210" y2="124" marker-end="url(#arr-a)"/>
<line class="la" x1="420" y1="92" x2="550" y2="124" marker-end="url(#arr-a)"/>
<rect class="b3" x="80" y="128" width="240" height="40" rx="8"/>
<text class="ts" x="200" y="148" text-anchor="middle" dominant-baseline="middle">放得下，两边都很快</text>
<rect class="b4" x="440" y="128" width="240" height="40" rx="8"/>
<text class="ts" x="560" y="148" text-anchor="middle" dominant-baseline="middle">放不下</text>
<line class="la" x1="520" y1="168" x2="465" y2="182" marker-end="url(#arr-a)"/>
<line class="la" x1="600" y1="168" x2="655" y2="182" marker-end="url(#arr-a)"/>
<rect class="b2" x="380" y="186" width="170" height="56" rx="9"/>
<text class="ts" x="465" y="206" text-anchor="middle" dominant-baseline="middle">Spark</text>
<text class="ts" x="465" y="228" text-anchor="middle" dominant-baseline="middle">落盘重试，跑得完</text>
<rect class="b4" x="570" y="186" width="170" height="56" rx="9"/>
<text class="ts" x="655" y="206" text-anchor="middle" dominant-baseline="middle">Trino</text>
<text class="ts" x="655" y="228" text-anchor="middle" dominant-baseline="middle">直接失败，内存超限</text>
<text class="ta" x="200" y="202" text-anchor="middle">这是设计取舍，不是缺陷</text>
<text class="ts" x="200" y="226" text-anchor="middle">交互式查询宁可快速失败</text>
<rect class="bg" x="40" y="252" width="680" height="46" rx="9"/>
<text class="ts" x="380" y="270" text-anchor="middle" dominant-baseline="middle">不落盘是为了保证交互式查询的延迟确定性</text>
<text class="ts" x="380" y="290" text-anchor="middle" dominant-baseline="middle">大表 join 和重型 ETL 交给 Spark，Trino 留给探索和看数</text>
</svg>
<figcaption>图 3：与其让你等二十分钟，不如十秒内告诉你这条查询不该这么写</figcaption>
</figure>'''


def gen():
    write(
        'compute/spark', '进阶', ['Spark', 'RDD', 'DataFrame', '内存计算'],
        'Spark 核心与内存计算：RDD、DataFrame、执行计划与调优',
        'Spark 核心与内存计算',
        ['Spark 用内存计算与 DAG 调度替代 MapReduce 的磁盘中间结果，批处理性能大幅提升。',
         'DataFrame 比 RDD 更高层， Catalyst 优化器可做列裁剪、谓词下推等自动优化。',
         '理解宽窄依赖与 Stage 划分，是理解 Spark 性能与 shuffle 的关键。'],
        [
            ('## 一、核心抽象', '''
| 抽象 | 特点 | 适用 |
| --- | --- | --- |
| RDD | 不可变分布式数据集，函数式变换 | 精细控制、非结构化 |
| DataFrame | 带 schema 的行集合，可 SQL 查询 | 结构化分析（主流） |
| Dataset | 类型安全的 DataFrame | Scala/Java 强类型场景 |

> [!TIP] 优先 DataFrame
> Catalyst 优化器只对 DataFrame/Dataset SQL 生效；手写 RDD 逻辑无法享受自动列裁剪与谓词下推。'''),
            ('## 二、宽窄依赖与 Stage', '''
- **窄依赖**：父分区只被一个子分区使用（如 map/filter），可流水线执行。
- **宽依赖**：父分区被多个子分区使用（如 groupByKey、join），必须 shuffle。

Spark 按宽依赖切分 Stage；shuffle 是主要性能开销来源，也是数据倾斜的高发区。

''' + FIG_STAGE_SPLIT + '''

**Stage 边界就是 shuffle 边界。** Stage 内部的窄依赖算子可以串成流水线，一条数据走完整条链再处理下一条，中间不落盘；一旦遇到宽依赖，上游所有分区必须全部写完，下游才能开始读——这是一道同步屏障。

两个后果都由此而来：shuffle 是性能瓶颈（写盘 + 网络 + 等待最慢分区），也是数据倾斜最容易暴露的地方（某个 key 特别多，对应的下游分区就拖住整个 Stage）。'''),
            ('## 三、常见调优', '''
- 合理设置 `spark.sql.shuffle.partitions`，避免分区过多（调度开销）或过少（单任务过大）。
- 数据倾斜：两阶段聚合、广播小表（broadcast join）、加盐打散热点 key。
- 序列化与内存：Kryo 序列化、控制缓存级别（MEMORY_AND_DISK）。'''),
        ],
        fig([(20,60,140,44,'RDD/DF','转换链','b1'),(185,60,140,44,'Catalyst','逻辑/物理计划','b2'),(350,60,140,44,'DAG 调度','切分 Stage','b3'),(515,60,160,44,'Shuffle','宽依赖交换','b5'),(700,60,50,44,'结果','输出','b1')],
            [(160,82,185,82,'l'),(325,82,350,82,'l'),(490,82,515,82,'l'),(675,82,700,82,'l')],
            '图 1：Spark 从 DataFrame 到执行结果的链路',
            foot='shuffle 是 Stage 边界，也是性能优化的重点'),
        ('DataFrame + Catalyst + Stage 划分是 Spark 性能三要素',
         ['手写 RDD 放弃了优化器，除非必要否则优先 DataFrame。',
          '宽依赖决定 shuffle，shuffle 决定性能与倾斜风险。',
          'shuffle 分区数与倾斜处理是最常见的调优点。'],
         ('内存计算不等于不用磁盘', 'shuffle 与缓存溢出仍会落盘，Spark 只是减少不必要的中间落盘。')),
        [
            '默认 shuffle 分区数 200 不改，导致小数据任务大量空分区。',
            '大表 join 不广播小表，产生不必要 shuffle。',
            '用 RDD 实现本可用 SQL 表达的聚合，失去优化器收益。',
        ],
        [
            ('RDD 与 DataFrame 的核心区别是什么？', 'RDD 是无 schema 的函数式数据集；DataFrame 带 schema 并可被 Catalyst 优化器优化，列裁剪与谓词下推自动生效。'),
            ('宽窄依赖如何影响 Stage 划分？', '宽依赖（shuffle）切分 Stage，窄依赖可流水线执行；减少宽依赖能降低开销。'),
            ('数据倾斜的常见解法有哪些？', '广播小表避免 join shuffle、两阶段聚合、对热点 key 加盐打散。'),
            ('为什么优先使用 DataFrame API？', '它能享受 Catalyst 优化列裁剪、谓词下推与代价优化，而 RDD 手写逻辑无法被优化。'),
        ],
        ('先选 DataFrame，再看 Stage，最后治倾斜',
         '''
一个 Stage 卡住的真实样子：Spark UI 上 200 个 task，199 个 30 秒内完成，剩下 1 个跑了 40 分钟。

先看 Stage 页的那两列：

| 指标 | 中位数 | 最大值 | 说明 |
| --- | --- | --- | --- |
| Duration | 28 s | 40 min | 差了 85 倍 |
| Shuffle Read Size | 140 MB | 19 GB | 数据分布极不均 |

两条同时失衡，基本可以断定是**数据倾斜**，而不是某台机器慢——机器慢只会让 Duration 偏大，不会连 Shuffle Read Size 一起偏大。

接着找热点 key：

```sql
SELECT user_id, count(*) AS c
FROM orders
GROUP BY user_id ORDER BY c DESC LIMIT 10
```

结果通常很有戏剧性：`user_id = -1` 占了 40%——这是业务侧「未登录用户」的默认值。

三种修复，按代价从低到高：

1. **单独处理热点。** `user_id = -1` 的记录本来就不该参与用户维度的 join，直接过滤出去单算。最省事，而且往往是业务上正确的做法。
2. **开 AQE 的倾斜处理。** `spark.sql.adaptive.skewJoin.enabled=true` 会把超过中位数若干倍（`skewedPartitionFactor`，默认 5）且大于阈值（`skewedPartitionThresholdInBytes`，默认 256 MB）的分区自动拆开，不用改代码。
3. **加盐两阶段聚合。** 给热点 key 拼一个随机后缀打散，聚合完再去掉后缀二次聚合。最通用，也最啰嗦。

顺序不能乱：先确认用的是 DataFrame 或 SQL（否则 Catalyst 和 AQE 都帮不上忙），再从 Stage 定位到是哪一次 shuffle，最后才治倾斜。'''),
        ('宽依赖那次 shuffle，到底写了多少盘',
         '''
窄依赖（map、filter）是本地的：一个分区算完直接给下游同一个分区，数据不离开这台机器。宽依赖（join、groupBy、repartition）要求「相同 key 的数据到同一个分区」，于是必须 shuffle：

''' + FIG_SHUFFLE_IO + '''

shuffle 的代价是**一次完整的落盘加一次完整的网络传输**：

- Map 端：每个 task 把自己的输出按目标分区排好、写到**本地磁盘**。1 TB 的数据要 shuffle，就要在本地盘上写 1 TB。
- Reduce 端：每个 task 从所有 map 的输出里拉属于自己的那一份，1 TB 数据再过一遍网络。

块的数量也值得算一笔：200 个 map × 200 个 reduce = 4 万个 shuffle 块，每个块都要寻址、都要发起一次拉取。这就是为什么**分区数过大本身就是一种开销**——分区从 200 调到 2000，块数从 4 万变成 400 万。

所以优化 Spark 作业的第一个问题永远是：**这次 shuffle 能不能避免？**

- 小表 join 大表，用广播把小表发到每个 executor，大表不动，零 shuffle。
- 多次按同一个 key join，先 `repartition` 一次再复用，而不是每次 join 都 shuffle 一遍。
- 聚合前先做 map 端预聚合（用 `reduceByKey` 而不是 `groupByKey`），先把 shuffle 的数据量降一个量级。'''))

    write(
        'compute/flink-vs-spark', '深入', ['Flink', 'Spark', '选型', '对比'],
        'Flink 与 Spark 的对比与选型：时间语义、延迟、状态与生态',
        'Flink 与 Spark 的对比与选型',
        ['Spark 以批处理见长，Structured Streaming 是微批；Flink 以真正的逐事件流处理见长。',
         '选择依据是延迟需求、状态复杂度与一致性要求，而不是流行度。',
         '两者常共存：Flink 做实时，Spark 做离线与迭代，共享湖表存储。'],
        [
            ('## 一、核心差异对比', '''
| 维度 | Flink | Spark |
| --- | --- | --- |
| 处理模型 | 逐事件流处理 | 批为主，流是微批 |
| 延迟 | 毫秒级 | 秒级（受批间隔限制） |
| 时间语义 | 事件时间 + Watermark 一等公民 | 支持但模型较晚引入 |
| 状态管理 | 一等公民，多种后端 | 结构化流状态较简单 |
| 容错 | Barrier 快照，Exactly-Once | WAL + 位点，微批语义 |
| 迭代计算 | 非强项 | 强（MLlib、图计算） |
| SQL 生态 | Flink SQL | Spark SQL（更成熟） |

''' + FIG_MICROBATCH_VS_EVENT + '''

延迟上的差距不是"谁实现得更快"，而是模型本身的下限：微批必须先攒满一个批间隔才能开算，这个间隔就是延迟的地板。把间隔调到 100ms，调度和任务启动的固定开销占比会急剧上升，吞吐反而下降。

所以「Spark 也能做实时」这句话本身没错——秒级场景它完全够用；但秒级以下的延迟要求，以及需要精细事件时间和复杂状态的场景，微批模型会很吃力。'''),
            ('## 二、什么时候选谁', '''
- **选 Flink**：秒级以下延迟、复杂事件时间、复杂状态（去重/CEP）、实时数仓。
- **选 Spark**：大规模离线批处理、机器学习迭代、已有 Spark 生态与团队栈。
- **两者共存**：实时链路 Flink 写入湖表，离线链路 Spark 做重算与特征工程，对外统一查询。

> [!NOTE] 常见误区
> 「Spark Streaming 也能做实时」没错，但微批模型在超低延迟与精细事件时间处理上有上限；「Flink 能替掉 Spark」也不准确，迭代计算与生态成熟度仍有差异。'''),
            ('## 三、迁移成本', '''
从 Spark 迁 Flink 的难点不是 API，而是思维：从「一批算完」转为「持续运行、状态常驻」。需要重新设计：

- 状态与 TTL、Checkpoint 配置。
- 时间语义与 Watermark。
- 下游 Sink 的一致性支持（upsert/事务）。'''),
        ],
        fig([(20,60,190,46,'延迟需求','毫秒 or 分钟？','b1'),(235,60,190,46,'状态复杂度','去重/CEP?','b2'),(450,60,190,46,'一致性','Exactly-Once?','b3'),(665,60,80,46,'选型','Flink/Spark','b5')],
            [(210,83,235,83,'l'),(425,83,450,83,'l'),(640,83,665,83,'l')],
            '图 1：按需求而非流行度做引擎选型',
            foot='两者常共存，共享湖表存储与统一口径'),
        ('按延迟、状态与一致性选型，而非流行度',
         ['Flink 的实时与状态能力是结构性优势；Spark 的批与生态成熟度是结构性优势。',
          '微批与逐事件的差别在低延迟与事件时间精度上最明显。',
          '迁移成本主要在思维模型，而不是 API。'],
         ('流批一体不等于一个引擎包打天下', '多数生产系统是 Flink + Spark 共存，共享存储与口径。')),
        [
            '因为 Fink 流行就用它做离线迭代计算，效率反而下降。',
            '认为 Spark Streaming 与 Flink 只是 API 不同，忽略时间语义差异。',
            '迁移时只改 API，未重新设计状态与下游一致性。',
        ],
        [
            ('Flink 与 Spark 最核心的区别是什么？', 'Flink 是真正的逐事件流处理、事件时间一等公民；Spark 以批为主、流是微批，延迟下限受批间隔约束。'),
            ('什么场景优先选 Flink？', '毫秒级延迟、复杂事件时间、复杂状态（去重/CEP）、实时数仓。'),
            ('什么场景仍适合 Spark？', '大规模离线批处理、机器学习迭代计算、已有 Spark 生态与团队栈。'),
           ('从 Spark 迁 Flink 的主要难点是什么？', '思维模型从「一批算完」变为「持续运行、状态常驻」，需重新设计状态、TTL、Checkpoint 与 Sink 一致性。'),
        ],
        ('先定需求，再定引擎，最后定共存方式',
         '''
四个真实需求，判一遍：

| 需求 | 延迟要求 | 有没有状态 | 判给谁 | 为什么 |
| --- | --- | --- | --- | --- |
| 风控拦截 | 200 ms | 有，按用户累积 | **Flink** | 微批到不了这个延迟 |
| 每日 GMV 报表 | 次日出 | 无 | **Spark** | 批处理吞吐性价比高得多 |
| 实时大屏 | 5 秒 | 有，窗口聚合 | **Flink** | 延迟要求落在流处理区间 |
| 重算三个月历史 | 跑完就行 | 无 | **Spark** | 有界数据，批处理更省资源 |

判据只有两条：**延迟要求**和**有没有状态**。第一行和第三行都给了 Flink，不是因为它更先进，而是因为它们落在同一个区间；第二行和第四行给 Spark，也不是因为它更成熟，而是因为批处理在有界数据上单位成本更低。

定完引擎，第三步是定共存方式。实际项目里两者几乎总是并存，关键是**让它们共用一套存储和一套口径**：

- Flink 写 ODS 和 DWD，分钟级入湖，落在 Iceberg 表上。
- Spark 读同一批 DWD 表，跑 DWS 汇总、历史回补、数据修正。
- 两边读写的是同一张表，而不是「实时一套表、离线一套表」。

这一条做到了，才算没有把 Lambda 的老问题原样搬进湖仓。'''),
        ('迁移成本在哪：不是 API',
         '''
「从 Spark Streaming 迁到 Flink」这件事，大家本能地先估 API 改写的工作量，而这恰恰是最便宜的一块：

''' + FIG_MIGRATION_PORT + '''

**可移植的部分。** 业务逻辑、UDF、绝大多数转换算子，概念一一对应，改的主要是算子名和包名。SQL 层面语法也接近，但时间函数、窗口语法的写法要逐条核对。

**必须重新设计的部分。** 时间语义是最大的一块：Spark Streaming 以处理时间和微批为主，Flink 的事件时间加 Watermark 是另一套世界观。原来「按批次边界算窗口」的逻辑，在 Flink 里要重新表达成事件时间窗口加迟到策略——这不是翻译，是重写。

**根本迁不过去的部分。** 状态和快照。两边的快照格式是完全不同的东西，不存在转换工具。这意味着切换当天，**有状态作业的历史累积值必须从数据源重跑一遍**。一个累积了半年状态的作业，光这件事本身就是一个需要单独排期的项目。

所以更现实的迁移路径不是「某天切过去」，而是：

1. 新作业直接用新引擎写，旧的不动。
2. 旧作业里真正值得迁的，两边并行跑一段时间，对完数再切流量。
3. 对不上数的时候，差异几乎总是出在时间语义上——先查两边的窗口边界各自是怎么定的。'''))

    write(
        'compute/hive', '进阶', ['Hive', '离线数仓', 'Metastore', '分区'],
        'Hive 与离线数仓：Metastore、分区分桶、执行引擎与治理',
        'Hive 与离线数仓',
        ['Hive 在 Hadoop 上提供 SQL 抽象，Metastore 是大数据生态的元数据中枢。',
         '分区与分桶是离线数仓性能优化的基础手段。',
         '现代 Hive 常以 Tez/Spark 为执行引擎，并与湖表格式共享 Metastore。'],
        [
            ('## 一、Hive 组件与执行流程', '''
| 组件 | 职责 |
| --- | --- |
| Metastore | 表结构、分区、位置等元数据 |
| Driver | SQL 解析、编译、优化、执行调度 |
| 执行引擎 | MapReduce / Tez / Spark |

SQL → 解析 → 逻辑计划 → 物理计划 → 提交集群执行。Metastore 是 Hive 的核心，也是其他引擎共享表元数据的入口。'''),
            ('## 二、分区与分桶', '''
- **分区**：按日期等业务字段把数据分目录，查询时分区裁剪减少扫描。
- **分桶**：按 hash 把数据分成固定数量文件，适合 join 与采样优化。

> [!WARNING] 分区过细
> 按高基数字段（如 userId）分区会产生海量小目录与小文件，元数据与查询性能都会被拖垮。

''' + FIG_PARTITION_BUCKET + '''

两者裁掉的东西不同：**分区裁掉的是目录**（查 1 月 2 日就只进那一个目录），**分桶裁掉的是目录里的文件**（按 user_id join 时，只需要比对编号相同的桶）。

选字段的原则也相反：分区字段要**低基数**（日期、地区），高基数会造出海量小目录；分桶字段要**高基数且分布均匀**（用户 ID），否则桶会严重不均。另外分桶数定下后不好改，改了得重写数据，设计时要按未来数据量预留。'''),
            ('## 三、离线数仓建模', '''
常见维度建模：事实表（度量事件）+ 维度表（描述属性），配合星型/雪花模型。

分层：ODS → DWD → DWS → ADS，每层职责清晰、口径统一。离线数仓的难点往往不是技术，而是**口径一致性**与**数据质量**。'''),
        ],
        fig([(20,60,150,44,'SQL','查询请求','b1'),(195,60,150,44,'Driver','编译优化','b2'),(370,60,150,44,'Metastore','元数据','b3'),(545,60,185,44,'执行引擎','Tez/Spark','b5')],
            [(170,82,195,82,'l'),(345,82,370,82,'la'),(520,82,545,82,'l')],
            '图 1：Hive 查询执行链路',
            foot='Metastore 是元数据中枢，被多引擎共享'),
        ('Metastore 是元数据中枢，分区裁剪是性能基础',
         ['Hive 的价值是把 MapReduce 封装成 SQL，并沉淀元数据。',
          '分区要按高价值过滤字段，避免高基数导致小目录爆炸。',
          '离线数仓的难点在口径与质量，而非 SQL 语法。'],
         ('Hive 不等于数仓', '它只是 SQL 与元数据层，数仓还需要建模规范、分层与治理。')),
        [
            '按 userId 等高基数字段分区，产生海量小文件。',
            'Metastore 与湖表元数据不同步，导致各引擎看到不同表结构。',
            '只堆事实表不做维度建模，查询复杂度失控。',
        ],
        [
            ('Hive 中 Metastore 的作用是什么？', '保存表结构、分区与数据位置等元数据，是 Hive 与其他引擎共享表信息的中枢。'),
            ('分区与分桶的区别是什么？', '分区按业务字段分目录并支持分区裁剪；分桶按 hash 分成固定文件数，优化 join 与采样。'),
            ('为什么分区不能按高基数字段设计？', '会产生海量小目录与小文件，压垮元数据与查询性能。'),
            ('离线数仓的主要难点是什么？', '口径一致性与数据质量，而非 SQL 语法或单一技术组件。'),
        ],
        ('Hive 提供 SQL 与元数据，数仓需要建模与治理',
         '''
分区裁剪是 Hive 性能的地基，而它失效得非常安静。一张按 `dt` 分区的订单表，1000 个分区，每个分区 2 GB：

```sql
-- 走裁剪：只扫 1 个分区，约 2 GB
SELECT count(*) FROM orders WHERE dt = '2024-06-01';

-- 不走裁剪：扫全部 1000 个分区，约 2 TB
SELECT count(*) FROM orders WHERE date(create_time) = '2024-06-01';
```

第二条在语义上没错，结果也对，只是慢了一千倍。原因是分区裁剪发生在**读文件之前**，它只能看懂直接作用在分区列上的常量条件；一旦分区列被函数包住，或者条件写在非分区列上，优化器就只能老实全扫。

同一类坑还有两个：

- **分区列类型不匹配。** `dt` 是 string，写成 `WHERE dt = 20240601`（整数）会触发隐式转换，裁剪同样失效，而且不报任何警告。
- **动态分区写入不加 `DISTRIBUTE BY`。** 每个 reducer 都可能给每个分区写一个文件：1000 个分区 × 200 个 reducer = 20 万个小文件。写的时候加一句 `DISTRIBUTE BY dt`，让同一个分区的数据汇到同一个 reducer，文件数降到 1000。

分桶解决的是另一个问题。两张千万行的表按 `user_id` join，不分桶时两边都要 shuffle；都按 `user_id` 分成 256 桶之后，对应桶之间直接 join，shuffle 整个省掉。代价是桶数一旦定了就很难改，而且要求两边桶数相同或成整数倍。'''),
        ('Metastore 是中枢，也是单点',
         '''
Hive 最有生命力的部分其实不是它的执行引擎（那早就被 Spark 和 Trino 接管了），而是 Metastore：

''' + FIG_METASTORE_HUB + '''

今天一个典型数据平台里，Hive、Spark SQL、Flink SQL、Trino 读的是同一个 Metastore——它是「这张表有哪些列、哪些分区、数据在哪」的唯一答案来源。这带来两个后果。

**第一，它是单点。** Metastore 挂掉，四个引擎同时查不了表，而且各自报的错五花八门，排查时容易各查各的、绕一大圈。所以生产上 Metastore 必须做高可用，后端数据库也要独立运维，不能和别的业务库挤在一起。

**第二，分区数会反噬它。** 分区信息存在 Metastore 的关系库里，一张表 10 万个分区，一次不带分区过滤的查询就要把 10 万条记录拉出来做规划。几张这样的表同时被查，Metastore 的数据库就成了瓶颈，表现是「SQL 还没开始跑就卡了半分钟」。

分区爆炸最常见的来源是**分区列选得太细**：按小时分区一年就是 8760 个，再叠一个城市维度（300 个）就是 260 万个。经验法则是单表分区数控制在万级以内；需要更细的裁剪粒度时，用排序和文件内统计去做（也就是列式存储那一套），而不是继续加分区列。'''))

    write(
        'compute/trino', '进阶', ['Trino', 'Presto', '交互式查询', '联邦查询'],
        'Trino/Presto 交互式查询：架构、联邦查询与性能优化',
        'Trino/Presto 交互式查询',
        ['Trino 是分布式 SQL 查询引擎，主打交互式分析与多数据源联邦查询。',
         'Coordinator + Worker 架构，查询被拆成 Stage 并行执行。',
         '它不存储数据，通过 Connector 读 Hive/Iceberg/Kafka/MySQL 等源。'],
        [
            ('## 一、架构与查询流程', '''
- **Coordinator**：解析 SQL、生成与调度查询计划。
- **Worker**：执行 Task，处理数据分片。
- **Connector**：对接数据源，提供元数据与数据读取。

查询被拆成多个 Stage，Stage 间通过 exchange 交换数据。与 Spark 不同，Trino 追求**低延迟交互**，查询失败即返回错误，不做作业级容错重试。'''),
            ('## 二、联邦查询的价值', '''
Trino 可在一条 SQL 中关联多个数据源（如 Hive 事实表 + MySQL 维表），避免数据搬运：

- 减少 ETL 链路与数据副本。
- 适合临时分析、数据探索与跨源核对。

> [!NOTE] 联邦不是万能
> 跨源 join 的性能受最慢数据源与网络传输限制，高频稳定查询仍应落到统一存储。

''' + FIG_FEDERATION + '''

省下来的是**搬运**：不必为了一次关联分析，先写个 ETL 把 MySQL 维表同步到数仓。这对临时分析、数据探索和跨系统核对非常合适。

付出的代价是**速度由最慢的源决定**。Hive 侧能并行扫几百个文件，MySQL 侧却只能单连接慢慢拉，整条查询就被它拖住。所以联邦适合"偶尔查一次"，一旦某个查询变成每天跑几百遍的固定需求，还是该把数据落到统一存储里。'''),
            ('## 三、性能注意点', '''
- 分区裁剪与谓词下推依赖 Connector 能力，选源时要确认下推支持。
- 合理设置查询队列与资源组，避免大查询拖垮集群。
- 少量大查询比海量小查询更可控；小文件会显著拉慢读取。'''),
        ],
        fig([(20,60,170,44,'Coordinator','解析与调度','b1'),(215,60,170,44,'Worker 集群','并行执行','b2'),(410,60,170,44,'Connector','联邦接入','b3'),(605,60,135,44,'数据源','Hive/DB/湖','b5')],
            [(190,82,215,82,'l'),(385,82,410,82,'l'),(580,82,605,82,'l')],
            '图 1：Trino 的协调-执行-接入三层',
            foot='不存储数据，通过 Connector 联邦查询多源'),
        ('Coordinator 调度、Worker 执行、Connector 接入',
         ['Trino 主打低延迟交互查询，与批处理引擎定位不同。',
          '联邦查询减少数据搬运，但性能受最慢源限制。',
          '下推能力与小文件数量直接影响查询延迟。'],
         ('Trino 不做作业级容错', '查询失败需重跑，不适合超长批处理任务。')),
        [
            '用 Trino 跑超长 ETL 作业，失败后无法恢复。',
            '跨源 join 大数据表，网络传输成为瓶颈。',
            '忽略 Connector 下推能力，导致全表扫描。',
        ],
        [
            ('Trino 的典型架构是什么？', 'Coordinator 解析与调度查询，Worker 并行执行 Task，Connector 对接多种数据源。'),
            ('联邦查询的价值与限制是什么？', '价值是一条 SQL 关联多源、避免数据搬运；限制是性能受最慢数据源与网络限制，不适合高频稳定大查询。'),
            ('Trino 与 Spark 的定位差异是什么？', 'Trino 主打低延迟交互式查询、无作业级容错；Spark 主打高吞吐批处理与复杂计算。'),
            ('影响 Trino 查询性能的关键因素有哪些？', 'Connector 的分区裁剪与谓词下推能力、小文件数量、资源组与并发控制。'),
        ],
        ('交互式查询看延迟，联邦查询看瓶颈源',
         '''
联邦查询最违反直觉的一点：**耗时由最弱的那个 connector 决定，而不是由数据量最大的那一侧。**

```sql
SELECT o.order_id, u.city, o.amount
FROM hive.dw.orders o
JOIN mysql.crm.users u ON o.user_id = u.id
WHERE o.dt = '2024-06-01'
```

两边的实际开销：

| 侧 | 数据量 | Trino 做了什么 | 耗时 |
| --- | --- | --- | --- |
| hive.dw.orders | 1 亿行 | 分区裁剪后只扫 1 个分区，列裁剪只取 3 列 | 约 20 秒 |
| mysql.crm.users | 500 万行 | **整表拉过来**，约 2 GB 走网络 | 约 3 分钟 |

MySQL 那一侧只有 500 万行，却是瓶颈。原因是 join 条件 `o.user_id = u.id` 没法下推成 MySQL 能执行的过滤——Trino 不知道该捞哪些 id，只能把整张表拉过来在自己内存里 join。

三种修复：

1. **把维表同步进湖。** 最彻底也最常见：CRM 的用户表每天同步一次到 Iceberg，查询完全在湖内完成。
2. **给 MySQL 侧加能下推的过滤。** 比如 `AND u.status = 'active'`，Trino 会把它下推成 MySQL 的 WHERE，拉取量先降一截。
3. **指望动态过滤。** Trino 的 dynamic filtering 能把 build 端的 key 集合推到 probe 端，但对外部 connector 的支持程度不一，用之前要看执行计划确认它真的生效了。

联邦查询的正确定位是**探索和临时取数**：它让你不用等数据同步就能把两个系统的数据拼起来看一眼。把它当成生产 ETL 的常规手段，就是在用网络带宽换开发便利。'''),
        ('全内存执行，意味着什么',
         '''
Trino 的执行模型是纯流水线、纯内存：数据在算子之间以 page 的形式流动，不落中间结果。这是它交互式延迟的来源——没有 Stage 边界，没有 shuffle 文件，查询启动之后数据就一直在流。

代价是**放不下就直接失败**：

''' + FIG_SPILL_VS_FAIL + '''

一个大表 join，build 端的哈希表超过单节点内存上限，查询立刻报内存超限并终止，不会像 Spark 那样落盘重试。

这不是缺陷，是取舍：

- Spark 面向「跑完就行」的批任务，花 20 分钟落盘重试也比失败强。
- Trino 面向「人在屏幕前等」的交互查询，与其让你等 20 分钟拿到结果，不如 10 秒内告诉你这条查询不该这么写。

实践上的分工因此很清楚：

| 场景 | 给谁 | 理由 |
| --- | --- | --- |
| 分析师即席查询、看数 | Trino | 秒级响应，联邦能力 |
| 大表 join、重型 ETL | Spark | 能落盘，跑得完 |
| 定时产出的汇总表 | Spark | 稳定性优先，延迟不敏感 |

新版本的 Trino 也支持落盘和容错执行，但开了之后延迟特性就向批处理靠拢了——**它解决的是「让 Trino 也能跑批」，而不是「让交互查询不再有内存上限」**。'''))

if __name__ == '__main__':
    gen()
    print('gen_compute done')
