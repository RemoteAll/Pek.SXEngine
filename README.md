# Pek.SXEngine

Zig 0.17.1 实现的高性能时序数据库（架构对标 TDengine 3.0：内置 Multi-Raft 集群 + 分片多副本）。

## 当前进度（2027-01-02）

**第一阶段：集群内核已可运行**（真实 TCP 3 节点集群）

- Raft 核心（纯状态机）：选主 / 日志复制 / 提交 / 冲突回退 / 深度流水线 / 持久化（meta + WAL）
- 元数据状态机：节点表、vgroup 分配表（`ADD_NODE` / `SET_NODE_STATUS` / `CREATE_VGROUP`）
- 分片路由：表名 → vgroup（FNV-1a 32 位，复用 `zzig.hash`），每 vgroup 独立 Raft 组
- 节点运行时 `sxnode`：单二进制、无外部依赖（不需要 etcd / ZK）；节点级共享 WAL（一次 fsync 覆盖所有组）
- 快照 + WAL 截断、LZ 载荷压缩（等步长时间戳 + 值列 varint）、TTL 保留期删除 / 删表（`DROP_BEFORE` / `DROP_TABLE`）
- 时序引擎：分块内存表（512 点/块）、时间窗聚合 INTERVAL、时间分区 + 分区级 TTL、SST 段落盘
  （手工 `FLUSH_SST` 或自动 `--sst-flush-rows`）、删表同步清段文件、段查询流式读
- 查询加速：**块级 / 段级 / 帧级预聚合摘要**（每列 count/sum/min/max，整块·整段·整帧命中即 O(1) 合并，块内容一变摘要失效；**段摘要与帧摘要随段文件落盘**，冷启动 / 重启后首查直接读摘要、不解码数据）；**窗口聚合 INTERVAL 同样走下推**（块 / 整段 / 整帧落在同一桶即 O(1) 合并，不再逐点扫；**跨桶帧只解桶边界所在的 64 点子块**，其余子块用子块摘要 —— §73 实测 1 亿点 99%SST 窗口聚合 366→166ms）、`SELECT count(*)` 走 O(1) 表计数、列掩码只解码所需列（列式 SST）
- 一键回归 `tools/regression.ps1`：构建 + 89 个单元测试 + 12 个真实 TCP 集成测试 + bench 冒烟
- SQL 聚合函数：`count / sum / avg / min / max` + **`first(v)` / `last(v)`**（最早 / 最晚时间点处的值）+ **`stddev(v)`**（总体标准差）+ **`twa(v)`**（时间加权平均：`Σ v_i·(t_{i+1}−t_i) / (t_last−t_first)`，左端点保持语义；单点取该值；不支持 INTERVAL / 值列过滤） + **`count(distinct v)`**（不重复值个数，哈希去重，内存 ∝ 不同值个数；不支持 INTERVAL） + **`SELECT DISTINCT v FROM t`**（去重后按值升序，LIMIT/OFFSET 作用在去重后的值上）；带 `first/last/stddev` 的查询需要逐点细节 → 会跳过摘要走解码，**普通聚合不受影响**；**WHERE 支持数值列过滤**（`v > 100`、`mem <= 50`，同一列最多 4 条 AND；带过滤的查询逐点扫，不带过滤的查询仍走块/段/帧摘要快路径，零影响）；**`INTERVAL(...) FILL(NONE|NULL|PREV|LINEAR|VALUE, <数>)`** 窗口空桶填充（补齐「第一个非空桶 → 最后一个非空桶」之间的空桶；`PREV` 用前一个非空桶的值、`LINEAR` 前后线性插值、`VALUE` 填常数、`NULL` 输出 `NULL`；`OFFSET/LIMIT` 作用在补齐后的桶序列上）；**`INTERVAL(...) SLIDING(...)`** 滑动窗口（`0 < SLIDING ≤ INTERVAL`；第 k 个窗口 = `[bs, bs + INTERVAL - 1]`、`bs = base + k·SLIDING`，`base` = `WHERE ts >= X` 的 X，没写下界时取第一个数据点；每个窗口复用块/段/帧/子块摘要，窗口数 > 100 万会报错提示收窄范围；可与 FILL 组合）
- SQL 排序分页：`ORDER BY ts [ASC|DESC]` + `LIMIT n [OFFSET m]`（`DESC` 也支持 `INTERVAL` 桶倒序与单行聚合；`LAST_ROW(*)` 是语法糖 = `SELECT * ORDER BY ts DESC LIMIT 1`）（`DESC` 走**尾部取行**：内存块倒着走、段用环形缓冲取尾，来源按 max_ts 从新到旧处理，内存够就不碰段）
- SST 值列压缩：raw / XOR / 整数差 / **十进制量化差**（`cenc_scaled`：`20.35` 这类两位小数的传感器值 → 整数差 varint，无损校验 `round(v·10^e)/10^e == v` 位级相等才用）
- 规模验证（§69，1 亿点单节点）：写 **19.03M 点/秒**（单连接）；全表聚合 **4.704 ms**（0.047 ns/点）、`SELECT count(*)` 0.059 ms、
  INTERVAL 16667 桶 61.97 ms、范围取 100 行 0.112 ms；落盘存储 **2.15~2.16 B/点**（原始 16 B 的 13.5%）
- 查询基准 `sxq`：`sxq --rows=10000000 --batch=5000 [--sst-pct=50] [--reps=5] [--value-pattern=cycle|ramp|sine|rand|const|sensor]`（`--sst-pct>0` 时还会打印 SST 段文件总字节 = 字节/点）
  （全表聚合 / 窄区间 / 窗口聚合 / 范围取行 / SQL count / SQL sum，各 warmup 1 次 + reps 次取中位，行长连接不复用短连接）

## 快速开始

```powershell
zig build                     # 构建 zig-out/bin/sxnode.exe
zig build test                # 单元测试（内存集群模拟）
zig build integration         # 3 节点真实 TCP 集成测试
powershell -ExecutionPolicy Bypass -File tools\regression.ps1   # 一键回归
```

起 3 节点集群（3 个终端窗口）：

```powershell
.\zig-out\bin\sxnode.exe start --id=1 --listen=127.0.0.1:7301 --peers=1@127.0.0.1:7301,2@127.0.0.1:7302,3@127.0.0.1:7303 --data-dir=data/node1
.\zig-out\bin\sxnode.exe start --id=2 --listen=127.0.0.1:7302 --peers=1@127.0.0.1:7301,2@127.0.0.1:7302,3@127.0.0.1:7303 --data-dir=data/node2
.\zig-out\bin\sxnode.exe start --id=3 --listen=127.0.0.1:7303 --peers=1@127.0.0.1:7301,2@127.0.0.1:7302,3@127.0.0.1:7303 --data-dir=data/node3
```

管理命令：

```powershell
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 STATUS
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 ADD_NODE 1 127.0.0.1:7301
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 CREATE_VGROUP 1 1,2,3
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 SHOW_NODES
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 SHOW_VGROUPS
```

数据命令（自动按表名路由到所属 vgroup 的 leader）：

```powershell
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 INSERT sensor_1 100 1.5
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 AGG sensor_1 0 1000          # count/sum/avg/min/max/first_ts/last_ts
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 AGG sensor_1 0 1000 200      # INTERVAL：按 200ms 窗口分桶聚合（逐桶一行）
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 QUERY sensor_1 0 1000 10      # 区间取点（limit 条）
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 SHOW_TABLES 1
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 DROP_BEFORE sensor_1 250      # TTL / 保留期：删掉 ts < cutoff 的点（经 Raft 复制）
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 DROP_TABLE sensor_1           # 删表（经 Raft 复制）
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 SHOW_PARTITIONS sensor_1 60000   # 时间分区视图（按 60s 分区统计）
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 DROP_PART_BEFORE sensor_1 60000 250000  # 分区级 TTL：只删整分区
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 FLUSH_SST sensor_1 250000               # SST 落盘：ts < cutoff 的整块写段文件并移出内存
```

SQL 子集（关键字大小写不敏感，与上面的数据命令走同一套路由）：

```powershell
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "INSERT INTO sensor_1 VALUES (1700000000000, 1.5)"
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "SELECT * FROM sensor_1 WHERE ts BETWEEN 100 AND 900 LIMIT 10"
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "SELECT * FROM sensor_1 ORDER BY ts DESC LIMIT 10"        # 最新 10 条（从尾部取）
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "SELECT * FROM sensor_1 ORDER BY ts DESC LIMIT 10 OFFSET 20" # 分页
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "SELECT LAST_ROW(*) FROM sensor_1"                              # 最新一行（语法糖）
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "SELECT count(*) FROM sensor_1 INTERVAL(1m) ORDER BY ts DESC"      # 桶倒序
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "SELECT count(*), sum(v), avg(v), min(v), max(v) FROM sensor_1 WHERE ts >= 0 AND ts <= 1000"
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "SELECT count(*), sum(value) FROM sensor_1 WHERE ts >= 0 AND ts <= 10000 INTERVAL(10s)"
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "SELECT first(v), last(v) FROM sensor_1 WHERE ts >= 0"   # 最早/最晚时间点处的值
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "SELECT stddev(v), avg(v) FROM sensor_1 WHERE ts >= 0"    # 总体标准差
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "SELECT twa(v) FROM sensor_1 WHERE ts >= 0"             # 时间加权平均
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "SELECT first(v), last(v) FROM sensor_1 INTERVAL(10s)"   # 每桶的首末值
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "SELECT count(*), avg(v) FROM sensor_1 INTERVAL(10s) FILL(PREV)"    # 空桶用前值
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "SELECT avg(v) FROM sensor_1 INTERVAL(10s) FILL(LINEAR)"          # 空桶线性插值
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "SELECT count(*) FROM sensor_1 INTERVAL(10s) FILL(VALUE, -1)"     # 空桶填常数
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "SELECT count(*), avg(v) FROM sensor_1 INTERVAL(10s) SLIDING(5s)"  # 滑动窗口（步长 5s）
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "SELECT count(distinct v) FROM sensor_1"                # 不重复值个数
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "SELECT DISTINCT v FROM sensor_1 WHERE ts >= 0 LIMIT 10" # 去重取值（升序）
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "SELECT count(*) FROM sensor_1 WHERE v > 100"            # 值列过滤
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "SELECT * FROM sensor_1 WHERE v >= 10 AND v < 20 LIMIT 5" # 值区间（同一列多条 AND）

# 多列 schema（最多 4 个数值列；列 0 的默认名就是 value）
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "CREATE TABLE host_stat (cpu, mem, disk)"
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "INSERT INTO host_stat VALUES (1700000000000, 12.5, 40.1, 3.0)"
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "SELECT avg(cpu), max(cpu) FROM host_stat WHERE ts >= 0"
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "SELECT * FROM host_stat LIMIT 10"

# 超级表（stable）：列 schema + tag 定义；数据按 tag 值落子表，查询自动展开
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "CREATE STABLE st (cpu, mem) TAGS (host, idc)"
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "INSERT INTO st TAGS ('h1', 'i1') VALUES (1700000000000, 12.5, 40.1)"
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "SELECT sum(cpu) FROM st WHERE host = 'h1'"
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "SELECT count(*), sum(mem) FROM st GROUP BY host"
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "SELECT count(*) FROM st WHERE host != 'h1'"       # tag 不等
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "SELECT count(*) FROM st WHERE host LIKE 'h%'"      # tag 通配（% 任意长、_ 单字符）
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "SELECT count(*) FROM st WHERE host IN ('h1','h3')"  # tag 集合
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "SELECT count(*) FROM st GROUP BY host, idc"      # 多 tag 分组（最多 4 个）
.\zig-out\bin\sxnode.exe ctl 127.0.0.1:7301 "SELECT * FROM st LIMIT 10"                        # 合并各子表行 + 前置 tag 列
```

回包形态：`OK cols=<列名,...> rows=N` + 每行空格分隔的数值；语法错误返回 `ERR SQL 解析失败：…`（中文定位）。

自动 TTL（保留期）：`sxnode start ... --ttl-ms=<n>`（默认 0 = 关），`--ttl-check-ms`（巡检间隔，默认 1000ms），
`--ttl-partition-ms=<w>`（> 0 时 cutoff 对齐分区起点，只删整分区）。

SST 落盘（冷数据出内存）：`FLUSH_SST <table> <cutoff_ts>` 把 `ts < cutoff` 的整块压成段文件
（`<group_dir>/sst/<table>.<min_ts>.sst`，**v5 列式段**：段头 SXSST005 + **段级列摘要区**（`u64 file_len` + 每列 count/sum/min/max）+ **帧级列摘要区**（每帧 max_ts + 每列 sum/min/max，供窗口聚合按帧跳过解码）+ 帧目录 + 每帧每列独立压缩（时间戳二阶差分 varint / 整数列差分 varint / 浮点列 Gorilla 风格 XOR / **值列按 64 点子块切分**（每子块带 sum/min/max 摘要）），查询时按列掩码只解码所需列；摘要区带文件长度校验，不匹配就丢弃摘要回退逐帧解码；老 v1 行式 / v2 / v3 / v4 列式段仍可读）并从内存移除；
聚合 / 区间查询 / 窗口聚合 / 分区视图 / 快照都会自动合并段内数据（**流式读**，不把整段读进内存），
重启或主从切换不丢；`DROP_TABLE` 会把该表的段文件一并删掉。

段跨重启：快照里**只写段清单**（`op_register_segment`，不拷段内容）→ 重启后段仍留在磁盘、内存不会回涨，
启动时会删掉段目录里不再被引用的**孤儿段**。

自动 SST 落盘：`--sst-flush-rows=<n>`（表的**内存点数**超过 n 就把最旧整块落成段，默认 0 = 关）、
`--sst-check-ms=<n>`（巡检间隔，默认 1000）、`--sst-keep-rows=<n>`（内存至少保留的点数，默认 4096 = 8 块，
尾块留在内存保证顺序写入仍是尾插）。leader / follower 各自管自己的内存；写盘在节点锁外做（不卡心跳）。

读写分离（follower read）：`--follower-read=off|local|lease`（默认 `off`，写永远只走 leader）
- `local`：本节点是该 vgroup 副本就本地读（**弱一致**，无 leader 时也能读旧值）；回包首行末带 ` served=follower`
- `lease`：本地读前向 leader `READ_INDEX <gid>` 取提交下标并等本地 apply 追平（最多 300ms）再读；追不上就回退转发 leader- leader lease：leader 应答 `READ_INDEX` 前必须证明「最近 250ms 内还有多数派回过心跳」，
  否则回 `ERR not_leader reason=lease_expired`（防被分区的旧 leader 拿旧 commit 下标骗到本地读）
写入载荷会自动压缩（`--wal-sync=strict` 档）：时间戳等步长时省掉时间戳，值列再用整数 delta / XOR varint 编码，
实测 3 节点 3 副本 3 vgroup 12 连接 **53–60M 点/秒**（16B/点 → 约 1–2B/点）。

## 目录结构

```
src/
  main.zig              sxnode CLI（start / ctl / version）
  sxengine.zig          库入口（导出 raft / cluster / net）
  log_tag.zig           全局日志前缀（复用 zzig.log_tag）
  raft/
    types.zig           Raft 消息与编解码（帧 payload）
    log.zig             Raft 日志（内存镜像 + 快照索引）
    storage.zig         持久化：MemoryStore（测试）/ FileStore（meta + WAL，CRC）
    raft.zig            Raft 核心（纯状态机，无线程无 I/O）
    tests.zig           内存集群模拟测试（分区 / 宕机 / 重启 / 乱序）
  cluster/
    meta.zig            元数据状态机（节点表 / vgroup 分配）
    shard.zig           分片路由（表 → vgroup）
    node.zig            节点运行时（TCP 监听 + tick + RPC）
  net/frame.zig         统一帧协议 [u32 len][u8 kind][payload]
  tsdb/engine.zig       时序引擎（分块内存表 / 聚合 / 分区 / TTL / SST 段 / 快照）
  tsdb/sql.zig          SQL 子集解析（SELECT / WHERE / INTERVAL / INSERT INTO）
tests/cluster_integration.zig   3 节点 TCP 集成测试
tools/regression.ps1            一键回归
docs/集群方案调研与选型.md       方案对比与架构设计
docs/决策记录.md                 决策记录（含用户原话）
```

## 依赖与复用

- 公共基础库复用 `zzig`（`../zzig`）：日志（`zzig.log_tag` / `Logger`）、文件工具（`zzig.fsio`）、哈希（`zzig.hash`）
- 不重复造轮子：新增通用能力先查 zzig，可复用的下沉到 zzig

## 下一步

- SST 落盘 / 内存上限：冷块列式落盘（当前段内仍是行式压缩帧）、重启不重放全 WAL、段文件 GC
- 列式 SST（当前段内仍是行式宽帧）、列式内存压缩
- 超级表限制：tag 过滤支持 `=` / `!=` / `LIKE`（`%` `_`）/ `IN`（仅等值类条件可走子表哈希索引 O(1)）、`GROUP BY` 最多 4 个 tag、`SELECT *` 的行数上限默认 100（可用 `LIMIT` 指定，跨子表生效）
- 真机 Linux 复核（WSL2 是虚拟机）、快照序列化挪出节点锁、WAL pending 无界增长
