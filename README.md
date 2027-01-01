# Pek.SXEngine

Zig 0.17.1 实现的高性能时序数据库（架构对标 TDengine 3.0：内置 Multi-Raft 集群 + 分片多副本）。

## 当前进度（2027-01-01）

**第一阶段：集群内核已可运行**（真实 TCP 3 节点集群）

- Raft 核心（纯状态机）：选主 / 日志复制 / 提交 / 冲突回退 / 深度流水线 / 持久化（meta + WAL）
- 元数据状态机：节点表、vgroup 分配表（`ADD_NODE` / `SET_NODE_STATUS` / `CREATE_VGROUP`）
- 分片路由：表名 → vgroup（FNV-1a 32 位，复用 `zzig.hash`），每 vgroup 独立 Raft 组
- 节点运行时 `sxnode`：单二进制、无外部依赖（不需要 etcd / ZK）；节点级共享 WAL（一次 fsync 覆盖所有组）
- 快照 + WAL 截断、LZ 载荷压缩（等步长时间戳 + 值列 varint）、TTL 保留期删除 / 删表（`DROP_BEFORE` / `DROP_TABLE`）
- 一键回归 `tools/regression.ps1`：构建 + 49 个单元测试 + 2 个真实 TCP 集成测试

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

自动 TTL（保留期）：`sxnode start ... --ttl-ms=<n>`（默认 0 = 关），`--ttl-check-ms`（巡检间隔，默认 1000ms），
`--ttl-partition-ms=<w>`（> 0 时 cutoff 对齐分区起点，只删整分区）。

SST 落盘（冷数据出内存）：`FLUSH_SST <table> <cutoff_ts>` 把 `ts < cutoff` 的整块压成段文件
（`<group_dir>/sst/<table>.<min_ts>.sst`，帧与 WAL 同一套压缩编码）并从内存移除；
聚合 / 区间查询 / 窗口聚合 / 快照都会自动合并段内数据，重启或主从切换不丢。
```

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
tests/cluster_integration.zig   3 节点 TCP 集成测试
tools/regression.ps1            一键回归
docs/集群方案调研与选型.md       方案对比与架构设计
docs/决策记录.md                 决策记录（含用户原话）
```

## 依赖与复用

- 公共基础库复用 `zzig`（`../zzig`）：日志（`zzig.log_tag` / `Logger`）、文件工具（`zzig.fsio`）、哈希（`zzig.hash`）
- 不重复造轮子：新增通用能力先查 zzig，可复用的下沉到 zzig

## 下一步

第二阶段：时序存储引擎（超级表 / 子表、时间戳主键、列式块存储 SST、WAL、压缩、时间分区、降采样聚合），vgroup 数据 Raft 组接入（每 vgroup 独立 Raft 组 + 多副本 + 读写路由）。
