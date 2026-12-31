# Pek.SXEngine · 项目指令

> 全项目通用规则见用户级《跨项目接续协议》（本机 `%APPDATA%\Code\User\prompts\跨项目接续协议.instructions.md` 或 `%USERPROFILE%\.copilot\instructions\跨项目接续协议.instructions.md`；模板在 `tools/continuity/templates/`）。
> **开工先读（存在则读，按序）**：`.github/copilot-instructions.md` → `docs/项目接续指南.md` → `docs/用户档案.md` → `docs/项目记忆.md` → `docs/决策记录.md` 最新节。

## 项目速览

- **定位**：**Zig 0.17.1** 实现的高性能时序数据库（对标 TDengine 3.0）；集群方案 = **内置 Multi-Raft**（meta group 3 副本 Raft + 每 vgroup 独立 Raft 组），**单二进制 `sxnode`、无外部依赖**（不需要 etcd / ZK / 对象存储）。
- **技术栈**：纯 `std` + 公共库 **zzig**（唯一 path 依赖 `../zzig`，不引其它第三方）。
- **产物**：库模块 `sxengine`（`src/sxengine.zig`）+ 二进制 `sxnode`（`src/main.zig`）+ 一键回归 `tools/regression.ps1`。
- **当前阶段**：第一阶段「集群内核」已跑通（Raft 选主 / 复制 / 元数据 / 分片路由 / 3 节点 TCP 集群）；第二阶段「时序存储引擎」待做。

## 关键约定（改动前必读）

- **复用 zzig 是硬要求**（用户 2026-12-31 原话：「日志要下沉复用 zzig 的」「整个项目都要考虑复用下沉」）：
  - 日志：`src/log_tag.zig` 只做**实例化** `zzig.log_tag.Tagged("[sxengine]")`，业务代码一律 `log.info/warn/err`，不写死前缀、不自己拼前缀；
  - 文件：`zzig.fsio`（`makePath` / `readFileAlloc` / `writeFileDurable` / `exists`），自己不再写一份；
  - 哈希：`zzig.hash`（`Fnv1a32` / `fnv1a32`）；
  - 新增通用能力先查 zzig，可复用的**下沉到 zzig**（如 `writeFileDurable`），同一逻辑出现第二份就下沉。
- **Raft 核心（`src/raft/raft.zig`）是纯状态机**：无 I/O、无线程；`tick` / `propose` / `step(msg)` 驱动，输出走 `takeOutbox`，已提交条目由 `applyPending` 交给状态机；持久化经 `Store` **同步落盘（先落盘再回包）**。
- **节点运行时（`src/cluster/node.zig`）**：一把 `mutex` 保护 raft + meta（Raft 非线程安全），**网络 I/O 一律在锁外**；每连接一线程；`stop` 等 `active_conns` 归零再释放内存。
- **帧协议（`src/net/frame.zig`）**：`[u32 len][u8 kind][payload]`，kind = raft(1) / client_request(2) / client_reply(3)；`Conn` 持读写缓冲避免粘包丢帧。
- **日志文案三要素**：凡失败/异常/拒绝都要 `warn/err` 写清「做什么 / 为什么 / 上下文（路径·端口·状态码·字节数）」，不许吞异常。
- **Zig 0.17.1 已踩坑**：`std.ArrayList` 的 capacity 与 items 分离（**不能** `gpa.free(list.items)`，整体移出容器再 `deinit`）；无 `std.meta.intToEnum`（用 `std.enums.fromInt(...) orelse error`）；`IpAddress.connect(io, .{})` 必须 `.mode = .stream`；`[_]T{v} ** n` 失效（用 `@splat`）；`b.args` 不存在；`///` 不能挂 `test`；`zig build test` 结果会被缓存（用 `-Drerun-nonce=<时间戳>` 强制重跑）；多线程测试用 `std.heap.smp_allocator` + `std.Io.Threaded`。
- 中文 `.ps1` 必须 **UTF-8 with BOM**；PS 5.1 下外部命令后用 `$LASTEXITCODE` 判定，不要 `2>&1 |` 盲信管道。

## 构建与验证

```powershell
zig build                                   # 构建 zig-out/bin/sxnode.exe
zig build test --summary all                # 单元测试（内存集群模拟，基线 23）
zig build integration --summary all         # 3 节点真实 TCP 集成测试（基线 1）
powershell -NoProfile -ExecutionPolicy Bypass -File tools\regression.ps1   # 一键回归：build → 单测 → 集成
```

当前基线：单测 **23/23**、集成 **1/1**、`tools/regression.ps1` 退出码 0。改 Raft / 运行时 / 帧协议后必须重跑一键回归（回归脚本自带 `-Drerun-nonce` 强制重跑，不吃缓存）。

## 每轮收尾（务必）

① `docs/决策记录.md` 新增一节（**含用户原话**）；② 运行 `tools/continuity/sync-memory.ps1` 同步记忆
（项目根目录运行或传 `-ProjectPath`）；③ 跑 `tools/regression.ps1` 回归并如实汇报；④ 提交（提交信息中文、用 `git commit -F <UTF-8 文件>`）。
