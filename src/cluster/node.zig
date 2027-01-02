//! 节点运行时：多个 Raft 组（meta group 0 + 每个 vgroup 一个数据组）接到真实 TCP 上。
//!
//! - 组 0 = 元数据组（状态机 `Meta`：节点表 / vgroup 分配）
//! - 组 >=1 = 数据组（状态机 `tsdb.engine.Engine`：表 + 时间序列行）
//!   meta 提交 `create_vgroup` 后，所有副本节点自动建本地组（`reconcileVGroupsLocked`）
//! - tick 线程：每 `tick_ms` 推进所有组（选主 / 心跳），发送 outbox 消息
//! - 监听线程：`accept` → 每连接一个线程读帧（Raft RPC 或客户端命令）
//! - 线程模型：一把 `mutex` 保护全部组（Raft 纯状态机自身不是线程安全的）；
//!   **网络 I/O 一律在锁外做**，避免阻塞状态机。
//! - 数据请求路由：表名 → vgroup → 组 leader；本节点不是 leader 就转发（客户端无感知）。

const std = @import("std");
const zzig = @import("zzig");
const log = @import("../log_tag.zig");
const types = @import("../raft/types.zig");
const storage = @import("../raft/storage.zig");
const raft_mod = @import("../raft/raft.zig");
const meta_mod = @import("meta.zig");
const shard = @import("shard.zig");
const engine_mod = @import("../tsdb/engine.zig");
const sql_mod = @import("../tsdb/sql.zig");
const net = @import("../net/frame.zig");
const client_mod = @import("../net/client.zig");

const NodeId = types.NodeId;
const Index = types.Index;
const Message = types.Message;
const Raft = raft_mod.Raft;
const Meta = meta_mod.Meta;
const Engine = engine_mod.Engine;

pub const PeerAddr = struct {
    id: NodeId,
    addr: []const u8,
};

pub const Config = struct {
    id: NodeId,
    /// 本节点监听地址，如 "127.0.0.1:7301"
    listen: []const u8,
    /// 集群全部节点（含自身）的 id + 地址
    peers: []const PeerAddr,
    /// 数据目录（每个组落在 `<data_dir>/group-<id>/`）
    data_dir: []const u8,
    tick_ms: u64 = 20,
    /// WAL 落盘模式：strict = 每批回包前 fsync；window = 只写不 fsync，后台按窗口批量 fsync
    /// ★ 默认 window（§40）：对齐 TDengine（`TSDB_DEFAULT_WAL_LEVEL` 非 Windows=1 只写不 fsync；
    ///   Windows=2 且 `TSDB_DEFAULT_FSYNC_PERIOD=3000ms`）——它们都没有「每批 fsync 才回包」这个默认档。
    ///   要「回包即落盘」的部署显式传 `.strict`；元数据组不受这个开关影响（永远 strict）。
    wal_sync: WalSync = .window,
    /// 时间窗模式的刷盘间隔（ms）
    wal_window_ms: u64 = 5,
    /// 数据组快照的最小条数阈值（默认 8192；集成测试调小以便触发）
    /// ★ 不能小：一条批量写入可以到 810KB，256 条 = 200MB 日志 → 触发一次 200MB 级别的
    ///   快照序列化（在节点锁内）+ 落盘 fsync（§29 实测：strict 被这个打到 0.6M、tick 锁内 543ms）
    compact_min_entries: u32 = 8192,
    /// 第46轮（自动 TTL / 保留期）：> 0 时，vgroup leader 周期对本组表提议
    /// `op_drop_before(now - ttl_ms)`（0 = 关；不传就与以前完全一样）
    ttl_ms: u64 = 0,
    /// 自动 TTL 的巡检间隔（ms，默认 1000）
    ttl_check_ms: u64 = 1000,
    /// 第48轮：自动 TTL 按分区对齐（> 0 时 cutoff 向下对齐到分区起点，只删整分区；0 = 逐点口径）
    ttl_partition_ms: u64 = 0,
    /// 第50轮（自动 SST 落盘）：表的**内存点数**超过该值就把最旧的整块落成段文件（0 = 关）
    sst_flush_rows: u64 = 0,
    /// 自动 SST 落盘的巡检间隔（ms，默认 1000）
    sst_check_ms: u64 = 1000,
    /// 自动 SST 落盘后表内至少保留的点数（默认 4096 = 8 块；留着尾块让顺序写入仍是尾插）
    sst_keep_rows: u64 = 4096,
    /// 第54轮（读写分离 / follower read）：读命令路由模式（默认 off = 和写一样只走 leader）
    follower_read: FollowerRead = .off,
};

/// 第54轮（读写分离 / follower read）：读命令路由模式（写命令永远只走 leader）。
/// - off：读也只走 leader（强一致，和以前完全一样）
/// - local：本节点是该 vgroup 副本时直接本地读（**弱一致**：follower 可能落后几毫秒；无 leader 时也能读旧值）
/// - lease：本地读前先向 leader 取 read index，等本地 apply 追平再读（强一致读）；
///   追不上（超时 / 取不到 read index）就回退：把读转发给 leader
pub const FollowerRead = enum { off, local, lease };

/// WAL 落盘模式。
/// - strict：回包前必须 fsync（不丢已确认数据），并发写入靠组提交共用一次 fsync
/// - window：对齐 TDengine 3.x 口径（数据日志只 write 不 fsync，靠后台窗口刷盘；
///   崩溃最多丢一个窗口的数据）；带 fsync 的只有元数据组与窗口刷盘
pub const WalSync = enum { strict, window };

pub const meta_group_id: u32 = 0;

const GroupKind = enum { meta, data };

/// 一个 Raft 组：Raft 核心 + 持久化 + 应用层状态机
const Group = struct {
    id: u32,
    raft: *Raft,
    store_file: *storage.FileStore,
    app: App,
    /// 组提交锁：并发的 propose 共用同一次 WAL fsync（拿锁的线程一次 fsync 覆盖其他线程已写入的条目）
    sync_mutex: std.Io.Mutex = .init,
    /// strict 模式 follower：**等 fsync 完成才发**的回包先攒在这里，由后台线程合并成一次 fsync 再一起回
    /// （以前是每帧各自 fsync：实测平均 101ms/次、心跳最大排队 6.7s、写出最大 1198ms）。
    deferred: std.ArrayList(Outbound) = .empty,
    /// 第34轮：strict 下本组的 follower 落盘线程（每组一条，避免单线程串行刷所有组）
    wake_mutex: std.Io.Mutex = .init,
    wake_cond: std.Io.Condition = .init,
    sync_thread: ?std.Thread = null,

    const App = union(enum) {
        meta: Meta,
        data: Engine,
    };
};

/// 待发出的 Raft 消息（带所属组 id：帧负载 = [u32 group_id][message bytes]）
const Outbound = struct {
    group_id: u32,
    msg: Message,
    /// 入发送队列的时刻（ns）：用来量「入队 → 写出」的排队延迟（诊断队头阻塞）
    enq_ns: u64 = 0,
};

const Outbox = struct {
    gpa: std.mem.Allocator,
    list: std.ArrayList(Outbound) = .empty,

    fn deinit(self: *Outbox) void {
        for (self.list.items) |*o| o.msg.deinit(self.gpa);
        self.list.deinit(self.gpa);
    }
};

/// 数据请求路由结果
const Route = union(enum) {
    /// 本节点是该 vgroup 的 leader，本地处理
    local: *Group,
    /// 转发给该节点（leader 或副本）
    forward: NodeId,
    /// 还没有创建任何 vgroup
    no_vgroup,
    /// 组存在但还没选出 leader
    no_leader,
};

/// 写入路径分段计时（诊断性能瓶颈用；只累加，在 stop() 打一行）
/// 每条 proposeAndWait 记：锁内(propose+apply) / flush / durable / 等 apply；
/// onRaftFrame 记 step 与 processLocked（apply）。
const Prof = struct {
    batches: std.atomic.Value(u64) = .init(0),
    lock_ns: std.atomic.Value(u64) = .init(0),
    flush_ns: std.atomic.Value(u64) = .init(0),
    durable_ns: std.atomic.Value(u64) = .init(0),
    wait_ns: std.atomic.Value(u64) = .init(0),
    total_ns: std.atomic.Value(u64) = .init(0),
    raft_msgs: std.atomic.Value(u64) = .init(0),
    step_ns: std.atomic.Value(u64) = .init(0),
    /// 带数据的 AppendEntries 帧（entries.len > 0）的 step 次数与纳秒
    step_data_n: std.atomic.Value(u64) = .init(0),
    step_data_ns: std.atomic.Value(u64) = .init(0),
    /// 空心跳 AppendEntries（entries.len == 0）
    step_hb_n: std.atomic.Value(u64) = .init(0),
    step_hb_ns: std.atomic.Value(u64) = .init(0),
    apply_ns: std.atomic.Value(u64) = .init(0),
    /// apply（processLocked）细项：引擎 apply / 收集出箱 / 同步 vgroup
    apply_eng_ns: std.atomic.Value(u64) = .init(0),
    apply_meta_ns: std.atomic.Value(u64) = .init(0),
    outbox_ns: std.atomic.Value(u64) = .init(0),
    reconcile_ns: std.atomic.Value(u64) = .init(0),
    send_msgs: std.atomic.Value(u64) = .init(0),
    send_ns: std.atomic.Value(u64) = .init(0),
    /// 发送队列排队延迟：入队 → 发送线程开始写（累计 / 最大）
    send_queue_ns: std.atomic.Value(u64) = .init(0),
    send_queue_max_ns: std.atomic.Value(u64) = .init(0),
    /// 单条消息「编码 + 写出」的最大耗时（写阻塞的直接证据）
    send_write_max_ns: std.atomic.Value(u64) = .init(0),
    /// 空心跳（entries 为空）在队列里等过的最大时长
    hb_queue_max_ns: std.atomic.Value(u64) = .init(0),
    /// follower 数据帧的 WAL fsync（锁外）次数与纳秒
    fsync_n: std.atomic.Value(u64) = .init(0),
    fsync_ns: std.atomic.Value(u64) = .init(0),
    /// tick 线程诊断：次数 / 等节点锁 / 锁内 / 锁外发送 / 两次 tick 的最大间隔
    tick_n: std.atomic.Value(u64) = .init(0),
    tick_lockwait_ns: std.atomic.Value(u64) = .init(0),
    tick_locked_ns: std.atomic.Value(u64) = .init(0),
    tick_send_ns: std.atomic.Value(u64) = .init(0),
    tick_gap_max_ns: std.atomic.Value(u64) = .init(0),
    /// 帧解码（decodeMessage，含 810KB 的拷贝/分配）累计纳秒与次数
    decode_ns: std.atomic.Value(u64) = .init(0),
    decode_n: std.atomic.Value(u64) = .init(0),
    /// 读帧（conn.readFrame：810KB 的分配 + 读系统调用）累计纳秒与次数
    read_ns: std.atomic.Value(u64) = .init(0),
    read_n: std.atomic.Value(u64) = .init(0),
    /// tick 线程在节点锁上等过的**最长时间**（平均值会掩盖「被锁住 500ms」这类尖峰）
    tick_lockwait_max_ns: std.atomic.Value(u64) = .init(0),
    tick_locked_max_ns: std.atomic.Value(u64) = .init(0),
};

fn nowNs(io: std.Io) u64 {
    return @intCast(std.Io.Clock.real.now(io).nanoseconds);
}

pub const Node = struct {
    gpa: std.mem.Allocator,
    io: std.Io,
    id: NodeId,
    listen: []const u8, // owned
    /// 写入路径分段计时（诊断用）
    prof: Prof = .{},
    data_dir: []const u8, // owned
    peers: []PeerAddr, // owned
    tick_ms: u64,
    /// tick 线程上一次进入 tickOnce 的时刻（必须每节点一份：同进程跑多个节点时全局变量会串线）
    tick_last_start_ns: u64 = 0,
    wal_sync: WalSync = .window,
    wal_window_ms: u64 = 5,
    /// 第54轮（读写分离）：读命令路由模式（写命令不受影响，永远只走 leader）
    follower_read: FollowerRead = .off,
    compact_min_entries: u32 = 8192,
    flush_thread: ?std.Thread = null,
    /// 第46轮（自动 TTL）：> 0 时 leader 周期对组内表提议 `op_drop_before(now - ttl_ms)`
    ttl_ms: u64 = 0,
    ttl_check_ms: u64 = 1000,
    ttl_partition_ms: u64 = 0,
    ttl_thread: ?std.Thread = null,
    /// 第50轮（自动 SST 落盘）：内存点数超过 `sst_flush_rows` 时把最旧的整块落成段（0 = 关）
    sst_flush_rows: u64 = 0,
    sst_check_ms: u64 = 1000,
    sst_keep_blocks: usize = 8,
    sst_thread: ?std.Thread = null,
    /// 第39轮 NodeWal：节点级共享 WAL 宿主（`<data_dir>/nodewal/node.wal`）——
    /// 本节点所有组的 WAL 都写进这一个文件（记录里带 gid），**一次 fsync 覆盖所有组**。
    /// §33 实测：3 节点各自 meta+3 数据组 = 10 条 fsync 流争一块盘，单次掉到 27–34ms。
    node_wal: ?*storage.FileStore = null,
    /// 共享 WAL 的组提交锁（同一时刻只有一个线程在 fsync）
    wal_sync_mutex: std.Io.Mutex = .init,
    /// 共享 WAL strict：follower 回包入 deferred 后唤醒后台线程
    wal_wake_mutex: std.Io.Mutex = .init,
    wal_wake_cond: std.Io.Condition = .init,
    /// 每次共享 fsync 时各组「可落盘到的上界」（只由持 wal_sync_mutex 的线程读写）
    sync_uptos: std.ArrayList(Index) = .empty,

    mutex: std.Io.Mutex = .init,
    groups: std.ArrayList(*Group) = .empty,

    listener: std.Io.net.Server,
    bind_addr: std.Io.net.IpAddress,
    running: std.atomic.Value(bool) = .init(true),
    /// 与 peers 对齐：对端发送失败后到该时间戳（ms）之前不再尝试连接（避开同步 connect 阻塞 tick 线程）
    peer_down_until: []std.atomic.Value(u64) = &.{},
    /// 与 peers 对齐的**长连接**（只给发送线程用，无锁）：
    /// 每条 Raft 消息都新建 TCP 连接会导致发送线程吞吐暴跌（实测 4 节点基准从毫秒级退化到秒级），
    /// 并且对端每接受一条连接就 spawn 一个线程。写失败就关掉置 null，下条消息重连。
    peer_streams: []?std.Io.net.Stream = &.{},
    /// 发送线程专用的帧组装缓冲（复用；仅该对端的 sendThread 访问，无锁）
    send_bufs: []std.ArrayList(u8) = &.{},
    /// 活动连接数：stop 时等它归零再释放内存（避免连接线程还在用 self）
    active_conns: std.atomic.Value(u32) = .init(0),
    /// 第72轮：所有连接线程挂在这个 Io.Group 里 —— `stop()` 用 `conn_group.cancel(io)` 打断阻塞中的 net_read
    conn_group: std.Io.Group = .init,
    /// 已接受的连接清单：stop 时主动 close 这些长连接，让连接线程的 readFrame 立刻返回（否则线程不退出）
    conn_mutex: std.Io.Mutex = .init,
    conn_streams: std.ArrayList(std.Io.net.Stream) = .empty,
    tick_thread: ?std.Thread = null,
    serve_thread: ?std.Thread = null,
    // 发送线程：tick / 连接线程只入队，真正的 connect + 写帧在这里做
    // （对端宕机时 connect 可能阻塞 1~2 秒，不能让它阻塞选举计时）
    // ★ 每对端一条发送线程：单线程时一个对端的 810KB 慢写会把发给另一个对端的心跳排在后面
    //   （实测 vg1_c8：队列最大等待 313ms、心跳最大排队 25ms，单条写出最大 27ms）
    send_lists: []std.ArrayList(Outbound) = &.{},
    send_mutexes: []std.Io.Mutex = &.{},
    send_conds: []std.Io.Condition = &.{},
    send_threads: []?std.Thread = &.{},
    /// 「有新的 apply 进展」条件变量：proposeAndWait 等提交改成等它，不再 sleep 轮询
    /// （实测 Windows 上 1ms sleep 实际粒度 15.6ms，3 节点 3 副本每批 17ms 里 15ms 就是这一觉）
    apply_cond: std.Io.Condition = .init,

    // ------------------------- 启动 / 停止 -------------------------

    pub fn start(gpa: std.mem.Allocator, io: std.Io, cfg: Config) !*Node {
        if (cfg.peers.len == 0) return error.EmptyPeers;

        const self = try gpa.create(Node);
        errdefer gpa.destroy(self);

        const listen = try gpa.dupe(u8, cfg.listen);
        errdefer gpa.free(listen);
        const data_dir = try gpa.dupe(u8, cfg.data_dir);
        errdefer gpa.free(data_dir);

        const peers = try gpa.alloc(PeerAddr, cfg.peers.len);
        errdefer gpa.free(peers);
        var built: usize = 0;
        errdefer for (peers[0..built]) |p| gpa.free(p.addr);
        for (cfg.peers, 0..) |p, i| {
            peers[i] = .{ .id = p.id, .addr = try gpa.dupe(u8, p.addr) };
            built = i + 1;
        }

        var has_self = false;
        for (peers) |p| {
            if (p.id == cfg.id) has_self = true;
        }
        if (!has_self) {
            log.err("启动节点失败：--peers 中找不到本节点 id={d}（共 {d} 个节点）", .{ cfg.id, peers.len });
            return error.SelfNotInPeers;
        }

        const bind_addr = parseListenAddr(listen) catch |e| {
            log.err("启动节点 {d} 失败：监听地址 {s} 不是 host:port 格式：{s}", .{ cfg.id, listen, @errorName(e) });
            return e;
        };
        var listener = bind_addr.listen(io, .{ .reuse_address = true }) catch |e| {
            log.err("启动节点 {d} 失败：监听 {s} 出错：{s}", .{ cfg.id, listen, @errorName(e) });
            return e;
        };
        errdefer listener.deinit(io);

        self.* = .{
            .gpa = gpa,
            .io = io,
            .id = cfg.id,
            .listen = listen,
            .data_dir = data_dir,
            .peers = peers,
            .tick_ms = if (cfg.tick_ms == 0) 20 else cfg.tick_ms,
            .wal_sync = cfg.wal_sync,
            .wal_window_ms = if (cfg.wal_window_ms == 0) 5 else cfg.wal_window_ms,
            .follower_read = cfg.follower_read,
            .compact_min_entries = if (cfg.compact_min_entries == 0) 8192 else cfg.compact_min_entries,
            .ttl_ms = cfg.ttl_ms,
            .ttl_check_ms = if (cfg.ttl_check_ms == 0) 1000 else cfg.ttl_check_ms,
            .ttl_partition_ms = cfg.ttl_partition_ms,
            .sst_flush_rows = cfg.sst_flush_rows,
            .sst_check_ms = if (cfg.sst_check_ms == 0) 1000 else cfg.sst_check_ms,
            .sst_keep_blocks = @max(@as(usize, 1), @as(usize, @intCast((cfg.sst_keep_rows + engine_mod.block_cap - 1) / engine_mod.block_cap))),
            .groups = .empty,
            .listener = listener,
            .bind_addr = listenAddr(&listener, bind_addr),
        };

        // 对端退避表（与 peers 对齐）
        self.peer_down_until = try gpa.alloc(std.atomic.Value(u64), peers.len);
        for (self.peer_down_until) |*p| p.* = std.atomic.Value(u64).init(0);

        // 对端长连接表（懒建，发消息时才 connect）
        self.peer_streams = try gpa.alloc(?std.Io.net.Stream, peers.len);
        @memset(self.peer_streams, null);

        // 每对端发送队列 / 锁 / 条件变量 / 帧缓冲
        self.send_lists = try gpa.alloc(std.ArrayList(Outbound), peers.len);
        @memset(self.send_lists, .empty);
        self.send_mutexes = try gpa.alloc(std.Io.Mutex, peers.len);
        for (self.send_mutexes) |*m| m.* = .init;
        self.send_conds = try gpa.alloc(std.Io.Condition, peers.len);
        for (self.send_conds) |*c| c.* = .init;
        self.send_threads = try gpa.alloc(?std.Thread, peers.len);
        @memset(self.send_threads, null);
        self.send_bufs = try gpa.alloc(std.ArrayList(u8), peers.len);
        @memset(self.send_bufs, .empty);

        // 第39轮：节点级共享 WAL（一次 fsync 覆盖本节点所有组）
        {
            const nw_dir = try std.fmt.allocPrint(gpa, "{s}/nodewal", .{data_dir});
            defer gpa.free(nw_dir);
            self.node_wal = storage.FileStore.openHost(gpa, io, nw_dir, "node.wal") catch |e| {
                log.err("启动节点 {d} 失败：打开共享 WAL（{s}/node.wal）出错：{s}", .{ self.id, nw_dir, @errorName(e) });
                return e;
            };
        }

        // 组 0：元数据组（成员 = --peers 的节点 id）
        const ids = try gpa.alloc(NodeId, peers.len);
        defer gpa.free(ids);
        for (peers, 0..) |p, i| ids[i] = p.id;
        _ = self.createGroup(meta_group_id, .meta, ids, nowMs(io)) catch |e| {
            log.err("启动节点 {d} 失败：初始化元数据组出错：{s}", .{ cfg.id, @errorName(e) });
            return e;
        };

        self.serve_thread = std.Thread.spawn(.{}, serveThread, .{self}) catch |e| {
            log.err("启动节点 {d} 失败：创建监听线程出错：{s}", .{ cfg.id, @errorName(e) });
            return e;
        };
        self.tick_thread = std.Thread.spawn(.{}, tickThread, .{self}) catch |e| {
            log.err("启动节点 {d} 失败：创建 tick 线程出错：{s}", .{ cfg.id, @errorName(e) });
            self.running.store(false, .release);
            return e;
        };
        for (0..peers.len) |pi| {
            self.send_threads[pi] = std.Thread.spawn(.{}, sendThread, .{ self, pi }) catch |e| {
                log.err("启动节点 {d} 失败：创建发往对端 {d} 的发送线程出错：{s}", .{ cfg.id, peers[pi].id, @errorName(e) });
                self.running.store(false, .release);
                return e;
            };
        }
        // 两种模式都起后台 WAL 线程：window = 按时间窗刷盘；strict = follower 的「合并 fsync + 一起回包」
        self.flush_thread = std.Thread.spawn(.{}, walWorkerThread, .{self}) catch |e| {
            log.err("启动节点 {d} 失败：创建 WAL 后台线程出错：{s}", .{ cfg.id, @errorName(e) });
            self.running.store(false, .release);
            return e;
        };
        // 第46轮：自动 TTL 巡检线程（只在 ttl_ms > 0 时起）
        if (self.ttl_ms > 0) {
            self.ttl_thread = std.Thread.spawn(.{}, ttlThread, .{self}) catch |e| {
                log.err("启动节点 {d} 失败：创建自动 TTL 线程出错：{s}", .{ cfg.id, @errorName(e) });
                self.running.store(false, .release);
                return e;
            };
        }
        // 第50轮：自动 SST 落盘线程（只在 sst_flush_rows > 0 时起）
        if (self.sst_flush_rows > 0) {
            if (self.sst_flush_rows <= cfg.sst_keep_rows) {
                log.warn("节点 {d} 自动 SST：--sst-keep-rows={d} ≥ --sst-flush-rows={d} —— 落盘后内存仍在阈值之上（每轮空转），请把 keep 设得明显小于 flush", .{ self.id, cfg.sst_keep_rows, self.sst_flush_rows });
            }
            self.sst_thread = std.Thread.spawn(.{}, sstThread, .{self}) catch |e| {
                log.err("启动节点 {d} 失败：创建自动 SST 落盘线程出错：{s}", .{ cfg.id, @errorName(e) });
                self.running.store(false, .release);
                return e;
            };
        }

        log.info("节点 {d} 已启动：监听 {s}（实际端口 {d}），peers={d}，数据目录 {s}，Raft 组 {d} 个", .{
            self.id, self.listen, self.boundPort(), self.peers.len, self.data_dir, self.groups.items.len,
        });
        return self;
    }

    /// 停止并释放（先置停止标志 + 回连唤醒 accept，再 join 线程、等连接线程退出）
    pub fn stop(self: *Node) void {
        if (!self.running.swap(false, .acq_rel)) return;
        if (self.bind_addr.connect(self.io, .{ .mode = .stream })) |s| {
            s.close(self.io);
        } else |_| {}
        if (self.tick_thread) |t| {
            t.join();
            self.tick_thread = null;
        }
        if (self.flush_thread) |t| {
            t.join();
            self.flush_thread = null;
        }
        if (self.ttl_thread) |t| {
            t.join();
            self.ttl_thread = null;
        }
        if (self.sst_thread) |t| {
            t.join();
            self.sst_thread = null;
        }
        // 第34轮：唤醒并 join 每组的 follower 落盘线程
        for (self.groups.items) |g| {
            g.wake_mutex.lockUncancelable(self.io);
            g.wake_cond.broadcast(self.io);
            g.wake_mutex.unlock(self.io);
        }
        for (self.groups.items) |g| {
            if (g.sync_thread) |th| {
                th.join();
                g.sync_thread = null;
            }
        }
        // 时间窗模式：退出前把脏 WAL 刷干净，不留未落盘数据
        if (self.wal_sync == .window) self.flushWalOnce();
        if (self.serve_thread) |t| {
            t.join();
            self.serve_thread = null;
        }
        // 唤醒并等每对端的发送线程退出（退出前会把队列里剩余消息发完/丢掉）
        for (self.send_conds) |*c| c.broadcast(self.io);
        for (self.send_threads) |maybe_t| {
            if (maybe_t) |t| t.join();
        }
        for (self.send_lists) |*l| {
            for (l.items) |*o| o.msg.deinit(self.gpa);
            l.deinit(self.gpa);
        }
        self.gpa.free(self.send_lists);
        self.gpa.free(self.send_mutexes);
        self.gpa.free(self.send_conds);
        self.gpa.free(self.send_threads);
        // 第72轮（修偶发 BadPathName 崩溃）：连接线程都在 `conn_group` 里。
        // **不要跨线程 `close`**（打断不了阻塞中的 net_read，连接线程还会拿 INVALID_HANDLE 继续跑），
        // 也不要指望 `shutdown()`：实测 Windows 上 net_read 是 AFD overlapped + alertable wait，
        // shutdown 返回成功但读线程照样卡着（stop 卡 18.8s）。
        // 只有 Io 的取消机制能打断它：`conn_group.cancel(io)` 会让阻塞中的 net_read 返回 error.Canceled，
        // 并且**返回时保证组内任务都已跑完** → 之后释放 group / node 才是安全的。
        self.conn_group.cancel(self.io);
        // 也唤醒在 proposeAndWait 里等提交的线程（它们会看到 running=false 立刻返回）
        self.mutex.lockUncancelable(self.io);
        self.apply_cond.broadcast(self.io);
        self.mutex.unlock(self.io);
        {
            const left = self.active_conns.load(.acquire);
            if (left > 0) {
                // 组已取消却还有线程在跑 → **绝不能释放 group / node**（否则 use-after-free）
                log.err("节点 {d} 停止失败：连接线程组已取消但仍有 {d} 个连接线程未退出，放弃本次释放（宁可泄漏也不 use-after-free），data_dir={s}", .{
                    self.id, left, self.data_dir,
                });
                return;
            }
        }
        // 连接线程都退了：清单里残留的句柄（理论上已被 unregisterConn 摘掉）再兜底关一遍
        {
            self.conn_mutex.lockUncancelable(self.io);
            for (self.conn_streams.items) |s| s.close(self.io);
            self.conn_streams.clearRetainingCapacity();
            self.conn_mutex.unlock(self.io);
        }
        self.conn_streams.deinit(self.gpa);
        self.listener.deinit(self.io);

        // 关掉发往各对端的长连接（发送线程已 join，这里独占）
        for (self.peer_streams) |maybe_s| {
            if (maybe_s) |s| s.close(self.io);
        }
        self.gpa.free(self.peer_streams);
        for (self.send_bufs) |*b| b.deinit(self.gpa);
        self.gpa.free(self.send_bufs);

        // 诊断：写入路径分段计时汇总（每节点一行；只在真有写入时打）
        {
            const nb = self.prof.batches.load(.monotonic);
            if (nb > 0 or self.prof.raft_msgs.load(.monotonic) > 0) {
                const nm = self.prof.raft_msgs.load(.monotonic);
                const ns = self.prof.send_msgs.load(.monotonic);
                const D = struct {
                    fn avg(v: u64, n: u64) u64 {
                        return v / (if (n == 0) 1 else n) / 1000; // µs
                    }
                };
                std.debug.print(
                    "[prof node{d}] batches={d} 平均µs: 锁内={d} flush={d} durable={d} 等apply={d} 总={d} | raft帧={d} step={d} apply={d} | send={d} 编码写帧={d}\n",
                    .{
                        self.id,
                        nb,
                        D.avg(self.prof.lock_ns.load(.monotonic), nb),
                        D.avg(self.prof.flush_ns.load(.monotonic), nb),
                        D.avg(self.prof.durable_ns.load(.monotonic), nb),
                        D.avg(self.prof.wait_ns.load(.monotonic), nb),
                        D.avg(self.prof.total_ns.load(.monotonic), nb),
                        nm,
                        D.avg(self.prof.step_ns.load(.monotonic), nm),
                        D.avg(self.prof.apply_ns.load(.monotonic), nm),
                        ns,
                        D.avg(self.prof.send_ns.load(.monotonic), ns),
                    },
                );
                const dn = self.prof.step_data_n.load(.monotonic);
                const hn = self.prof.step_hb_n.load(.monotonic);
                if (dn > 0 or hn > 0) {
                    std.debug.print("[prof node{d}] step 分类: 数据帧 n={d} 平均={d}µs | 空心跳 n={d} 平均={d}µs\n", .{
                        self.id,
                        dn,
                        D.avg(self.prof.step_data_ns.load(.monotonic), dn),
                        hn,
                        D.avg(self.prof.step_hb_ns.load(.monotonic), hn),
                    });
                }
                const fn_n = self.prof.fsync_n.load(.monotonic);
                if (fn_n > 0) {
                    std.debug.print("[prof node{d}] follower 锁外 fsync: n={d} 平均={d}µs\n", .{
                        self.id, fn_n, D.avg(self.prof.fsync_ns.load(.monotonic), fn_n),
                    });
                }
                const sn = self.prof.send_msgs.load(.monotonic);
                if (sn > 0) {
                    std.debug.print("[prof node{d}] send 队列: 消息={d} 平均等待={d}µs 最大等待={d}ms | 写出最大={d}ms | 心跳最大排队={d}ms\n", .{
                        self.id,
                        sn,
                        D.avg(self.prof.send_queue_ns.load(.monotonic), sn),
                        self.prof.send_queue_max_ns.load(.monotonic) / 1_000_000,
                        self.prof.send_write_max_ns.load(.monotonic) / 1_000_000,
                        self.prof.hb_queue_max_ns.load(.monotonic) / 1_000_000,
                    });
                }
                const dn2 = self.prof.decode_n.load(.monotonic);
                if (dn2 > 0) {
                    std.debug.print("[prof node{d}] 帧解码 n={d} 平均={d}µs（含 810KB 拷贝/分配）\n", .{
                        self.id, dn2, D.avg(self.prof.decode_ns.load(.monotonic), dn2),
                    });
                }
                const rn = self.prof.read_n.load(.monotonic);
                if (rn > 0) {
                    std.debug.print("[prof node{d}] 读帧 n={d} 平均={d}µs（含 810KB 分配 + 读调用）\n", .{
                        self.id, rn, D.avg(self.prof.read_ns.load(.monotonic), rn),
                    });
                }
                const tn = self.prof.tick_n.load(.monotonic);
                if (tn > 0) {
                    std.debug.print("[prof node{d}] tick n={d} 平均µs: 等锁={d} 锁内={d} 锁外发送={d} | 最大ms: 相邻间隔={d} 等锁={d} 锁内={d}\n", .{
                        self.id,
                        tn,
                        D.avg(self.prof.tick_lockwait_ns.load(.monotonic), tn),
                        D.avg(self.prof.tick_locked_ns.load(.monotonic), tn),
                        D.avg(self.prof.tick_send_ns.load(.monotonic), tn),
                        self.prof.tick_gap_max_ns.load(.monotonic) / 1_000_000,
                        self.prof.tick_lockwait_max_ns.load(.monotonic) / 1_000_000,
                        self.prof.tick_locked_max_ns.load(.monotonic) / 1_000_000,
                    });
                }
                std.debug.print("[prof node{d}] apply 细项（合计µs，均摊到 raft 帧）: 引擎={d} meta={d} 出箱={d} 同步vg={d}\n", .{
                    self.id,
                    D.avg(self.prof.apply_eng_ns.load(.monotonic), nm),
                    D.avg(self.prof.apply_meta_ns.load(.monotonic), nm),
                    D.avg(self.prof.outbox_ns.load(.monotonic), nm),
                    D.avg(self.prof.reconcile_ns.load(.monotonic), nm),
                });
            }
            for (self.groups.items) |g| {
                const c = g.store_file.prof_append_calls.load(.monotonic);
                if (c == 0) continue;
                std.debug.print("[prof node{d} g{d}] wal append(w) calls={d} 平均µs: 构建={d} 等锁={d} | 扩容={d} 次 容量={d}KB 拷贝={d} 哈希={d}\n", .{
                    self.id,                                                 g.id,                                                         c,
                    g.store_file.prof_append_ns.load(.monotonic) / c / 1000, g.store_file.prof_append_lock_ns.load(.monotonic) / c / 1000, g.store_file.prof_grow_calls.load(.monotonic),
                    g.store_file.prof_cap_now.load(.monotonic) / 1024,       g.store_file.prof_slice_ns.load(.monotonic) / c / 1000,       g.store_file.prof_hash_ns.load(.monotonic) / c / 1000,
                });
                const sc = g.store_file.prof_sync_calls.load(.monotonic);
                if (sc > 0) {
                    std.debug.print("[prof node{d} g{d}] wal syncWal n={d} 平均={d}µs（append {d} 次 / sync {d} 次 = 每次 fsync 盖 {d} 条）\n", .{
                        self.id,
                        g.id,
                        sc,
                        g.store_file.prof_sync_ns.load(.monotonic) / sc / 1000,
                        c,
                        sc,
                        c / sc,
                    });
                }
            }
        }

        for (self.groups.items) |g| self.destroyGroup(g);
        self.groups.deinit(self.gpa);

        // 第39轮：共享 WAL 宿主的统计与收尾（各组已销毁，句柄不再被引用）
        if (self.node_wal) |host| {
            const sc = host.prof_sync_calls.load(.monotonic);
            const ac = host.prof_append_calls.load(.monotonic);
            if (ac > 0 or sc > 0) {
                std.debug.print("[prof node{d} 共享WAL] append={d} 次 构建={d}µs/次 | syncWal n={d} 平均={d}µs（每次 fsync 盖 {d} 条）| 文件={d}MB\n", .{
                    self.id,
                    ac,
                    if (ac == 0) 0 else host.prof_append_ns.load(.monotonic) / ac / 1000,
                    sc,
                    if (sc == 0) 0 else host.prof_sync_ns.load(.monotonic) / sc / 1000,
                    if (sc == 0) 0 else ac / sc,
                    host.wal_offset / (1024 * 1024),
                });
            }
            host.close();
            self.node_wal = null;
        }
        self.sync_uptos.deinit(self.gpa);

        if (self.peer_down_until.len > 0) self.gpa.free(self.peer_down_until);
        for (self.peers) |p| self.gpa.free(p.addr);
        self.gpa.free(self.peers);
        self.gpa.free(self.listen);
        self.gpa.free(self.data_dir);
        self.gpa.destroy(self);
    }

    fn boundPort(self: *const Node) u16 {
        return self.listener.socket.address.getPort();
    }

    // ------------------------- 组管理 -------------------------

    fn findGroup(self: *Node, id: u32) ?*Group {
        for (self.groups.items) |g| {
            if (g.id == id) return g;
        }
        return null;
    }

    fn createGroup(self: *Node, id: u32, kind: GroupKind, members: []const NodeId, now_ms: u64) !*Group {
        const g = try self.gpa.create(Group);
        errdefer self.gpa.destroy(g);

        const dir = try std.fmt.allocPrint(self.gpa, "{s}/group-{d}", .{ self.data_dir, id });
        defer self.gpa.free(dir);

        const store_file = blk: {
            // 第39轮：有共享 WAL 宿主时，本组 WAL 写进节点级 node.wal（带 gid），一次 fsync 覆盖所有组
            if (self.node_wal) |host| {
                break :blk storage.FileStore.openShared(self.gpa, self.io, dir, host, id) catch |e| {
                    log.err("节点 {d} 创建组 {d} 失败：打开目录 {s}（共享 WAL）出错：{s}", .{ self.id, id, dir, @errorName(e) });
                    return e;
                };
            }
            break :blk storage.FileStore.open(self.gpa, self.io, dir) catch |e| {
                log.err("节点 {d} 创建组 {d} 失败：打开目录 {s} 出错：{s}", .{ self.id, id, dir, @errorName(e) });
                return e;
            };
        };
        errdefer store_file.close();

        // 先建状态机；数据组若存在快照，先用快照重建状态（再让 Raft 从快照之后的位置载入 WAL）
        var app: Group.App = switch (kind) {
            .meta => .{ .meta = Meta.init(self.gpa) },
            .data => blk: {
                var eng = Engine.init(self.gpa);
                // 块（8KB）走预缺页池：后台线程提前触碰页，apply 不再为每批 98 个新块付缺页（§27 实测 ~480µs/批）
                eng.enablePrefault() catch |e| {
                    log.warn("节点 {d} 组 {d}：块预缺页池启动失败（回退为普通分配）：{s}", .{ self.id, id, @errorName(e) });
                };
                // 第49轮（SST 落盘）：段目录 = <group_dir>/sst
                {
                    const sst_dir = std.fmt.allocPrint(self.gpa, "{s}/sst", .{dir}) catch |e| {
                        log.warn("节点 {d} 组 {d}：拼 SST 目录失败：{s}", .{ self.id, id, @errorName(e) });
                        break :blk .{ .data = eng };
                    };
                    defer self.gpa.free(sst_dir);
                    eng.enableSegments(self.io, sst_dir) catch |e| {
                        log.warn("节点 {d} 组 {d}：启用 SST 段目录 {s} 失败：{s}", .{ self.id, id, sst_dir, @errorName(e) });
                    };
                }
                break :blk .{ .data = eng };
            },
        };
        var app_moved = false;
        errdefer if (!app_moved) switch (app) {
            .meta => |*m| m.deinit(),
            .data => |*e| e.deinit(),
        };

        var snap_index: Index = 0;
        var snap_term: types.Term = 0;
        if (kind == .data) {
            const loaded = store_file.loadSnapshot(self.gpa) catch |e| blk: {
                log.err("节点 {d} 组 {d} 读取快照失败（按空状态启动）：{s}", .{ self.id, id, @errorName(e) });
                break :blk null;
            };
            if (loaded) |s0| {
                var snap = s0;
                defer snap.deinit();
                snap_index = snap.index;
                snap_term = snap.term;
                const p = snap.payload;
                var pos: usize = 0;
                var cmds: usize = 0;
                while (pos + 4 <= p.len) {
                    const clen = std.mem.readInt(u32, p[pos..][0..4], .little);
                    pos += 4;
                    if (pos + clen > p.len) break;
                    app.data.applyCommand(p[pos .. pos + clen]) catch |e| {
                        log.err("节点 {d} 组 {d} 快照回放失败（offset={d}，{d} 字节）：{s}", .{ self.id, id, pos, clen, @errorName(e) });
                        break;
                    };
                    pos += clen;
                    cmds += 1;
                }
                log.info("节点 {d} 组 {d} 已按快照恢复：index={d} 命令={d} 字节={d}", .{ self.id, id, snap_index, cmds, p.len });
            }
            // 第52轮：快照回放完 → 清掉 sst 目录里不再被引用的孤儿段（上次运行残留 / 旧快照的段）
            _ = app.data.pruneOrphanSegments();
        }

        // 每个组用不同的随机种子：否则所有组选主结果一模一样（同一个节点当全部 vgroup 的 leader，
        // 多 vgroup 分片等于没分）—— 实测 3 个组全部落在 node3。
        const seed: u64 = 0x9E3779B97F4A7C15 ^ (@as(u64, id) *% 0xBF58476D1CE4E5B9);
        const raft = Raft.init(self.gpa, .{
            .id = self.id,
            .peers = members,
            .seed = seed,
            .snapshot_index = snap_index,
            .snapshot_term = snap_term,
        }, .{ .file = store_file }, now_ms) catch |e| {
            log.err("节点 {d} 创建组 {d} 失败：初始化 Raft 出错：{s}", .{ self.id, id, @errorName(e) });
            return e;
        };
        errdefer raft.deinit();
        // 元数据组永远严格落盘（量小、关键）；数据组跟着 wal_sync 模式
        raft.wal_fsync = if (kind == .meta) true else (self.wal_sync == .strict);

        g.* = .{
            .id = id,
            .raft = raft,
            .store_file = store_file,
            .app = app,
        };
        app_moved = true;
        try self.groups.append(self.gpa, g);
        // 第34轮：strict 下每组一条 follower 落盘线程（原来单线程串行刷所有组，后面的组要白等前面的 fsync）
        // 第39轮：共享 WAL 下由节点级 walWorkerThread 统一做（一次 fsync 覆盖所有组），不再每组开线程
        if (self.wal_sync == .strict and self.node_wal == null) {
            g.sync_thread = std.Thread.spawn(.{}, groupSyncThread, .{ self, g }) catch |e| blk: {
                log.warn("节点 {d} 组 {d}：创建 follower 落盘线程失败（该组不会自动回包）：{s}", .{ self.id, id, @errorName(e) });
                break :blk @as(?std.Thread, null);
            };
        }
        return g;
    }

    fn destroyGroup(self: *Node, g: *Group) void {
        for (g.deferred.items) |*o| o.msg.deinit(self.gpa);
        g.deferred.deinit(self.gpa);
        g.raft.deinit();
        switch (g.app) {
            .meta => |*m| m.deinit(),
            .data => |*e| e.deinit(),
        }
        g.store_file.close();
        self.gpa.destroy(g);
    }

    /// meta 状态机提交新的 vgroup 后：凡是自己的副本节点都在本地建数据组
    fn reconcileVGroupsLocked(self: *Node) !void {
        const meta_g = self.findGroup(meta_group_id) orelse return;
        const meta = switch (meta_g.app) {
            .meta => |*m| m,
            else => return,
        };
        for (meta.vgroups.items) |v| {
            if (self.findGroup(v.id) != null) continue;
            var is_replica = false;
            for (v.replicas) |r| {
                if (r == self.id) is_replica = true;
            }
            if (!is_replica) continue;

            // 副本必须都能在 --peers 里找到地址（MVP 限制：暂不支持动态成员变更）
            var all_known = true;
            for (v.replicas) |r| {
                if (self.peerAddr(r) == null) all_known = false;
            }
            if (!all_known) {
                log.warn("节点 {d}：vgroup {d} 的副本不全在 --peers 中，跳过本地建组", .{ self.id, v.id });
                continue;
            }

            _ = self.createGroup(v.id, .data, v.replicas, nowMs(self.io)) catch |e| {
                log.err("节点 {d}：创建数据组 vgroup {d} 失败：{s}", .{ self.id, v.id, @errorName(e) });
                continue;
            };
            log.info("节点 {d}：数据组 vgroup {d} 已就绪（{d} 副本）", .{ self.id, v.id, v.replicas.len });
        }
    }

    // ------------------------- 线程入口 -------------------------

    fn tickThread(self: *Node) void {
        while (self.running.load(.acquire)) {
            std.Io.sleep(self.io, .{ .nanoseconds = self.tick_ms * std.time.ns_per_ms }, .awake) catch {};
            if (!self.running.load(.acquire)) break;
            self.tickOnce() catch |e| {
                log.err("节点 {d} tick 出错：{s}", .{ self.id, @errorName(e) });
            };
        }
    }

    /// WAL 后台线程：window 模式按 `wal_window_ms` 把脏 WAL fsync 一次；
    /// strict 模式做 follower 的组提交（每 ~1ms 把攒下的回包对应字节 fsync 一次再一起回包）。
    fn walWorkerThread(self: *Node) void {
        while (self.running.load(.acquire)) {
            if (self.wal_sync == .window) {
                std.Io.sleep(self.io, .{ .nanoseconds = self.wal_window_ms * std.time.ns_per_ms }, .awake) catch {};
                if (!self.running.load(.acquire)) break;
                self.flushWalOnce();
            } else if (self.node_wal != null) {
                // 第39轮：strict + 共享 WAL → 节点级组提交线程（等唤醒，最多 5ms 一轮）
                self.wal_wake_mutex.lockUncancelable(self.io);
                self.wal_wake_cond.waitTimeout(self.io, &self.wal_wake_mutex, .{ .duration = .{
                    .raw = .{ .nanoseconds = @as(i96, 5) * std.time.ns_per_ms },
                    .clock = .awake,
                } }) catch {};
                self.wal_wake_mutex.unlock(self.io);
                if (!self.running.load(.acquire)) break;
                self.wal_sync_mutex.lockUncancelable(self.io);
                self.sharedWalSyncLocked() catch {};
                self.wal_sync_mutex.unlock(self.io);
            } else {
                // 第34轮：strict 的 follower 落盘已改为每组一条线程（groupSyncThread），本线程只空转
                std.Io.sleep(self.io, .{ .nanoseconds = 50 * std.time.ns_per_ms }, .awake) catch {};
            }
        }
    }

    /// 第34轮：strict 下每组一条 follower 落盘线程：有待回包就立刻醒，只刷本组 WAL
    fn groupSyncThread(self: *Node, g: *Group) void {
        while (self.running.load(.acquire)) {
            g.wake_mutex.lockUncancelable(self.io);
            g.wake_cond.waitTimeout(self.io, &g.wake_mutex, .{ .duration = .{
                .raw = .{ .nanoseconds = @as(i96, 5) * std.time.ns_per_ms },
                .clock = .awake,
            } }) catch {};
            g.wake_mutex.unlock(self.io);
            if (!self.running.load(.acquire)) break;
            self.strictFollowerSyncGroup(g);
        }
    }

    /// strict 模式 follower 组提交：把 `g.deferred` 里等 fsync 的回包攒一批，
    /// 一次 `syncWal` 刷掉全部 pending（可能包含好几帧的数据），再一起把回包发出去。
    fn strictFollowerSyncGroup(self: *Node, g: *Group) void {
        var upto: Index = 0;
        var n_deferred: usize = 0;
        {
            self.mutex.lockUncancelable(self.io);
            n_deferred = g.deferred.items.len;
            upto = g.raft.log.lastIndex(); // 本次 fsync 能覆盖到哪（必须在 fsync 之前取）
            self.mutex.unlock(self.io);
        }
        if (n_deferred == 0) return;
        if (g.raft.durable_index >= upto) {
            // 已落盘（别的路径刚 fsync 过）：直接把这批回包放出去
        } else {
            const fs0 = nowNs(self.io);
            g.store_file.syncWal() catch |e| {
                log.err("节点 {d} 组 {d} follower WAL 后台落盘失败（{s}）：{s}，本轮不回包等下一轮", .{
                    self.id, g.id, g.store_file.wal_path, @errorName(e),
                });
                return;
            };
            _ = self.prof.fsync_n.fetchAdd(1, .monotonic);
            _ = self.prof.fsync_ns.fetchAdd(nowNs(self.io) - fs0, .monotonic);
        }

        var out = Outbox{ .gpa = self.gpa };
        defer out.deinit();
        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            g.raft.markDurable(upto) catch |e| {
                log.err("节点 {d} 组 {d} follower 标记落盘失败（upto={d}）：{s}", .{ self.id, g.id, upto, @errorName(e) });
                return;
            };
            self.processLocked(&out.list) catch |e| {
                log.err("节点 {d} 组 {d} follower apply 出错：{s}", .{ self.id, g.id, @errorName(e) });
            };
            // 只放「已确认落盘」的回包：回包带的 match_index > upto 的留在队列里等下一轮
            var i: usize = 0;
            while (i < g.deferred.items.len) {
                var o = g.deferred.items[i];
                const need: Index = switch (o.msg.payload) {
                    .append_entries_reply => |r| r.match_index,
                    else => 0,
                };
                if (need <= upto) {
                    out.list.append(self.gpa, o) catch {
                        o.msg.deinit(self.gpa);
                        _ = g.deferred.orderedRemove(i);
                        return;
                    };
                    _ = g.deferred.orderedRemove(i);
                } else {
                    i += 1;
                }
            }
        }
        self.flushOutbox(&out);
        self.apply_cond.broadcast(self.io);
    }

    /// 时间窗组提交的刷盘线程（仅 `wal_sync == .window` 时启动）：每 `wal_window_ms` 把脏 WAL fsync 一次
    fn flushThread(self: *Node) void {
        while (self.running.load(.acquire)) {
            std.Io.sleep(self.io, .{ .nanoseconds = self.wal_window_ms * std.time.ns_per_ms }, .awake) catch {};
            if (!self.running.load(.acquire)) break;
            self.flushWalOnce();
        }
    }

    /// 把「脏」脏的组的 WAL fsync 一次（先把指针拿进本地数组，fsync 不放锁内）
    fn flushWalOnce(self: *Node) void {
        // 第39轮：共享 WAL → 一次 fsync 覆盖所有组
        if (self.node_wal) |host| {
            if (!host.wal_dirty.load(.acquire)) return;
            host.syncWal() catch |e| {
                log.err("节点 {d} 后台共享 WAL 落盘失败：{s} offset={d}：{s}", .{ self.id, host.wal_path, host.wal_offset, @errorName(e) });
            };
            return;
        }
        var dirty: [16]*storage.FileStore = undefined;
        var n: usize = 0;
        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            for (self.groups.items) |g| {
                if (n < dirty.len and g.store_file.wal_dirty.load(.acquire)) {
                    dirty[n] = g.store_file;
                    n += 1;
                }
            }
        }
        for (dirty[0..n]) |sf| {
            sf.syncWal() catch |e| {
                log.err("节点 {d} 后台 WAL 落盘失败：{s} offset={d}：{s}", .{ self.id, sf.wal_path, sf.wal_offset, @errorName(e) });
            };
        }
    }

    fn serveThread(self: *Node) void {
        while (self.running.load(.acquire)) {
            const stream = self.listener.accept(self.io) catch |e| {
                if (!self.running.load(.acquire)) break;
                log.warn("节点 {d} accept 失败（继续监听）：{s}", .{ self.id, @errorName(e) });
                std.Io.sleep(self.io, .{ .nanoseconds = 10 * std.time.ns_per_ms }, .awake) catch {};
                continue;
            };
            _ = self.active_conns.fetchAdd(1, .acq_rel);
            {
                self.conn_mutex.lockUncancelable(self.io);
                self.conn_streams.append(self.gpa, stream) catch |e| {
                    self.conn_mutex.unlock(self.io);
                    _ = self.active_conns.fetchSub(1, .acq_rel);
                    stream.close(self.io);
                    log.err("节点 {d} 登记新连接失败（内存不足）：{s}（已关闭该连接）", .{ self.id, @errorName(e) });
                    continue;
                };
                self.conn_mutex.unlock(self.io);
            }
            // 第72轮：挂到 conn_group（stop 时 cancel 才能打断阻塞中的读；见 stop 里的说明）
            self.conn_group.concurrent(self.io, connThread, .{ self, stream }) catch |e| {
                _ = self.active_conns.fetchSub(1, .acq_rel);
                log.err("节点 {d} 创建连接线程失败：{s}（关闭该连接）", .{ self.id, @errorName(e) });
                self.unregisterConn(stream);
                continue;
            };
        }
    }

    fn connThread(self: *Node, stream: std.Io.net.Stream) std.Io.Cancelable!void {
        // 先注销（顺带把 socket 关掉，若 stop 已关则不再重关），再减计数
        defer _ = self.active_conns.fetchSub(1, .acq_rel);
        defer self.unregisterConn(stream);
        self.handleConn(stream) catch |e| {
            if (e == error.Canceled) return error.Canceled; // 第72轮：stop() 取消，正常路径，不刷 warn
            log.warn("节点 {d} 处理连接出错：{s}", .{ self.id, @errorName(e) });
        };
    }

    /// 从连接清单里摘掉并关闭；若清单里已经没有（stop 已经统一关过了），则不动
    fn unregisterConn(self: *Node, stream: std.Io.net.Stream) void {
        var found = false;
        self.conn_mutex.lockUncancelable(self.io);
        for (self.conn_streams.items, 0..) |c, i| {
            if (c.socket.handle == stream.socket.handle) {
                _ = self.conn_streams.swapRemove(i);
                found = true;
                break;
            }
        }
        self.conn_mutex.unlock(self.io);
        if (found) stream.close(self.io);
    }

    fn handleConn(self: *Node, stream: std.Io.net.Stream) !void {
        const conn = try self.gpa.create(net.Conn);
        defer self.gpa.destroy(conn);
        conn.init(self.gpa, self.io, stream);

        while (true) {
            const rd0 = nowNs(self.io);
            var frame = (try conn.readFrame()) orelse return; // 对端关闭
            _ = self.prof.read_ns.fetchAdd(nowNs(self.io) - rd0, .monotonic);
            _ = self.prof.read_n.fetchAdd(1, .monotonic);
            defer frame.deinit();

            switch (frame.kind) {
                .raft => try self.onRaftFrame(frame.payload()),
                .client_request => {
                    const reply = try self.onClientCommand(frame.payload());
                    defer self.gpa.free(reply);
                    try conn.writeFrame(.client_reply, reply);
                },
                .ingest => {
                    const reply = try self.onIngestFrame(frame.payload());
                    defer self.gpa.free(reply);
                    try conn.writeFrame(.client_reply, reply);
                },
                .client_reply => {
                    log.warn("节点 {d} 收到意外的 client_reply 帧（忽略 {d} 字节）", .{ self.id, frame.payload().len });
                },
            }
        }
    }

    // ------------------------- 锁内推进（tick / apply / 出箱） -------------------------

    fn tickOnce(self: *Node) !void {
        var out = Outbox{ .gpa = self.gpa };
        defer out.deinit();
        const tk0 = nowNs(self.io);
        {
            const prev = self.tick_last_start_ns;
            self.tick_last_start_ns = tk0;
            if (prev != 0 and tk0 > prev) {
                const gap = tk0 - prev;
                if (gap > self.prof.tick_gap_max_ns.load(.monotonic)) _ = self.prof.tick_gap_max_ns.swap(gap, .monotonic);
            }
            _ = self.prof.tick_n.fetchAdd(1, .monotonic);
        }
        // 锁内 apply 有时间预算（见 apply_budget_ns）：预算用完先放锁（把出箱/心跳发出去），
        // 还有积压就再抢一次锁接着做 —— 一次都不超过 ~2ms，tick/心跳不会再被几百毫秒的 apply 挡住。
        const max_apply_rounds: usize = 16;
        var rounds: usize = 0;
        while (rounds < max_apply_rounds) : (rounds += 1) {
            var more = false;
            {
                self.mutex.lockUncancelable(self.io);
                const tk1 = nowNs(self.io);
                _ = self.prof.tick_lockwait_ns.fetchAdd(tk1 - tk0, .monotonic);
                if (tk1 - tk0 > self.prof.tick_lockwait_max_ns.load(.monotonic)) {
                    _ = self.prof.tick_lockwait_max_ns.swap(tk1 - tk0, .monotonic);
                }
                defer self.mutex.unlock(self.io);
                const now = nowMs(self.io);
                if (rounds == 0) {
                    for (self.groups.items) |g| try g.raft.tick(now);
                }
                try self.processLocked(&out.list);
                more = self.hasPendingApplyLocked();
                const tk1b = nowNs(self.io);
                _ = self.prof.tick_locked_ns.fetchAdd(tk1b - tk1, .monotonic);
                if (tk1b - tk1 > self.prof.tick_locked_max_ns.load(.monotonic)) {
                    _ = self.prof.tick_locked_max_ns.swap(tk1b - tk1, .monotonic);
                }
            }
            const tk2 = nowNs(self.io);
            self.flushOutbox(&out);
            _ = self.prof.tick_send_ns.fetchAdd(nowNs(self.io) - tk2, .monotonic);
            self.apply_cond.broadcast(self.io);
            if (!more) break;
        }
        // 快照/截断：锁内只序列化，落盘在锁外（避免 18MB fsync 卡住写入）
        self.compactOutsideLock() catch |e| {
            log.warn("节点 {d} 快照任务出错：{s}", .{ self.id, @errorName(e) });
        };
    }

    /// 快照 + 日志/WAL 截断（只数据组；只领导者；阈值 max(256, snapshot_index)）。
    /// 分三段：① 锁内判断 + 把状态机序列化到内存；② **锁外**写快照文件（fsync）；
    /// ③ 回锁内截断内存日志 + 重写 WAL。一轮只做一个组。
    fn compactOutsideLock(self: *Node) !void {
        var snap_buf: std.ArrayList(u8) = .empty;
        defer snap_buf.deinit(self.gpa);
        var target: ?*Group = null;
        var snap_idx: Index = 0;
        var snap_term: types.Term = 0;

        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            for (self.groups.items) |g| {
                if (g.app != .data) continue;
                if (g.raft.role != .leader) continue;
                const idx = g.raft.last_applied;
                const snap_i = g.raft.log.snapshot_index;
                if (idx <= snap_i) continue;
                const threshold: Index = @max(@as(Index, self.compact_min_entries), snap_i);
                if (idx - snap_i < threshold) continue;
                // 只有「所有对端都确认到 last_applied」才做：快照 = 当前状态机，正好对应 last_applied
                var min_match: Index = idx;
                for (g.raft.peers, 0..) |p, i| {
                    if (p == self.id) continue;
                    if (g.raft.match_index[i] < min_match) min_match = g.raft.match_index[i];
                }
                if (min_match < idx) continue;
                const term = g.raft.log.termAt(idx) orelse continue;
                g.app.data.writeSnapshot(self.gpa, &snap_buf) catch |e| {
                    log.err("节点 {d} 组 {d} 生成快照失败：{s}", .{ self.id, g.id, @errorName(e) });
                    return;
                };
                snap_idx = idx;
                snap_term = term;
                target = g;
                break;
            }
        }
        const g = target orelse return;

        // 锁外落盘（这里是大小 18MB 级别的写入 + fsync，不能占着节点锁）
        const sv0 = nowNs(self.io);
        g.store_file.saveSnapshot(snap_idx, snap_term, snap_buf.items) catch |e| {
            log.err("节点 {d} 组 {d} 写快照失败（index={d}，{d} 字节）：{s}", .{
                self.id, g.id, snap_idx, snap_buf.items.len, @errorName(e),
            });
            return;
        };
        log.info("节点 {d} 组 {d} 快照落盘：index={d} 字节={d} 落盘={d}ms（锁外）", .{
            self.id, g.id, snap_idx, snap_buf.items.len, (nowNs(self.io) - sv0) / 1_000_000,
        });

        // 回锁内截断日志（期间可能又进了新条目，只截断到 snap_idx）
        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            if (g.raft.last_applied < snap_idx) return;
            g.raft.compactLogTo(snap_idx) catch |e| {
                log.err("节点 {d} 组 {d} 截断日志/WAL 失败：{s}", .{ self.id, g.id, @errorName(e) });
                return;
            };
        }
    }

    /// 锁内：应用所有组已提交条目 → 同步新 vgroup → 收集出箱
    fn processLocked(self: *Node, out: *std.ArrayList(Outbound)) !void {
        for (self.groups.items) |g| {
            const a0 = nowNs(self.io);
            try self.applyGroupLocked(g);
            const a1 = nowNs(self.io);
            if (g.app == .meta) {
                _ = self.prof.apply_meta_ns.fetchAdd(a1 - a0, .monotonic);
            } else {
                _ = self.prof.apply_eng_ns.fetchAdd(a1 - a0, .monotonic);
            }
            try self.drainGroupOutboxLocked(g, out);
            _ = self.prof.outbox_ns.fetchAdd(nowNs(self.io) - a1, .monotonic);
        }
        const r0 = nowNs(self.io);
        try self.reconcileVGroupsLocked();
        _ = self.prof.reconcile_ns.fetchAdd(nowNs(self.io) - r0, .monotonic);
    }

    /// 一次持锁内 apply 的时间预算（纳秒）：**不能**把「已提交但未 apply」的条目一股脑全做完 ——
    /// 实测 strict 场景 tick 线程锁内最长 531ms、b2000 最长 1532ms，期间心跳发不出去 →
    /// follower 静默超选举超时 → 换主（`ERR no_leader` 就是这么来的）。预算用完就释放锁，剩下的下一次接着做。
    const apply_budget_ns: u64 = 2 * std.time.ns_per_ms;

    fn applyGroupLocked(self: *Node, g: *Group) !void {
        const deadline = nowNs(self.io) + apply_budget_ns;
        switch (g.app) {
            .meta => |*m| {
                const Ctx = struct {
                    meta: *Meta,
                    fn cb(ctx: *@This(), e: *const types.Entry) anyerror!void {
                        if (e.kind == .command) try ctx.meta.applyBytes(e.data);
                    }
                };
                var ctx = Ctx{ .meta = m };
                while (try g.raft.applyOne(&ctx, Ctx.cb)) {
                    if (nowNs(self.io) >= deadline) break;
                }
            },
            .data => |*eng| {
                const Ctx = struct {
                    engine: *Engine,
                    fn cb(ctx: *@This(), e: *const types.Entry) anyerror!void {
                        if (e.kind == .command) ctx.engine.applyCommand(e.data) catch |err| {
                            log.err("节点应用数据命令失败：group entry index={d}（{d} 字节）：{s}", .{
                                e.index, e.data.len, @errorName(err),
                            });
                            return err;
                        };
                    }
                };
                var ctx = Ctx{ .engine = eng };
                while (try g.raft.applyOne(&ctx, Ctx.cb)) {
                    if (nowNs(self.io) >= deadline) break;
                }
            },
        }
    }

    /// 还有组「已提交但没 apply」吗（tick 里据此决定要不要再抢一次锁接着做）
    fn hasPendingApplyLocked(self: *Node) bool {
        for (self.groups.items) |g| {
            if (g.raft.hasPendingApply()) return true;
        }
        return false;
    }

    fn drainGroupOutboxLocked(self: *Node, g: *Group, out: *std.ArrayList(Outbound)) !void {
        var taken = g.raft.takeOutbox();
        defer taken.deinit(self.gpa);
        if (taken.items.len == 0) return;
        for (taken.items) |m| {
            try out.append(self.gpa, .{ .group_id = g.id, .msg = m });
        }
    }

    /// 锁内推进一次并检查某组是否已应用到 `idx`（等待提交用）
    /// 已应用就立即返回：不再做一次没必要的全组 processLocked（单节点/已提交的快路径）
    fn pumpOnce(self: *Node, check_group: ?*Group, check_idx: Index) !bool {
        var out = Outbox{ .gpa = self.gpa };
        defer out.deinit();
        var done = false;
        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            if (check_group) |g| done = g.raft.last_applied >= check_idx;
            if (!done) try self.processLocked(&out.list);
        }
        // 即使 out 为空也要 broadcast：processLocked 可能已经推进了 apply，其它在等的线程要醒
        self.flushOutbox(&out);
        self.apply_cond.broadcast(self.io);
        return done;
    }

    // ------------------------- 发送 -------------------------

    fn peerIndex(self: *const Node, id: NodeId) ?usize {
        for (self.peers, 0..) |p, i| {
            if (p.id == id) return i;
        }
        return null;
    }

    /// 把 outbox 交给发送线程（不阻塞当前线程）；所有权转移：消息由发送线程释放
    fn flushOutbox(self: *Node, out: *Outbox) void {
        if (out.list.items.len == 0) return;
        {
            const enq = nowNs(self.io);
            for (out.list.items) |*o| o.enq_ns = enq;
        }
        for (out.list.items) |*o| {
            const pi = self.peerIndex(o.msg.to) orelse {
                log.warn("节点 {d} 丢弃发往未知对端 {d} 的消息（payload={s}）：对端不在 peers 里", .{
                    self.id, o.msg.to, @tagName(o.msg.payload),
                });
                o.msg.deinit(self.gpa);
                continue;
            };
            self.send_mutexes[pi].lockUncancelable(self.io);
            self.send_lists[pi].append(self.gpa, o.*) catch |e| {
                self.send_mutexes[pi].unlock(self.io);
                log.err("节点 {d} 入发送队列失败（内存不足）：对端 {d} payload={s}：{s}", .{
                    self.id, o.msg.to, @tagName(o.msg.payload), @errorName(e),
                });
                o.msg.deinit(self.gpa);
                continue;
            };
            self.send_mutexes[pi].unlock(self.io);
            self.send_conds[pi].signal(self.io);
        }
        // 每条消息的所有权已移交给各对端队列（或在上面的失败/未知对端分支释放）：只释放容器数组
        out.list.deinit(self.gpa);
        out.list = .empty;
    }

    fn sendThread(self: *Node, pi: usize) void {
        while (true) {
            var local: std.ArrayList(Outbound) = .empty;
            {
                self.send_mutexes[pi].lockUncancelable(self.io);
                if (self.send_lists[pi].items.len == 0) {
                    if (!self.running.load(.acquire)) {
                        self.send_mutexes[pi].unlock(self.io);
                        break;
                    }
                    self.send_conds[pi].wait(self.io, &self.send_mutexes[pi]) catch {};
                    if (self.send_lists[pi].items.len == 0) {
                        self.send_mutexes[pi].unlock(self.io);
                        continue;
                    }
                }
                local = self.send_lists[pi];
                self.send_lists[pi] = .empty;
                self.send_mutexes[pi].unlock(self.io);
            }
            defer local.deinit(self.gpa);

            const backoff_until = nowMs(self.io) + peer_down_backoff_ms;
            for (local.items) |*o| {
                defer o.msg.deinit(self.gpa);
                {
                    const w0 = nowNs(self.io);
                    if (o.enq_ns != 0 and w0 > o.enq_ns) {
                        const waited = w0 - o.enq_ns;
                        _ = self.prof.send_queue_ns.fetchAdd(waited, .monotonic);
                        if (waited > self.prof.send_queue_max_ns.load(.monotonic)) {
                            _ = self.prof.send_queue_max_ns.swap(waited, .monotonic);
                        }
                        if (o.msg.payload == .append_entries and o.msg.payload.append_entries.entries.len == 0) {
                            if (waited > self.prof.hb_queue_max_ns.load(.monotonic)) {
                                _ = self.prof.hb_queue_max_ns.swap(waited, .monotonic);
                            }
                        }
                    }
                }
                self.sendOutbound(o) catch |e| {
                    // ★ 退避期内被跳过（PeerDown）**不能再延长退避窗口**：否则每个心跳都把它续 1s，
                    //   对端一旦被判宕机就永远不再重试 —— 节点重启后永远追不上（集成测试 rows=4 超时就是这么来的）。
                    //   只有真的发起连接并失败，才刷新退避窗口。
                    if (e == error.PeerDown) continue;
                    self.peer_down_until[pi].store(backoff_until, .release);
                    log.warn("节点 {d} 发送 Raft 消息失败：group={d} to={d} payload={s} 出错：{s}", .{
                        self.id, o.group_id, o.msg.to, @tagName(o.msg.payload), @errorName(e),
                    });
                };
            }
        }
    }

    /// 对端失败退避窗口（ms）；退避期间不去 connect（避免对端宕机时白白阻塞发送线程）
    const peer_down_backoff_ms: u64 = 1000;
    /// Raft 发送的 connect 超时（ms）与轮询间隔（ms）。
    /// 不能给 `IpAddress.connect` 传 `ConnectOptions.timeout`：Zig 0.17 Windows 的 `netConnectIpWindows`
    /// 没实现 timeout，会直接 panic；改走 `zzig.connect.tcpWithTimeout`（单线程 io 时自动降级阻塞 connect）。
    const rpc_connect_timeout_ms: u32 = 300;
    const rpc_connect_poll_ms: u64 = 5;

    fn sendOutbound(self: *Node, o: *const Outbound) !void {
        const pi = self.peerIndex(o.msg.to) orelse return error.UnknownPeer;
        if (self.peer_down_until[pi].load(.acquire) > nowMs(self.io)) return error.PeerDown;

        const addr_text = self.peerAddr(o.msg.to) orelse return error.UnknownPeer;
        const stream = self.peerStream(pi, addr_text) catch |e| {
            return e;
        };

        var hdr: [4]u8 = undefined;
        std.mem.writeInt(u32, &hdr, o.group_id, .little);
        const buf = &self.send_bufs[pi];
        buf.clearRetainingCapacity();
        const st0 = nowNs(self.io);
        try buf.appendSlice(self.gpa, &hdr);
        try types.encodeMessage(o.msg, buf, self.gpa);
        net.writeFrameOnce(self.io, stream, .raft, buf.items) catch |e| {
            // 写失败（对端重启 / 连接断了）：关掉并置空，下条消息重连
            if (self.peer_streams[pi]) |s| s.close(self.io);
            self.peer_streams[pi] = null;
            return e;
        };
        const spent = nowNs(self.io) - st0;
        _ = self.prof.send_msgs.fetchAdd(1, .monotonic);
        _ = self.prof.send_ns.fetchAdd(spent, .monotonic);
        if (spent > self.prof.send_write_max_ns.load(.monotonic)) {
            _ = self.prof.send_write_max_ns.swap(spent, .monotonic);
        }
        // 发送成功：清掉退避
        self.peer_down_until[pi].store(0, .release);
    }

    /// 取（或懒建）到对端的长连接（仅发送线程访问，不需要锁）
    fn peerStream(self: *Node, pi: usize, addr_text: []const u8) !std.Io.net.Stream {
        if (self.peer_streams[pi]) |s| return s;
        const hp = try zzig.hostport.parse(addr_text);
        const s = try zzig.connect.tcpWithTimeout(
            self.io,
            self.gpa,
            hp.host,
            hp.port,
            rpc_connect_timeout_ms,
            rpc_connect_poll_ms,
        );
        self.peer_streams[pi] = s;
        return s;
    }

    fn peerAddr(self: *const Node, id: NodeId) ?[]const u8 {
        for (self.peers) |p| {
            if (p.id == id) return p.addr;
        }
        return null;
    }

    // ------------------------- Raft 帧 -------------------------

    fn onRaftFrame(self: *Node, payload: []const u8) !void {
        if (payload.len < 4) {
            log.warn("节点 {d} 收到过短的 Raft 帧（{d} 字节，缺组号）", .{ self.id, payload.len });
            return error.BadFrame;
        }
        const group_id = std.mem.readInt(u32, payload[0..4], .little);
        const dc0 = nowNs(self.io);
        var msg = types.decodeMessage(self.gpa, payload[4..]) catch |e| {
            log.warn("节点 {d} 解码组 {d} 的 Raft 帧失败（{d} 字节）：{s}", .{ self.id, group_id, payload.len, @errorName(e) });
            return e;
        };
        defer msg.deinit(self.gpa);
        _ = self.prof.decode_ns.fetchAdd(nowNs(self.io) - dc0, .monotonic);
        _ = self.prof.decode_n.fetchAdd(1, .monotonic);

        var out = Outbox{ .gpa = self.gpa };
        defer out.deinit();
        // ★ strict 模式下 follower 的数据帧：WAL fsync 必须挪到全局节点锁外做。
        //   锁内 fsync 会把同节点的其它组与心跳全卡住（实测 800KB 并发 fsync 每次 17ms）
        //   → 心跳迟到引发选主抖动 → strict 3 副本吞吐从 7M 掉到 0.4M（§22 实测）。
        //   做法：step 时只把记录攒进 WAL pending（wal_sync_deferred），解锁后 fsync，
        //   成功后再 markDurable，**最后才把回包发出去**（回包代表「已落盘」）。
        const is_data_ae = switch (msg.payload) {
            .append_entries => |ae| ae.entries.len > 0,
            else => false,
        };
        var sync_group: ?*Group = null;
        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            const g = self.findGroup(group_id) orelse {
                log.warn("节点 {d} 收到未知组 {d} 的 Raft 消息（from={d}），忽略", .{ self.id, group_id, msg.from });
                return;
            };
            const defer_sync = is_data_ae and self.wal_sync == .strict and g.raft.wal_fsync;
            if (defer_sync) g.raft.wal_sync_deferred = true;
            defer if (defer_sync) {
                g.raft.wal_sync_deferred = false;
            };
            const ts0 = nowNs(self.io);
            try g.raft.step(msg, nowMs(self.io));
            const ts1 = nowNs(self.io);
            try self.processLocked(&out.list);
            const ts2 = nowNs(self.io);
            _ = self.prof.raft_msgs.fetchAdd(1, .monotonic);
            _ = self.prof.step_ns.fetchAdd(ts1 - ts0, .monotonic);
            _ = self.prof.apply_ns.fetchAdd(ts2 - ts1, .monotonic);
            // 按帧类型分开记 step：数据 AppendEntries / 空心跳 / 其它（reply、vote）
            switch (msg.payload) {
                .append_entries => |ae| {
                    if (ae.entries.len > 0) {
                        _ = self.prof.step_data_n.fetchAdd(1, .monotonic);
                        _ = self.prof.step_data_ns.fetchAdd(ts1 - ts0, .monotonic);
                    } else {
                        _ = self.prof.step_hb_n.fetchAdd(1, .monotonic);
                        _ = self.prof.step_hb_ns.fetchAdd(ts1 - ts0, .monotonic);
                    }
                },
                else => {},
            }
            if (defer_sync) {
                // ★ strict follower 组提交：这一步**不做 fsync**，把本帧的 append_entries_reply
                //   从本次 outbox 挪进 g.deferred，由后台线程 walWorkerThread →
                //   strictFollowerSyncOnce 把多帧的 pending 一次 fsync 后一起回包。
                //   以前每帧各自 syncWal：实测平均 101ms/次、心跳最大排队 6.7s（§27 prof）。
                var i: usize = 0;
                while (i < out.list.items.len) {
                    const is_reply = switch (out.list.items[i].msg.payload) {
                        .append_entries_reply => true,
                        else => false,
                    };
                    if (is_reply) {
                        try g.deferred.append(self.gpa, out.list.items[i]);
                        _ = out.list.orderedRemove(i);
                    } else {
                        i += 1;
                    }
                }
                sync_group = g;
            }
        }
        self.flushOutbox(&out);
        self.apply_cond.broadcast(self.io);
        // 第34轮：本帧有回包被推迟到落盘之后 → 立刻叫醒落盘线程
        if (sync_group) |g| {
            if (self.node_wal != null) {
                self.wal_wake_mutex.lockUncancelable(self.io);
                self.wal_wake_cond.broadcast(self.io);
                self.wal_wake_mutex.unlock(self.io);
            } else {
                g.wake_mutex.lockUncancelable(self.io);
                g.wake_cond.broadcast(self.io);
                g.wake_mutex.unlock(self.io);
            }
        }
    }

    // ------------------------- 路由与转发 -------------------------

    /// 表名 → vgroup → 该组 leader（本地 leader 返回 .local，否则 .forward）
    fn routeTable(self: *Node, table: []const u8) Route {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        const meta_g = self.findGroup(meta_group_id) orelse return .no_vgroup;
        const meta = switch (meta_g.app) {
            .meta => |*m| m,
            else => return .no_vgroup,
        };
        const vgs = meta.vgroups.items;
        if (vgs.len == 0) return .no_vgroup;

        const idx = shard.vgroupForTable(table, @intCast(vgs.len));
        const vg = vgs[idx];

        if (self.findGroup(vg.id)) |g| {
            const leader = g.raft.leader_id orelse return .no_leader;
            if (leader == self.id) return .{ .local = g };
            return .{ .forward = leader };
        }
        // 本节点不是该 vgroup 的副本：转发给第一个副本（它会在自己那边继续路由到 leader）
        for (vg.replicas) |r| {
            if (r != self.id) return .{ .forward = r };
        }
        return .no_vgroup;
    }

    /// 第54轮（读写分离 / follower read）：**读命令**的路由。
    /// - `follower_read == .off`：与 routeTable 完全一致（只走 leader）
    /// - `.local` / `.lease`：本节点是该 vgroup 的副本（leader 或 follower）就返回 `.local` 本地读;
    ///   不是副本时与 routeTable 一致（转发给第一个副本）
    fn routeTableRead(self: *Node, table: []const u8) Route {
        if (self.follower_read == .off) return self.routeTable(table);
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);

        const meta_g = self.findGroup(meta_group_id) orelse return .no_vgroup;
        const meta = switch (meta_g.app) {
            .meta => |*m| m,
            else => return .no_vgroup,
        };
        const vgs = meta.vgroups.items;
        if (vgs.len == 0) return .no_vgroup;

        const idx = shard.vgroupForTable(table, @intCast(vgs.len));
        const vg = vgs[idx];

        // 本节点是本组副本 → 本地读（是 leader 还是 follower 由 responder 自己看）
        if (self.findGroup(vg.id)) |g| return .{ .local = g };
        for (vg.replicas) |r| {
            if (r != self.id) return .{ .forward = r };
        }
        return .no_vgroup;
    }

    /// 第54轮：读在 follower 本地完成时，在回包首行末尾附 ` served=follower`（便于运维/测试验证读写分离生效）
    fn readServedMark(self: *Node, g: *Group) []const u8 {
        _ = self;
        return if (g.raft.role != .leader) " served=follower" else "";
    }

    /// 第54轮：取某组的 leader id（锁内读）
    fn groupLeaderId(self: *Node, g: *Group) ?NodeId {
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        return g.raft.leader_id;
    }

    /// 第54轮（follower read / lease 模式）：本地读之前先向 leader 取 read index，并等本地 apply 追平。
    /// 返回 true = 可以本地读（读到的是 leader 已提交的状态）；false = 调用方回退（转发 leader）。
    /// - 本节点是 leader → 直接 true；模式不是 lease → 直接 true（local/off 不做这一步）
    /// - 取不到 read index（leader 不可达 / 不是 leader）→ false
    /// - 本地 apply 追平超时（300ms）→ false
    fn followerLeaseReady(self: *Node, g: *Group) bool {
        if (self.follower_read != .lease) return true;
        var leader_id: NodeId = 0;
        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            if (g.raft.role == .leader) return true;
            leader_id = g.raft.leader_id orelse return false;
        }
        const addr = self.peerAddr(leader_id) orelse {
            log.warn("节点 {d} follower read（lease）：组 {d} 的 leader {d} 不在 --peers 里 → 回退转发", .{ self.id, g.id, leader_id });
            return false;
        };
        const cmd = std.fmt.allocPrint(self.gpa, "READ_INDEX {d}", .{g.id}) catch return false;
        defer self.gpa.free(cmd);
        const reply = clientCall(self.gpa, self.io, addr, cmd) catch |e| {
            log.warn("节点 {d} follower read（lease）：向 leader {d}（{s}）取 read index 失败（组 {d}）→ 回退转发：{s}", .{ self.id, leader_id, addr, g.id, @errorName(e) });
            return false;
        };
        defer self.gpa.free(reply);
        if (!std.mem.startsWith(u8, reply, "OK ")) {
            log.warn("节点 {d} follower read（lease）：leader {d} 拒绝 READ_INDEX（组 {d}）：{s} → 回退转发", .{ self.id, leader_id, g.id, reply });
            return false;
        }
        const want: Index = blk: {
            const t = replyField(reply, "commit=") orelse break :blk 0;
            break :blk std.fmt.parseInt(Index, t, 10) catch 0;
        };
        if (want == 0) return true;
        // 等本地 apply 追平（最多 300ms；每 20ms 醒一次，apply 完成会 broadcast apply_cond）
        const deadline = nowNs(self.io) + 300 * std.time.ns_per_ms;
        while (true) {
            self.mutex.lockUncancelable(self.io);
            const applied = g.raft.last_applied;
            if (applied >= want) {
                self.mutex.unlock(self.io);
                return true;
            }
            const now = nowNs(self.io);
            if (now >= deadline) {
                self.mutex.unlock(self.io);
                log.warn("节点 {d} follower read（lease）：组 {d} 本地 applied={d} 未追平 leader commit={d}（300ms 超时）→ 回退转发", .{ self.id, g.id, applied, want });
                return false;
            }
            const wait_ms: u64 = @min(@as(u64, 20), (deadline - now) / std.time.ns_per_ms);
            self.apply_cond.waitTimeout(self.io, &self.mutex, .{ .duration = .{
                .raw = .{ .nanoseconds = @as(i96, @intCast(@max(@as(u64, 1), wait_ms))) * std.time.ns_per_ms },
                .clock = .awake,
            } }) catch {};
            self.mutex.unlock(self.io);
        }
    }

    fn forwardToNode(self: *Node, node_id: NodeId, line: []const u8) ![]u8 {
        const addr = self.peerAddr(node_id) orelse {
            log.warn("节点 {d} 转发失败：找不到节点 {d} 的地址（不在 --peers 中）", .{ self.id, node_id });
            return std.fmt.allocPrint(self.gpa, "ERR unknown_peer id={d}", .{node_id});
        };
        return clientCall(self.gpa, self.io, addr, line) catch |e| {
            log.warn("节点 {d} 转发给节点 {d}（{s}）失败：{s}", .{ self.id, node_id, addr, @errorName(e) });
            return std.fmt.allocPrint(self.gpa, "ERR forward_failed to={d} err={s}", .{ node_id, @errorName(e) });
        };
    }

    fn proposeAndWait(self: *Node, g: *Group, bytes: []const u8, timeout_ms: u64) ![]u8 {
        var out = Outbox{ .gpa = self.gpa };
        defer out.deinit();
        const t0 = nowNs(self.io);

        var idx: Index = 0;
        var my_term: types.Term = 0;
        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            // 只写 WAL 不 fsync：fsync 放到 ensureDurable 里做（多个并发写入合并成一次）
            idx = g.raft.proposeNoSync(bytes) catch |e| {
                return std.fmt.allocPrint(self.gpa, "ERR propose 失败：{s}", .{@errorName(e)});
            };
            my_term = g.raft.term;
            // 第37轮：window 模式原来要在解锁后再 markDurableNow（再抢一次锁 + 再跑一次 processLocked
            //   + 一次空 flushOutbox）—— 直接在本次锁内把 durable_index 推上去。
            if (self.wal_sync != .strict) {
                g.raft.markDurable(g.raft.log.lastIndex()) catch |e| {
                    return std.fmt.allocPrint(self.gpa, "ERR 标记落盘失败：{s}", .{@errorName(e)});
                };
            }
            try self.processLocked(&out.list);
        }
        const t1 = nowNs(self.io);
        self.flushOutbox(&out);
        self.apply_cond.broadcast(self.io);
        const t2 = nowNs(self.io);

        // 组提交：一次 fsync 覆盖所有已写入 WAL 的条目（含同时进行的其他写入）
        if (self.wal_sync == .strict) {
            self.ensureDurable(g, idx) catch |e| {
                return std.fmt.allocPrint(self.gpa, "ERR WAL 落盘失败：{s}", .{@errorName(e)});
            };
        }
        // window 模式的 markDurable 已在第一次加锁内做完（第37轮）
        const t3 = nowNs(self.io);

        const deadline = nowMs(self.io) + timeout_ms;
        while (true) {
            if (try self.pumpOnce(g, idx)) break;
            // 第72轮：节点正在停止（tick 线程已 join，没人再推进提交）→ 立刻返回，别干等 timeout（最长 30s）
            if (!self.running.load(.acquire))
                return std.fmt.allocPrint(self.gpa, "ERR shutting_down 节点 {d} 正在停止，提案未等待提交：group={d} index={d}", .{ self.id, g.id, idx });
            const now = nowMs(self.io);
            if (now >= deadline) {
                return std.fmt.allocPrint(self.gpa, "ERR timeout 等待提交超时：group={d} index={d}", .{ g.id, idx });
            }
            // 等「有新进展」（其他线程 apply 后 broadcast），而不是 sleep 轮询
            self.mutex.lockUncancelable(self.io);
            if (g.raft.last_applied < idx) {
                // ★ 提案已经不可能提交时**立刻返回**，不要干等 30s：
                //   ① 本节点不再是 leader（选主抖动把任期抬走了）；② 该索引已被新 leader 的条目覆盖。
                //   实测（§26）：strict 场景偶发 `ERR timeout 等待提交超时：group=3 index=7`，
                //   sxbench 侧只有 `no_leader` 会重试 → 现在改成快速回 `ERR no_leader …`
                //   （客户端（sxbench）收到 no_leader 会重放同一批，符合 Raft 客户端的常规做法）。
                const idx_term: types.Term = g.raft.log.termAt(idx) orelse 0;
                if (g.raft.role != .leader or idx_term != my_term) {
                    const role_name = g.raft.role.name();
                    const cur_term = g.raft.term;
                    const leader = g.raft.leader_id orelse 0;
                    const gid = g.id;
                    self.mutex.unlock(self.io);
                    log.warn("节点 {d} 组 {d} 提案 {d}（term={d}）在等提交时失去领导权：现 role={s} term={d} leader={d} 该索引当前 term={d} → 立即回 no_leader（不让客户端干等 {d}ms）", .{
                        self.id, gid, idx, my_term, role_name, cur_term, leader, idx_term, timeout_ms,
                    });
                    return std.fmt.allocPrint(self.gpa, "ERR no_leader 等提交时失去领导权：group={d} index={d}（原 term={d}，现 term={d}，leader={d}）", .{
                        gid, idx, my_term, cur_term, leader,
                    });
                }
                const wait_ms = @min(deadline - now, 200);
                self.apply_cond.waitTimeout(self.io, &self.mutex, .{ .duration = .{
                    .raw = .{ .nanoseconds = @as(i96, @intCast(wait_ms)) * std.time.ns_per_ms },
                    .clock = .awake,
                } }) catch {};
            }
            self.mutex.unlock(self.io);
        }

        self.mutex.lockUncancelable(self.io);
        const applied = g.raft.last_applied;
        self.mutex.unlock(self.io);
        // 分段计时累计（诊断用；原子加，热路径只多 5 次原子操作）
        const t4 = nowNs(self.io);
        _ = self.prof.batches.fetchAdd(1, .monotonic);
        _ = self.prof.lock_ns.fetchAdd(t1 - t0, .monotonic);
        _ = self.prof.flush_ns.fetchAdd(t2 - t1, .monotonic);
        _ = self.prof.durable_ns.fetchAdd(t3 - t2, .monotonic);
        _ = self.prof.wait_ns.fetchAdd(t4 - t3, .monotonic);
        _ = self.prof.total_ns.fetchAdd(t4 - t0, .monotonic);
        return std.fmt.allocPrint(self.gpa, "OK group={d} index={d} applied={d}", .{ g.id, idx, applied });
    }

    /// 组提交：把「已写入 WAL」的条目一次性 fsync。
    /// 并发的多个 propose 共用一次 fsync：拿到 `sync_mutex` 的线程把当前已写进 WAL 的最大索引用一次
    /// `syncWal` 刷盘，然后把 `durable_index` 推到那里，其它线程醒来发现已覆盖就直接返回。
    fn ensureDurable(self: *Node, g: *Group, idx: Index) !void {
        // 第39轮：共享 WAL → 节点级组提交（一次 fsync 覆盖本节点所有组）
        if (self.node_wal != null) {
            self.wal_sync_mutex.lockUncancelable(self.io);
            defer self.wal_sync_mutex.unlock(self.io);
            {
                self.mutex.lockUncancelable(self.io);
                const done = g.raft.durable_index >= idx;
                self.mutex.unlock(self.io);
                if (done) return; // 前面的持锁者那次 fsync 已顺带覆盖了我的条目
            }
            try self.sharedWalSyncLocked();
            return;
        }
        g.sync_mutex.lockUncancelable(self.io);
        defer g.sync_mutex.unlock(self.io);

        var upto: Index = 0;
        {
            self.mutex.lockUncancelable(self.io);
            if (g.raft.durable_index >= idx) {
                self.mutex.unlock(self.io);
                return; // 前一个持锁者已经顺带把我的条目也 fsync 了
            }
            upto = g.raft.log.lastIndex(); // 已写进 WAL 的最大索引（含其它线程刚写的）
            self.mutex.unlock(self.io);
        }
        try g.store_file.syncWal();

        var out = Outbox{ .gpa = self.gpa };
        defer out.deinit();
        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            try g.raft.markDurable(upto);
            try self.processLocked(&out.list);
        }
        self.flushOutbox(&out);
        self.apply_cond.broadcast(self.io);
    }

    /// 时间窗模式：不等 fsync，直接把日志当作已落盘（推进 durable_index 让提交能前进）
    fn markDurableNow(self: *Node, g: *Group) !void {
        var out = Outbox{ .gpa = self.gpa };
        defer out.deinit();
        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            try g.raft.markDurable(g.raft.log.lastIndex());
            try self.processLocked(&out.list);
        }
        self.flushOutbox(&out);
        self.apply_cond.broadcast(self.io);
    }

    /// 第39轮 · 共享 WAL 的节点级落盘（调用方必须已持有 `wal_sync_mutex`）：
    /// ① 锁内取各组「已写进 WAL 的最大索引」；② 锁外**一次 fsync 覆盖所有组**；
    /// ③ 回锁内推进各组 durable_index、放行已落盘的 follower 回包、apply。
    /// pending 空且偏移已被 fsync 覆盖时跳过 fsync（并发的其它线程刚刷过）。
    fn sharedWalSyncLocked(self: *Node) !void {
        const host = self.node_wal orelse return;
        self.sync_uptos.clearRetainingCapacity();
        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            for (self.groups.items) |gg| {
                try self.sync_uptos.append(self.gpa, gg.raft.log.lastIndex());
            }
        }
        // pending 空且偏移已被 fsync 覆盖 → 别的线程刚刷过，这次不必再 fsync
        if (!host.isFullySynced()) {
            const fs0 = nowNs(self.io);
            host.syncWal() catch |e| {
                log.err("节点 {d} 共享 WAL 落盘失败（{s} offset={d}，本轮不回包）：{s}", .{
                    self.id, host.wal_path, host.wal_offset, @errorName(e),
                });
                return e;
            };
            _ = self.prof.fsync_n.fetchAdd(1, .monotonic);
            _ = self.prof.fsync_ns.fetchAdd(nowNs(self.io) - fs0, .monotonic);
        }

        var out = Outbox{ .gpa = self.gpa };
        defer out.deinit();
        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            for (self.groups.items, 0..) |gg, i| {
                const upto = self.sync_uptos.items[i];
                if (upto > gg.raft.durable_index) {
                    gg.raft.markDurable(upto) catch |e| {
                        log.err("节点 {d} 组 {d} 标记落盘失败（upto={d}）：{s}", .{ self.id, gg.id, upto, @errorName(e) });
                    };
                }
                if (gg.deferred.items.len == 0) continue;
                // 只放「已确认落盘」的回包：match_index > upto 的留在队列里等下一轮
                var k: usize = 0;
                while (k < gg.deferred.items.len) {
                    var o = gg.deferred.items[k];
                    const need: Index = switch (o.msg.payload) {
                        .append_entries_reply => |r| r.match_index,
                        else => 0,
                    };
                    if (need <= upto) {
                        out.list.append(self.gpa, o) catch {
                            o.msg.deinit(self.gpa);
                            _ = gg.deferred.orderedRemove(k);
                            return error.OutOfMemory;
                        };
                        _ = gg.deferred.orderedRemove(k);
                    } else {
                        k += 1;
                    }
                }
            }
            self.processLocked(&out.list) catch |e| {
                log.err("节点 {d} 共享 WAL 落盘后 apply 出错：{s}", .{ self.id, @errorName(e) });
            };
        }
        self.flushOutbox(&out);
        self.apply_cond.broadcast(self.io);
    }

    /// 第46轮（自动 TTL / 保留期）：leader 周期把过期数据提议删掉。
    /// 巡检在**独立线程**里跑（不占 tick 线程）；只对「最早点已过期」的表提议（避免空转写日志）。
    fn ttlThread(self: *Node) void {
        while (self.running.load(.acquire)) {
            std.Io.sleep(self.io, .{ .nanoseconds = self.ttl_check_ms * std.time.ns_per_ms }, .awake) catch {};
            if (!self.running.load(.acquire)) break;
            self.autoTtlPass();
        }
    }

    const TtlJob = struct { g: *Group, table: []u8 };

    fn autoTtlPass(self: *Node) void {
        if (self.ttl_ms == 0) return;
        const now_ms: i64 = @intCast(nowMs(self.io));
        var cutoff: i64 = now_ms - @as(i64, @intCast(self.ttl_ms));
        // 第48轮：开了分区对齐就只删整分区（cutoff 向下对齐到分区起点）
        if (self.ttl_partition_ms > 0) {
            cutoff = engine_mod.Engine.alignPartitionCutoff(@intCast(self.ttl_partition_ms), cutoff);
        }

        // 锁内只收集候选（表名复制一份），提案在锁外（proposeAndWait 自己加锁）
        var todo: std.ArrayList(TtlJob) = .empty;
        defer {
            for (todo.items) |j| self.gpa.free(j.table);
            todo.deinit(self.gpa);
        }
        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            for (self.groups.items) |g| {
                if (g.app != .data) continue;
                if (g.raft.role != .leader) continue;
                const eng = &g.app.data;
                for (eng.order.items) |t| {
                    const min_ts = t.minTs() orelse continue;
                    if (min_ts >= cutoff) continue;
                    const owned = self.gpa.dupe(u8, t.name) catch |e| {
                        log.warn("节点 {d} 自动 TTL：复制表名 {s} 失败：{s}", .{ self.id, t.name, @errorName(e) });
                        continue;
                    };
                    todo.append(self.gpa, .{ .g = g, .table = owned }) catch |e| {
                        self.gpa.free(owned);
                        log.warn("节点 {d} 自动 TTL：登记表 {s} 失败：{s}", .{ self.id, t.name, @errorName(e) });
                    };
                }
            }
        }
        for (todo.items) |j| {
            var buf: std.ArrayList(u8) = .empty;
            defer buf.deinit(self.gpa);
            engine_mod.encodeDropBefore(self.gpa, &buf, j.table, cutoff) catch |e| {
                log.warn("节点 {d} 自动 TTL：编码命令失败表 {s}：{s}", .{ self.id, j.table, @errorName(e) });
                continue;
            };
            const reply = self.proposeAndWait(j.g, buf.items, 5000) catch |e| {
                log.warn("节点 {d} 自动 TTL：提议失败表 {s}（cutoff={d}）：{s}", .{ self.id, j.table, cutoff, @errorName(e) });
                continue;
            };
            defer self.gpa.free(reply);
            if (std.mem.startsWith(u8, reply, "OK")) {
                log.info("节点 {d} 自动 TTL：表 {s} 已提议 drop_before {d}", .{ self.id, j.table, cutoff });
            } else {
                log.warn("节点 {d} 自动 TTL：表 {s} 提议未成功（cutoff={d}）：{s}", .{ self.id, j.table, cutoff, reply });
            }
        }
    }

    /// 第50轮（自动 SST 落盘）：内存点数超过 `sst_flush_rows` 的表，把最旧的整块落成段文件。
    /// 段是**本节点**的存放方式（逻辑数据未变、不进 Raft），所以 leader 和 follower 都做——
    /// 两者内存都会涨，都得控。
    fn sstThread(self: *Node) void {
        while (self.running.load(.acquire)) {
            std.Io.sleep(self.io, .{ .nanoseconds = self.sst_check_ms * std.time.ns_per_ms }, .awake) catch {};
            if (!self.running.load(.acquire)) break;
            self.autoSstPass();
        }
    }

    const SstJob = struct { gid: u32, table: []u8 };

    /// 一次巡检：锁内只登记候选表名（数据操作在 autoSstOne 里分段做），不在锁内写盘
    fn autoSstPass(self: *Node) void {
        if (self.sst_flush_rows == 0) return;
        const limit: usize = std.math.cast(usize, self.sst_flush_rows) orelse std.math.maxInt(usize);
        var jobs: std.ArrayList(SstJob) = .empty;
        defer {
            for (jobs.items) |j| self.gpa.free(j.table);
            jobs.deinit(self.gpa);
        }
        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            for (self.groups.items) |g| {
                if (g.app != .data) continue;
                const eng = &g.app.data;
                for (eng.order.items) |t| {
                    if (t.rowCount() <= limit) continue;
                    const owned = self.gpa.dupe(u8, t.name) catch |e| {
                        log.warn("节点 {d} 自动 SST：复制表名 {s} 失败：{s}", .{ self.id, t.name, @errorName(e) });
                        continue;
                    };
                    jobs.append(self.gpa, .{ .gid = g.id, .table = owned }) catch |e| {
                        self.gpa.free(owned);
                        log.warn("节点 {d} 自动 SST：登记表 {s}（组 {d}）失败：{s}", .{ self.id, t.name, g.id, @errorName(e) });
                    };
                }
            }
        }
        for (jobs.items) |j| self.autoSstOne(j.gid, j.table);
    }

    /// 一轮自动落盘（一张表）：锁内 prepare（挑块+编码）→ **锁外写盘 fsync** → 锁内 commit（gen 校验+摘块）。
    /// 写盘在锁外：一次 fsync 可能几十毫秒，在节点锁里做会卡住心跳导致换主（§20 的教训）。
    fn autoSstOne(self: *Node, gid: u32, table: []const u8) void {
        // 单轮最多落 1024 块（≈52 万点）：锁内编码不至于太久，落不完下轮继续
        const max_blocks_per_pass: usize = 1024;
        var prep: engine_mod.PreparedSegment = .{};
        defer prep.deinit(self.gpa);
        var dir: ?[]u8 = null;
        defer if (dir) |d| self.gpa.free(d);
        var seg_seq: u64 = 0;
        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            const g = self.findGroup(gid) orelse return;
            if (g.app != .data) return;
            const eng = &g.app.data;
            const sst_dir = eng.sst_dir orelse {
                log.warn("节点 {d} 自动 SST：组 {d} 未启用段目录，跳过表 {s}", .{ self.id, gid, table });
                return;
            };
            const p = eng.prepareSegmentKeepLast(table, self.sst_keep_blocks, max_blocks_per_pass) catch |e| {
                log.warn("节点 {d} 自动 SST：表 {s}（组 {d}）准备段失败：{s}", .{ self.id, table, gid, @errorName(e) });
                return;
            };
            if (p == null) return;
            prep = p.?;
            if (prep.blocks == 0) return;
            dir = self.gpa.dupe(u8, sst_dir) catch |e| {
                log.warn("节点 {d} 自动 SST：表 {s}（组 {d}）复制段目录失败：{s}", .{ self.id, table, gid, @errorName(e) });
                return;
            };
            seg_seq = eng.nextSegSeq();
        }
        // 锁外：建目录 + 写段文件 + fsync
        const path = engine_mod.Engine.writeSegmentFile(self.gpa, self.io, dir.?, table, seg_seq, &prep) catch |e| {
            log.warn("节点 {d} 自动 SST：表 {s}（组 {d}）段文件写入失败（{d} 块 / {d} 点，内存未动）：{s}", .{
                self.id, table, gid, prep.blocks, prep.points, @errorName(e),
            });
            return;
        };
        // 回锁内：登记段 + 摘块（commitSegment 无论成败都接管 path 的所有权）
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const g = self.findGroup(gid) orelse {
            log.warn("节点 {d} 自动 SST：组 {d} 在写盘期间消失，丢弃段文件 {s}", .{ self.id, gid, path });
            zzig.fsio.deleteFile(self.io, path) catch {};
            self.gpa.free(path);
            return;
        };
        if (g.app != .data) {
            zzig.fsio.deleteFile(self.io, path) catch {};
            self.gpa.free(path);
            return;
        }
        _ = g.app.data.commitSegment(table, &prep, path);
    }

    // ------------------------- 客户端命令 -------------------------

    fn onClientCommand(self: *Node, payload: []const u8) ![]u8 {
        const line = std.mem.trim(u8, payload, " \t\r\n");
        var it = std.mem.tokenizeAny(u8, line, " \t");
        const cmd = it.next() orelse return std.fmt.allocPrint(self.gpa, "ERR empty command", .{});

        // 数据命令（路由 + 转发）
        if (std.ascii.eqlIgnoreCase(cmd, "INSERT")) return self.handleInsert(line);
        if (std.ascii.eqlIgnoreCase(cmd, "CREATE")) {
            // 第57轮（超级表）：CREATE STABLE → 超级表；CREATE TABLE → 普通多列表
            const second = it.next() orelse "";
            if (std.ascii.eqlIgnoreCase(second, "stable")) return self.handleSqlCreateStable(line);
            return self.handleSqlCreateTable(line);
        }
        if (std.ascii.eqlIgnoreCase(cmd, "BATCH")) return self.handleBatch(line);
        if (std.ascii.eqlIgnoreCase(cmd, "SELECT")) return self.handleSqlSelect(line);
        if (std.ascii.eqlIgnoreCase(cmd, "AGG")) return self.handleAgg(line);
        if (std.ascii.eqlIgnoreCase(cmd, "QUERY")) return self.handleQuery(line);
        if (std.ascii.eqlIgnoreCase(cmd, "SHOW_TABLES")) return self.handleShowTables(line);
        if (std.ascii.eqlIgnoreCase(cmd, "DROP_BEFORE")) return self.handleDropBefore(line);
        if (std.ascii.eqlIgnoreCase(cmd, "DROP_TABLE")) return self.handleDropTable(line);
        if (std.ascii.eqlIgnoreCase(cmd, "SHOW_PARTITIONS")) return self.handleShowPartitions(line);
        if (std.ascii.eqlIgnoreCase(cmd, "DROP_PART_BEFORE")) return self.handleDropPartBefore(line);
        if (std.ascii.eqlIgnoreCase(cmd, "FLUSH_SST")) return self.handleFlushSst(line);
        if (std.ascii.eqlIgnoreCase(cmd, "READ_INDEX")) return self.handleReadIndex(line);

        var aw: std.Io.Writer.Allocating = .init(self.gpa);
        errdefer aw.deinit();

        if (std.ascii.eqlIgnoreCase(cmd, "PING")) {
            try aw.writer.writeAll("PONG");
        } else if (std.ascii.eqlIgnoreCase(cmd, "STATUS")) {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            const meta_g = self.findGroup(meta_group_id);
            var role: []const u8 = "?";
            var term: u64 = 0;
            var commit: u64 = 0;
            var applied: u64 = 0;
            var leader: NodeId = 0;
            if (meta_g) |g| {
                role = g.raft.role.name();
                term = g.raft.term;
                commit = g.raft.commit_index;
                applied = g.raft.last_applied;
                leader = g.raft.leader_id orelse 0;
            }
            var nodes: usize = 0;
            var vgroups: usize = 0;
            if (meta_g) |g| {
                if (g.app == .meta) {
                    nodes = g.app.meta.nodes.items.len;
                    vgroups = g.app.meta.vgroups.items.len;
                }
            }
            try aw.writer.print(
                "OK id={d} listen={s} role={s} term={d} commit={d} applied={d} leader={d} nodes={d} vgroups={d} groups={d}",
                .{ self.id, self.listen, role, term, commit, applied, leader, nodes, vgroups, self.groups.items.len },
            );
        } else if (std.ascii.eqlIgnoreCase(cmd, "GROUPS")) {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            try aw.writer.print("OK {d}", .{self.groups.items.len});
            for (self.groups.items) |g| {
                try aw.writer.print("\ngroup={d} kind={s} role={s} term={d} commit={d} applied={d} leader={d} members=", .{
                    g.id,
                    if (g.app == .meta) "meta" else "data",
                    g.raft.role.name(),
                    g.raft.term,
                    g.raft.commit_index,
                    g.raft.last_applied,
                    g.raft.leader_id orelse 0,
                });
                for (g.raft.peers, 0..) |p, i| {
                    if (i > 0) try aw.writer.writeAll(",");
                    try aw.writer.print("{d}", .{p});
                }
            }
        } else if (std.ascii.eqlIgnoreCase(cmd, "SHOW_NODES") or std.ascii.eqlIgnoreCase(cmd, "SHOW_VGROUPS")) {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            const meta_g = self.findGroup(meta_group_id) orelse {
                try aw.writer.writeAll("ERR 元数据组未就绪");
                return aw.toOwnedSlice();
            };
            const meta = switch (meta_g.app) {
                .meta => |*m| m,
                else => {
                    try aw.writer.writeAll("ERR 元数据组状态机异常");
                    return aw.toOwnedSlice();
                },
            };
            if (std.ascii.eqlIgnoreCase(cmd, "SHOW_NODES")) {
                try aw.writer.print("OK {d}", .{meta.nodes.items.len});
                for (meta.nodes.items) |n| {
                    try aw.writer.print("\nid={d} addr={s} status={s}", .{ n.id, n.addr, @tagName(n.status) });
                }
            } else {
                try aw.writer.print("OK {d}", .{meta.vgroups.items.len});
                for (meta.vgroups.items) |v| {
                    try aw.writer.print("\nid={d} replicas=", .{v.id});
                    for (v.replicas, 0..) |r, i| {
                        if (i > 0) try aw.writer.writeAll(",");
                        try aw.writer.print("{d}", .{r});
                    }
                }
            }
        } else if (std.ascii.eqlIgnoreCase(cmd, "ADD_NODE")) {
            const id_text = it.next() orelse return self.replyUsage(&aw, "ADD_NODE <id> <addr>");
            const addr_text = it.next() orelse return self.replyUsage(&aw, "ADD_NODE <id> <addr>");
            const id = std.fmt.parseInt(u32, id_text, 10) catch |e| {
                try aw.writer.print("ERR 解析节点 id 失败：{s}（{s}）", .{ id_text, @errorName(e) });
                return aw.toOwnedSlice();
            };
            try self.proposeMetaCommand(&aw, .{ .add_node = .{ .id = id, .addr = addr_text } });
        } else if (std.ascii.eqlIgnoreCase(cmd, "SET_NODE_STATUS")) {
            const id_text = it.next() orelse return self.replyUsage(&aw, "SET_NODE_STATUS <id> <active|offline>");
            const st_text = it.next() orelse return self.replyUsage(&aw, "SET_NODE_STATUS <id> <active|offline>");
            const id = std.fmt.parseInt(u32, id_text, 10) catch |e| {
                try aw.writer.print("ERR 解析节点 id 失败：{s}（{s}）", .{ id_text, @errorName(e) });
                return aw.toOwnedSlice();
            };
            const offline = if (std.ascii.eqlIgnoreCase(st_text, "offline"))
                true
            else if (std.ascii.eqlIgnoreCase(st_text, "active"))
                false
            else {
                try aw.writer.print("ERR 节点状态只能是 active 或 offline，收到 {s}", .{st_text});
                return aw.toOwnedSlice();
            };
            try self.proposeMetaCommand(&aw, .{ .set_node_status = .{ .id = id, .offline = offline } });
        } else if (std.ascii.eqlIgnoreCase(cmd, "CREATE_VGROUP")) {
            const id_text = it.next() orelse return self.replyUsage(&aw, "CREATE_VGROUP <id> <r1,r2,...>");
            const reps_text = it.next() orelse return self.replyUsage(&aw, "CREATE_VGROUP <id> <r1,r2,...>");
            const id = std.fmt.parseInt(u32, id_text, 10) catch |e| {
                try aw.writer.print("ERR 解析 vgroup id 失败：{s}（{s}）", .{ id_text, @errorName(e) });
                return aw.toOwnedSlice();
            };
            var replicas: std.ArrayList(u32) = .empty;
            defer replicas.deinit(self.gpa);
            var rit = std.mem.tokenizeScalar(u8, reps_text, ',');
            while (rit.next()) |part| {
                const r = std.fmt.parseInt(u32, part, 10) catch |e| {
                    try aw.writer.print("ERR 解析副本节点 {s} 失败：{s}", .{ part, @errorName(e) });
                    return aw.toOwnedSlice();
                };
                try replicas.append(self.gpa, r);
            }
            if (replicas.items.len == 0) {
                try aw.writer.writeAll("ERR CREATE_VGROUP 至少要一个副本节点");
                return aw.toOwnedSlice();
            }
            try self.proposeMetaCommand(&aw, .{ .create_vgroup = .{ .id = id, .replicas = replicas.items } });
        } else {
            try aw.writer.print(
                "ERR 未知命令 {s}（可用：PING / STATUS / GROUPS / SHOW_NODES / SHOW_VGROUPS / ADD_NODE / SET_NODE_STATUS / CREATE_VGROUP / INSERT / AGG / QUERY / SHOW_TABLES / DROP_BEFORE / DROP_TABLE / SHOW_PARTITIONS / DROP_PART_BEFORE / FLUSH_SST / SELECT / CREATE TABLE t (c1, c2, ...) ）",
                .{cmd},
            );
        }

        return aw.toOwnedSlice();
    }

    fn replyUsage(self: *Node, aw: *std.Io.Writer.Allocating, usage: []const u8) ![]u8 {
        _ = self;
        try aw.writer.print("ERR 参数不足，用法：{s}", .{usage});
        return aw.toOwnedSlice();
    }

    /// 元数据组（group 0）上提议一条命令；非 leader 返回带 leader 提示的错误
    fn proposeMetaCommand(self: *Node, aw: *std.Io.Writer.Allocating, cmd: meta_mod.Command) !void {
        var bytes: std.ArrayList(u8) = .empty;
        defer bytes.deinit(self.gpa);
        try cmd.encode(self.gpa, &bytes);

        const meta_g = self.findGroup(meta_group_id) orelse {
            try aw.writer.writeAll("ERR 元数据组未就绪");
            return;
        };

        var out = Outbox{ .gpa = self.gpa };
        defer out.deinit();

        var proposed_index: ?Index = null;
        var leader_hint: NodeId = 0;
        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            if (meta_g.raft.proposeNoSync(bytes.items)) |idx| {
                proposed_index = idx;
                try self.processLocked(&out.list);
            } else |e| switch (e) {
                error.NotLeader => leader_hint = meta_g.raft.leader_id orelse 0,
                else => return e,
            }
        }

        if (proposed_index) |idx| {
            self.ensureDurable(meta_g, idx) catch |e| {
                try aw.writer.print("ERR WAL 落盘失败：{s}", .{@errorName(e)});
                return;
            };
            try aw.writer.print("OK proposed index={d}（leader 提交后生效，可用 STATUS / GROUPS 观察 applied）", .{idx});
        } else {
            try aw.writer.print("ERR not_leader leader={d}", .{leader_hint});
        }

        self.flushOutbox(&out);
        self.apply_cond.broadcast(self.io);
    }

    // ------------------------- 数据命令实现 -------------------------

    /// 第53轮（SQL 子集）：`INSERT INTO <table> VALUES (<ts>, <value>)` —— 解析后复用 INSERT 的编码/路由
    /// 第56轮（多列）：多值时编成列主序宽帧（`op_insert_wide`）
    fn handleSqlInsert(self: *Node, line: []const u8) anyerror![]u8 {
        var stmt = switch (sql_mod.parseInsert(self.gpa, line) catch |e| {
            return std.fmt.allocPrint(self.gpa, "ERR SQL 解析失败（内存不足）：{s}", .{@errorName(e)});
        }) {
            .ok => |s| s,
            .fail => |msg| {
                defer self.gpa.free(msg);
                return std.fmt.allocPrint(self.gpa, "ERR SQL 解析失败：{s}", .{msg});
            },
        };
        defer stmt.deinit(self.gpa);
        // 第57轮（超级表）：带 TAGS 子句 → 写子表（ob_insert_child，子表不存在自动建）
        if (stmt.tag_values) |tags| {
            const table = stmt.table;
            switch (self.routeTable(table)) {
                .forward => |node_id| return self.forwardToNode(node_id, line),
                .no_vgroup => return std.fmt.allocPrint(self.gpa, "ERR no_vgroup table={s}（还没有 vgroup，先 CREATE_VGROUP）", .{table}),
                .no_leader => return std.fmt.allocPrint(self.gpa, "ERR no_leader table={s}（vgroup leader 尚未选出，稍后重试）", .{table}),
                .local => |g| {
                    var bytes: std.ArrayList(u8) = .empty;
                    defer bytes.deinit(self.gpa);
                    const pts = [_]engine_mod.Point{.{ .ts = stmt.ts, .value = stmt.values[0] }};
                    var ex: [engine_mod.max_cols - 1][]const f64 = .{ &.{}, &.{}, &.{} };
                    var ci: usize = 1;
                    while (ci < stmt.values.len and ci - 1 < ex.len) : (ci += 1) ex[ci - 1] = stmt.values[ci .. ci + 1];
                    const ex_slice: []const []const f64 = ex[0 .. stmt.values.len - 1];
                    var tvs: [engine_mod.max_tags][]const u8 = .{ "", "", "", "" };
                    var ti: usize = 0;
                    while (ti < tags.len and ti < tvs.len) : (ti += 1) tvs[ti] = tags[ti];
                    engine_mod.encodeInsertChild(self.gpa, &bytes, table, tvs[0..tags.len], &pts, ex_slice) catch |e| {
                        return std.fmt.allocPrint(self.gpa, "ERR 编码子表写入失败：{s}", .{@errorName(e)});
                    };
                    return self.proposeAndWait(g, bytes.items, 3000);
                },
            }
        }
        if (stmt.values.len == 1) {
            const norm = try std.fmt.allocPrint(self.gpa, "INSERT {s} {d} {d}", .{ stmt.table, stmt.ts, stmt.values[0] });
            defer self.gpa.free(norm);
            return self.handleInsert(norm);
        }
        const table = stmt.table;
        switch (self.routeTable(table)) {
            .forward => |node_id| return self.forwardToNode(node_id, line),
            .no_vgroup => return std.fmt.allocPrint(self.gpa, "ERR no_vgroup table={s}（还没有 vgroup，先 CREATE_VGROUP）", .{table}),
            .no_leader => return std.fmt.allocPrint(self.gpa, "ERR no_leader table={s}（vgroup leader 尚未选出，稍后重试）", .{table}),
            .local => |g| {
                var bytes: std.ArrayList(u8) = .empty;
                defer bytes.deinit(self.gpa);
                const pts = [_]engine_mod.Point{.{ .ts = stmt.ts, .value = stmt.values[0] }};
                var ex: [engine_mod.max_cols - 1][]const f64 = .{ &.{}, &.{}, &.{} };
                var ci: usize = 1;
                while (ci < stmt.values.len and ci - 1 < ex.len) : (ci += 1) ex[ci - 1] = stmt.values[ci .. ci + 1];
                const ex_slice: []const []const f64 = ex[0 .. stmt.values.len - 1];
                engine_mod.encodeInsertWide(self.gpa, &bytes, table, &pts, ex_slice) catch |e| {
                    return std.fmt.allocPrint(self.gpa, "ERR 编码宽写入失败：{s}", .{@errorName(e)});
                };
                return self.proposeAndWait(g, bytes.items, 3000);
            },
        }
    }

    /// 第56轮（多列 schema）：`CREATE TABLE <name> (<col>, <col>, ...)`（声明列名；幂等）
    fn handleSqlCreateTable(self: *Node, line: []const u8) anyerror![]u8 {
        var stmt = switch (sql_mod.parseCreateTable(self.gpa, line) catch |e| {
            return std.fmt.allocPrint(self.gpa, "ERR SQL 解析失败（内存不足）：{s}", .{@errorName(e)});
        }) {
            .ok => |s| s,
            .fail => |msg| {
                defer self.gpa.free(msg);
                return std.fmt.allocPrint(self.gpa, "ERR SQL 解析失败：{s}", .{msg});
            },
        };
        defer stmt.deinit(self.gpa);
        const table = stmt.table;
        switch (self.routeTable(table)) {
            .forward => |node_id| return self.forwardToNode(node_id, line),
            .no_vgroup => return std.fmt.allocPrint(self.gpa, "ERR no_vgroup table={s}（还没有 vgroup，先 CREATE_VGROUP）", .{table}),
            .no_leader => return std.fmt.allocPrint(self.gpa, "ERR no_leader table={s}（vgroup leader 尚未选出，稍后重试）", .{table}),
            .local => |g| {
                var bytes: std.ArrayList(u8) = .empty;
                defer bytes.deinit(self.gpa);
                var names: [engine_mod.max_cols][]const u8 = .{ "", "", "", "" };
                var i: usize = 0;
                while (i < stmt.cols.len and i < engine_mod.max_cols) : (i += 1) names[i] = stmt.cols[i];
                engine_mod.encodeCreateTable(self.gpa, &bytes, table, names[0..stmt.cols.len]) catch |e| {
                    return std.fmt.allocPrint(self.gpa, "ERR 编码建表失败：{s}", .{@errorName(e)});
                };
                return self.proposeAndWait(g, bytes.items, 3000);
            },
        }
    }

    /// 第53轮（SQL 子集）：`SELECT * | <agg>(v), ... FROM <table> [WHERE ...] [INTERVAL(...)] [LIMIT n]`
    /// 解析在 `src/tsdb/sql.zig`；这里只做路由 + 调引擎 + 输出（`OK cols=... rows=N` + 每行空格分隔）
    /// 第57轮（超级表）：`CREATE STABLE <name> (<col>, ...) TAGS (<tag>, ...)`
    fn handleSqlCreateStable(self: *Node, line: []const u8) anyerror![]u8 {
        var stmt = switch (sql_mod.parseCreateStable(self.gpa, line) catch |e| {
            return std.fmt.allocPrint(self.gpa, "ERR SQL 解析失败（内存不足）：{s}", .{@errorName(e)});
        }) {
            .ok => |s| s,
            .fail => |msg| {
                defer self.gpa.free(msg);
                return std.fmt.allocPrint(self.gpa, "ERR SQL 解析失败：{s}", .{msg});
            },
        };
        defer stmt.deinit(self.gpa);
        const table = stmt.table;
        switch (self.routeTable(table)) {
            .forward => |node_id| return self.forwardToNode(node_id, line),
            .no_vgroup => return std.fmt.allocPrint(self.gpa, "ERR no_vgroup table={s}（还没有 vgroup，先 CREATE_VGROUP）", .{table}),
            .no_leader => return std.fmt.allocPrint(self.gpa, "ERR no_leader table={s}（vgroup leader 尚未选出，稍后重试）", .{table}),
            .local => |g| {
                var bytes: std.ArrayList(u8) = .empty;
                defer bytes.deinit(self.gpa);
                var names: [engine_mod.max_cols][]const u8 = .{ "", "", "", "" };
                var i: usize = 0;
                while (i < stmt.cols.len and i < engine_mod.max_cols) : (i += 1) names[i] = stmt.cols[i];
                var tnames: [engine_mod.max_tags][]const u8 = .{ "", "", "", "" };
                i = 0;
                while (i < stmt.tags.len and i < engine_mod.max_tags) : (i += 1) tnames[i] = stmt.tags[i];
                engine_mod.encodeCreateStable(self.gpa, &bytes, table, names[0..stmt.cols.len], tnames[0..stmt.tags.len]) catch |e| {
                    return std.fmt.allocPrint(self.gpa, "ERR 编码建超级表失败：{s}", .{@errorName(e)});
                };
                return self.proposeAndWait(g, bytes.items, 3000);
            },
        }
    }

    /// 第57轮（超级表）：把多个子表的聚合结果合并
    fn mergeAggInto(dst: *engine_mod.Aggregate, src: engine_mod.Aggregate) void {
        if (src.count == 0) return;
        if (dst.count == 0) {
            dst.* = src;
            return;
        }
        if (src.min < dst.min) dst.min = src.min;
        if (src.max > dst.max) dst.max = src.max;
        dst.sum += src.sum;
        dst.sumsq += src.sumsq; // 第68轮
        dst.count += src.count;
        if (src.first_ts < dst.first_ts) {
            dst.first_ts = src.first_ts;
            dst.first_val = src.first_val; // 第66轮
        }
        if (src.last_ts > dst.last_ts) {
            dst.last_ts = src.last_ts;
            dst.last_val = src.last_val;
        }
        dst.avg = dst.sum / @as(f64, @floatFromInt(dst.count));
        { // 第68轮：合并后重算标准差
            const n: f64 = @floatFromInt(dst.count);
            dst.stddev = @sqrt(@max(@as(f64, 0), dst.sumsq / n - dst.avg * dst.avg));
        }
    }

    /// 第57轮（超级表）：窗口桶排序 + 合并同 start_ts
    fn sortMergeBuckets(list: *std.ArrayList(engine_mod.Bucket)) void {
        if (list.items.len == 0) return;
        std.mem.sort(engine_mod.Bucket, list.items, {}, struct {
            fn lt(_: void, a: engine_mod.Bucket, b: engine_mod.Bucket) bool {
                return a.start_ts < b.start_ts;
            }
        }.lt);
        var w: usize = 0;
        for (list.items) |b| {
            if (w > 0 and list.items[w - 1].start_ts == b.start_ts) {
                const dst = &list.items[w - 1];
                if (b.agg.count == 0) continue;
                if (dst.agg.count == 0) {
                    dst.agg = b.agg;
                } else {
                    if (b.agg.min < dst.agg.min) dst.agg.min = b.agg.min;
                    if (b.agg.max > dst.agg.max) dst.agg.max = b.agg.max;
                    dst.agg.sum += b.agg.sum;
                    dst.agg.sumsq += b.agg.sumsq; // 第68轮
                    dst.agg.count += b.agg.count;
                    if (b.agg.first_ts < dst.agg.first_ts) {
                        dst.agg.first_ts = b.agg.first_ts;
                        dst.agg.first_val = b.agg.first_val; // 第66轮
                    }
                    if (b.agg.last_ts > dst.agg.last_ts) {
                        dst.agg.last_ts = b.agg.last_ts;
                        dst.agg.last_val = b.agg.last_val;
                    }
                }
            } else {
                list.items[w] = b;
                w += 1;
            }
        }
        list.shrinkRetainingCapacity(w);
        for (list.items) |*b| {
            if (b.agg.count > 0) {
                b.agg.avg = b.agg.sum / @as(f64, @floatFromInt(b.agg.count));
                const n: f64 = @floatFromInt(b.agg.count); // 第68轮：合并后重算标准差
                b.agg.stddev = @sqrt(@max(@as(f64, 0), b.agg.sumsq / n - b.agg.avg * b.agg.avg));
            }
        }
    }

    /// 第60轮（超级表）：tag 条件求值（`=` / `!=` / `LIKE` / `IN`）
    fn tagCondMatch(c: *const engine_mod.Child, gi: u8, tf: sql_mod.TagCond) bool {
        const tv = c.tagValue(gi);
        switch (tf.op) {
            .eq => return tf.values.len > 0 and std.mem.eql(u8, tv, tf.values[0]),
            .ne => return !(tf.values.len > 0 and std.mem.eql(u8, tv, tf.values[0])),
            .like => return tf.values.len > 0 and likeMatch(tv, tf.values[0]),
            .in_set => {
                for (tf.values) |v| {
                    if (std.mem.eql(u8, tv, v)) return true;
                }
                return false;
            },
        }
    }

    /// 第60轮：`LIKE` 匹配（`%` = 任意长度、`_` = 单字符，其余按字节精确）
    fn likeMatch(text: []const u8, pat: []const u8) bool {
        var ti: usize = 0;
        var pi: usize = 0;
        var star: ?usize = null;
        var mark: usize = 0;
        while (ti < text.len) {
            if (pi < pat.len and (pat[pi] == '_' or pat[pi] == text[ti])) {
                ti += 1;
                pi += 1;
            } else if (pi < pat.len and pat[pi] == '%') {
                star = pi;
                pi += 1;
                mark = ti;
            } else if (star) |sp| {
                pi = sp + 1;
                mark += 1;
                ti = mark;
            } else return false;
        }
        while (pi < pat.len and pat[pi] == '%') pi += 1;
        return pi == pat.len;
    }

    /// 第59轮（超级表）：组键里用 0x1f 分隔多个 tag 值，输出时换成空格并在末尾留一个分隔空格
    fn printStableKey(w: *std.Io.Writer, key: []const u8) !void {
        for (key) |ch| try w.writeByte(if (ch == 0x1f) ' ' else ch);
        try w.writeByte(' ');
    }

    /// 超级表查询：第57轮（tag 过滤 + GROUP BY tag + INTERVAL）
    /// 第59轮：多 tag GROUP BY（`GROUP BY host, idc`）+ `SELECT * FROM <stable>` 合并输出（前置 tag 列）
    ///        + tag 全被等值限定时走子表哈希索引 O(1) 定位（否则线性扫 children）
    fn handleSqlSelectStable(
        self: *Node,
        stmt: *const sql_mod.Stmt,
        st: *engine_mod.Stable,
        eng: *engine_mod.Engine,
        since: i64,
        until: i64,
        aw: *std.Io.Writer.Allocating,
        mark: []const u8,
    ) ![]u8 {
        // 第77轮：twa 暂只做单表
        if (projsNeedTwa(stmt.projs))
            return std.fmt.allocPrint(self.gpa, "ERR 超级表暂不支持 twa(...)（请对子表查询）", .{});
        // 第75/76轮：FILL / SLIDING 暂只做单表
        if (stmt.fill != null)
            return std.fmt.allocPrint(self.gpa, "ERR 超级表暂不支持 FILL（请对子表查询）", .{});
        if (stmt.sliding_ms != null)
            return std.fmt.allocPrint(self.gpa, "ERR 超级表暂不支持 SLIDING（请对子表查询）", .{});

        // 第74轮：值列过滤暂只做单表（超级表要跨子表展开，留给以后）
        if (stmt.val_filters.len > 0)
            return std.fmt.allocPrint(self.gpa, "ERR 超级表暂不支持值列过滤（WHERE <数值列> ...），请对子表查询（表名 <stable>#<hash>）", .{});

        // 第71轮：超级表暂不支持 DISTINCT 两类写法（请对子表查询）
        if (stmt.distinct_col != null)
            return std.fmt.allocPrint(self.gpa, "ERR 超级表暂不支持 SELECT DISTINCT（请对子表查询：表名 <stable>#<hash>，或用 GROUP BY tag）", .{});
        if (projsNeedDistinct(stmt.projs))
            return std.fmt.allocPrint(self.gpa, "ERR 超级表暂不支持 count(distinct …)（请对子表查询）", .{});

        // tag 过滤 → tag 下标（SELECT * 与聚合两条路径共用）
        var fidx: [engine_mod.max_tags]u8 = .{ 0, 0, 0, 0 };
        var fcnt: usize = 0;
        for (stmt.tag_filters) |tf| {
            const gi = st.tagIndex(tf.name) orelse return std.fmt.allocPrint(
                self.gpa,
                "ERR unknown_tag table={s} tag={s}（超级表的 tag 是：{s}）",
                .{ stmt.table, tf.name, st.tagName(0) },
            );
            if (fcnt >= engine_mod.max_tags)
                return std.fmt.allocPrint(self.gpa, "ERR tag 过滤条件太多（最多 {d} 个）", .{engine_mod.max_tags});
            fidx[fcnt] = gi;
            fcnt += 1;
        }

        // 候选子表下标：第59轮 —— 全部 tag 都被等值限定时走子表哈希索引 O(1)，否则线性扫 children
        var cand: std.ArrayList(usize) = .empty;
        defer cand.deinit(self.gpa);
        {
            var seen_mask: u8 = 0;
            var dup = false;
            for (fidx[0..fcnt]) |gi| {
                const bit = @as(u8, 1) << @intCast(gi);
                if (seen_mask & bit != 0) dup = true;
                seen_mask |= bit;
            }
            // 第60轮：只有「全部 tag 都是 = 等值、且每个 tag 恰好一个条件」时才走哈希索引 O(1)
            var all_eq = true;
            for (stmt.tag_filters) |tf| {
                if (tf.op != .eq) all_eq = false;
            }
            if (all_eq and !dup and st.ntags > 0 and fcnt == st.ntags) {
                var vals: [engine_mod.max_tags][]const u8 = .{ "", "", "", "" };
                for (fidx[0..fcnt], stmt.tag_filters) |gi, tf| vals[gi] = if (tf.values.len > 0) tf.values[0] else "";
                if (st.findChildIndex(vals[0..st.ntags])) |ci| try cand.append(self.gpa, ci);
            } else {
                for (st.children.items, 0..) |*c, ci| {
                    var ok = true;
                    for (fidx[0..fcnt], stmt.tag_filters) |gi, tf| {
                        if (!tagCondMatch(c, gi, tf)) {
                            ok = false;
                            break;
                        }
                    }
                    if (ok) try cand.append(self.gpa, ci);
                }
            }
        }

        // 第59轮：SELECT * FROM <stable> —— 各子表原始行合并 + 前置 tag 列（按 ts 升序，同 ts 按子表顺序）
        if (stmt.has_star) {
            if (stmt.group_bys.len > 0)
                return std.fmt.allocPrint(self.gpa, "ERR 超级表 {s} 的 SELECT * 不能和 GROUP BY 一起用（请用聚合，或先按 tag 过滤到子表）", .{stmt.table});
            const lim = stmt.limit orelse 100;
            const want = lim +| stmt.offset; // 第65轮：OFFSET
            const StarRow = struct { ts: i64, ci: usize, v: engine_mod.WideRow };
            var got: std.ArrayList(StarRow) = .empty;
            defer got.deinit(self.gpa);
            var tmp: std.ArrayList(engine_mod.WideRow) = .empty;
            defer tmp.deinit(self.gpa);
            for (cand.items) |ci| {
                const c = &st.children.items[ci];
                tmp.clearRetainingCapacity();
                _ = (if (stmt.order_desc)
                    eng.appendRangeWideTail(c.table, since, until, want, &tmp)
                else
                    eng.appendRangeWide(c.table, since, until, want, &tmp)) catch |e| {
                    return std.fmt.allocPrint(self.gpa, "ERR SQL 查询失败 table={s}（子表 {s}）：{s}", .{ stmt.table, c.table, @errorName(e) });
                } orelse continue;
                for (tmp.items) |r| try got.append(self.gpa, .{ .ts = r.ts, .ci = ci, .v = r });
            }
            if (stmt.order_desc) {
                std.mem.sort(StarRow, got.items, {}, struct {
                    fn lt(_: void, a: StarRow, b: StarRow) bool {
                        if (a.ts != b.ts) return a.ts > b.ts;
                        return a.ci < b.ci;
                    }
                }.lt);
            } else {
                std.mem.sort(StarRow, got.items, {}, struct {
                    fn lt(_: void, a: StarRow, b: StarRow) bool {
                        if (a.ts != b.ts) return a.ts < b.ts;
                        return a.ci < b.ci;
                    }
                }.lt);
            }
            const got_n = @min(want, got.items.len);
            const skip = @min(stmt.offset, got_n);
            const rows = got_n - skip;
            try aw.writer.print("OK cols=", .{});
            var ti: usize = 0;
            while (ti < st.ntags) : (ti += 1) try aw.writer.print("{s},", .{st.tagName(ti)});
            try aw.writer.print("ts", .{});
            var cj: usize = 0;
            while (cj < st.ncols) : (cj += 1) try aw.writer.print(",{s}", .{st.colName(cj)});
            try aw.writer.print(" rows={d}{s}", .{ rows, mark });
            for (got.items[skip..got_n]) |r| {
                const ch = &st.children.items[r.ci];
                try aw.writer.print("\n", .{});
                var q: usize = 0;
                while (q < st.ntags) : (q += 1) try aw.writer.print("{s} ", .{ch.tagValue(q)});
                try aw.writer.print("{d}", .{r.ts});
                var k: usize = 0;
                while (k < st.ncols) : (k += 1) try aw.writer.print(" {d}", .{r.v.vals[k]});
            }
            return aw.toOwnedSlice();
        }

        // 第70轮：ORDER BY ts DESC 支持 SELECT *（已在上面处理）、单组聚合与不分组的 INTERVAL（桶倒序）；
        // 带 GROUP BY 时各组之间没有单一 ts 顺序 → 仍报错
        if (stmt.order_desc and stmt.group_bys.len > 0)
            return std.fmt.allocPrint(self.gpa, "ERR ORDER BY DESC 不支持带 GROUP BY 的超级表查询（分组结果无单一时间顺序）", .{});

        // 列解析（与单表同一套口径）
        var pcol: u8 = 0;
        var have_col = false;
        for (stmt.projs, 0..) |pj, i| {
            const nm: ?[]const u8 = switch (pj) {
                .agg => |ap| ap.col,
                .star => null,
            };
            const cname = nm orelse continue;
            var col: u8 = 0;
            if (std.ascii.eqlIgnoreCase(cname, "v") or std.ascii.eqlIgnoreCase(cname, "val")) {
                col = 0;
            } else {
                col = st.colIndex(cname) orelse return std.fmt.allocPrint(
                    self.gpa,
                    "ERR unknown_column table={s} col={s}（超级表共有 {d} 列，第 1 列是 {s}）",
                    .{ stmt.table, cname, st.ncols, st.colName(0) },
                );
            }
            if (!have_col) {
                pcol = col;
                have_col = true;
            } else if (col != pcol) {
                return std.fmt.allocPrint(
                    self.gpa,
                    "ERR 一次查询里的聚合只能针对同一列（第 {d} 个投影列是第 {d} 列，与前面的第 {d} 列不同）",
                    .{ i + 1, col, pcol },
                );
            }
        }

        // 第59轮：GROUP BY 多个 tag（最多 max_tags 个）
        var gidx: [engine_mod.max_tags]u8 = .{ 0, 0, 0, 0 };
        var ng: usize = 0;
        for (stmt.group_bys) |gb| {
            const gi = st.tagIndex(gb) orelse return std.fmt.allocPrint(
                self.gpa,
                "ERR unknown_tag table={s} tag={s}（GROUP BY 只支持 tag 列）",
                .{ stmt.table, gb },
            );
            if (ng >= engine_mod.max_tags)
                return std.fmt.allocPrint(self.gpa, "ERR GROUP BY 里的 tag 太多（最多 {d} 个）", .{engine_mod.max_tags});
            gidx[ng] = gi;
            ng += 1;
        }

        const StGroup = struct {
            key: []u8,
            agg: engine_mod.Aggregate = .{},
            buckets: std.ArrayList(engine_mod.Bucket) = .empty,
        };
        var groups: std.ArrayList(StGroup) = .empty;
        defer {
            for (groups.items) |*grp| {
                self.gpa.free(grp.key);
                grp.buckets.deinit(self.gpa);
            }
            groups.deinit(self.gpa);
        }
        var tmp_b: std.ArrayList(engine_mod.Bucket) = .empty;
        defer tmp_b.deinit(self.gpa);

        // ★ 取指针而不是按值拷贝：按值拷贝时 `c.tagValue()` 返回指向栈上拷贝的切片，会全部别名到同一地址
        for (cand.items) |ci| {
            const c = &st.children.items[ci];
            // 第59轮：组键 = GROUP BY 各 tag 值用 0x1f 连接（单个 tag 时就是 tag 值本身）
            var kbuf: [engine_mod.max_tags * (engine_mod.max_tag_len + 1)]u8 = undefined;
            var klen: usize = 0;
            var q: usize = 0;
            while (q < ng) : (q += 1) {
                if (q > 0) {
                    kbuf[klen] = 0x1f;
                    klen += 1;
                }
                const tv = c.tagValue(gidx[q]);
                @memcpy(kbuf[klen .. klen + tv.len], tv);
                klen += tv.len;
            }
            const key: []const u8 = kbuf[0..klen];
            var g: ?*StGroup = null;
            for (groups.items) |*it2| {
                if (std.mem.eql(u8, it2.key, key)) {
                    g = it2;
                    break;
                }
            }
            if (g == null) {
                const owned = self.gpa.dupe(u8, key) catch |e| return e;
                groups.append(self.gpa, .{ .key = owned }) catch |e| {
                    self.gpa.free(owned);
                    return e;
                };
                g = &groups.items[groups.items.len - 1];
            }
            if (stmt.interval_ms) |w| {
                tmp_b.clearRetainingCapacity();
                _ = eng.aggregateWindowedColBounds(c.table, pcol, since, until, w, projsNeedBounds(stmt.projs), &tmp_b) catch |e| {
                    return std.fmt.allocPrint(self.gpa, "ERR SQL 时间窗聚合失败 table={s}（子表 {s}）window={d}：{s}", .{ stmt.table, c.table, w, @errorName(e) });
                };
                try g.?.buckets.appendSlice(self.gpa, tmp_b.items);
            } else {
                const a = eng.aggregateColBounds(c.table, pcol, since, until, projsNeedBounds(stmt.projs)) orelse continue;
                mergeAggInto(&g.?.agg, a);
            }
        }

        const has_group = ng > 0;

        if (stmt.interval_ms != null) {
            for (groups.items) |*grp| sortMergeBuckets(&grp.buckets);
            if (stmt.order_desc) {
                for (groups.items) |*grp| std.mem.reverse(engine_mod.Bucket, grp.buckets.items); // 第70轮
            }
            var total: usize = 0;
            for (groups.items) |grp| total += grp.buckets.items.len;
            const lim = stmt.limit orelse total;
            const askip = @min(stmt.offset, total); // 第65轮：OFFSET（按扁平输出顺序跳）
            const rows = @min(lim, total - askip);
            try aw.writer.print("OK cols=", .{});
            if (has_group) {
                for (stmt.group_bys) |gb| try aw.writer.print("{s},", .{gb});
            }
            try aw.writer.print("start_ts", .{});
            for (stmt.projs) |pj| try aw.writer.print(",{s}", .{sqlProjName(pj)});
            try aw.writer.print(" rows={d}{s}", .{ rows, mark });
            var out_rows: usize = 0;
            var seen: usize = 0;
            outer: for (groups.items) |grp| {
                for (grp.buckets.items) |bk| {
                    if (seen < askip) {
                        seen += 1;
                        continue;
                    }
                    if (out_rows >= rows) break :outer;
                    try aw.writer.print("\n", .{});
                    if (has_group) try printStableKey(&aw.writer, grp.key);
                    try aw.writer.print("{d}", .{bk.start_ts});
                    for (stmt.projs) |pj| try aw.writer.print(" {d}", .{sqlAggValue(bk.agg, pj)});
                    out_rows += 1;
                }
            }
            return aw.toOwnedSlice();
        }

        const lim = stmt.limit orelse groups.items.len;
        const gskip = @min(stmt.offset, groups.items.len); // 第65轮：OFFSET
        const gavail = groups.items.len - gskip;
        const rows = @min(lim, gavail);
        try aw.writer.print("OK cols=", .{});
        if (has_group) {
            for (stmt.group_bys) |gb| try aw.writer.print("{s},", .{gb});
        }
        for (stmt.projs, 0..) |pj, i| {
            if (i > 0) try aw.writer.print(",", .{});
            try aw.writer.print("{s}", .{sqlProjName(pj)});
        }
        try aw.writer.print(" rows={d}{s}", .{ rows, mark });
        for (groups.items[gskip .. gskip + rows]) |grp| {
            try aw.writer.print("\n", .{});
            if (has_group) try printStableKey(&aw.writer, grp.key);
            for (stmt.projs, 0..) |pj, i| {
                if (i > 0) try aw.writer.print(" ", .{});
                try aw.writer.print("{d}", .{sqlAggValue(grp.agg, pj)});
            }
        }
        return aw.toOwnedSlice();
    }

    fn handleSqlSelect(self: *Node, line: []const u8) ![]u8 {
        var stmt = switch (sql_mod.parseSelect(self.gpa, line) catch |e| {
            return std.fmt.allocPrint(self.gpa, "ERR SQL 解析失败（内存不足）：{s}", .{@errorName(e)});
        }) {
            .ok => |s| s,
            .fail => |msg| {
                defer self.gpa.free(msg);
                return std.fmt.allocPrint(self.gpa, "ERR SQL 解析失败：{s}", .{msg});
            },
        };
        defer stmt.deinit(self.gpa);

        switch (self.routeTableRead(stmt.table)) {
            .forward => |node_id| return self.forwardToNode(node_id, line),
            .no_vgroup => return std.fmt.allocPrint(self.gpa, "ERR no_vgroup table={s}", .{stmt.table}),
            .no_leader => return std.fmt.allocPrint(self.gpa, "ERR no_leader table={s}", .{stmt.table}),
            .local => |g| {
                if (!self.followerLeaseReady(g)) {
                    if (self.groupLeaderId(g)) |lid| return self.forwardToNode(lid, line);
                    return std.fmt.allocPrint(self.gpa, "ERR no_leader table={s}", .{stmt.table});
                }
                self.mutex.lockUncancelable(self.io);
                defer self.mutex.unlock(self.io);
                const mark = self.readServedMark(g);
                const eng = switch (g.app) {
                    .data => |*e| e,
                    else => return self.simpleReply("ERR 目标组不是数据组"),
                };
                // 区间：未限定的一侧取全范围；INTERVAL 没写下界时按 0（epoch）对齐分桶
                const since: i64 = stmt.since orelse if (stmt.interval_ms != null) 0 else std.math.minInt(i64);
                const until: i64 = stmt.until orelse std.math.maxInt(i64);
                var aw: std.Io.Writer.Allocating = .init(self.gpa);
                errdefer aw.deinit();

                // 第57轮（超级表）：FROM 是超级表 → tag 过滤/分组展开成子表再聚合
                if (eng.getStable(stmt.table)) |st| {
                    return self.handleSqlSelectStable(&stmt, st, eng, since, until, &aw, mark);
                }

                // 第74轮（值列过滤）：把 `WHERE v > 100` 这类条件解成引擎谓词（同一个数值列、最多 4 条 AND）
                var vpred: ?engine_mod.Engine.ValPred = null;
                if (stmt.val_filters.len > 0) {
                    const tv = eng.getTable(stmt.table) orelse
                        return std.fmt.allocPrint(self.gpa, "ERR table_not_found table={s}", .{stmt.table});
                    var vp: engine_mod.Engine.ValPred = .{};
                    for (stmt.val_filters, 0..) |vf, vi| {
                        const vcol: u8 = if (std.ascii.eqlIgnoreCase(vf.name, "v") or std.ascii.eqlIgnoreCase(vf.name, "val") or std.ascii.eqlIgnoreCase(vf.name, "value"))
                            0
                        else
                            tv.colIndex(vf.name) orelse return std.fmt.allocPrint(
                                self.gpa,
                                "ERR unknown_column table={s} col={s}（表共有 {d} 列，第 1 列是 {s}）",
                                .{ stmt.table, vf.name, tv.ncols, tv.colName(0) },
                            );
                        if (vi == 0) {
                            vp.col = vcol;
                        } else if (vcol != vp.col) {
                            return std.fmt.allocPrint(self.gpa, "ERR 值列过滤暂只支持同一列上的多个条件（第 {d} 个条件在第 {d} 列，与前面的第 {d} 列不同）", .{ vi + 1, vcol, vp.col });
                        }
                        vp.cmp[vp.n] = .{ .op = vf.op, .rhs = vf.rhs };
                        vp.n += 1;
                    }
                    vpred = vp;
                }

                // 第71轮：SELECT DISTINCT <col> —— 区间内该列的不重复值（升序去重）；LIMIT/OFFSET 作用在去重后的值上
                if (stmt.distinct_col) |dc| {
                    if (vpred != null)
                        return std.fmt.allocPrint(self.gpa, "ERR SELECT DISTINCT 暂不支持值列过滤（请去掉 WHERE 里的数值列条件）", .{});
                    const tv = eng.getTable(stmt.table) orelse
                        return std.fmt.allocPrint(self.gpa, "ERR table_not_found table={s}", .{stmt.table});
                    const dcol: u8 = if (std.ascii.eqlIgnoreCase(dc, "v") or std.ascii.eqlIgnoreCase(dc, "val") or std.ascii.eqlIgnoreCase(dc, "value"))
                        0
                    else
                        tv.colIndex(dc) orelse return std.fmt.allocPrint(
                            self.gpa,
                            "ERR unknown_column table={s} col={s}（表共有 {d} 列，第 1 列是 {s}）",
                            .{ stmt.table, dc, tv.ncols, tv.colName(0) },
                        );
                    var dset = std.AutoHashMap(u64, void).init(self.gpa);
                    defer dset.deinit();
                    const dres = eng.distinctColSet(stmt.table, dcol, since, until, &dset) catch |e| {
                        return std.fmt.allocPrint(self.gpa, "ERR SQL DISTINCT 失败 table={s} col={s}：{s}", .{ stmt.table, dc, @errorName(e) });
                    };
                    if (dres == null) return std.fmt.allocPrint(self.gpa, "ERR table_not_found table={s}", .{stmt.table});
                    var dkeys: std.ArrayList(u64) = .empty;
                    defer dkeys.deinit(self.gpa);
                    try dkeys.ensureTotalCapacity(self.gpa, dset.count());
                    var kit = dset.keyIterator();
                    while (kit.next()) |kp| dkeys.appendAssumeCapacity(kp.*);
                    std.mem.sort(u64, dkeys.items, {}, struct {
                        fn lt(_: void, x: u64, y: u64) bool {
                            return @as(f64, @bitCast(x)) < @as(f64, @bitCast(y));
                        }
                    }.lt);
                    const dskip = @min(stmt.offset, dkeys.items.len);
                    const davail = dkeys.items.len - dskip;
                    const drows = if (stmt.limit) |lim| @min(lim, davail) else @min(@as(usize, 100), davail);
                    try aw.writer.print("OK cols={s} rows={d}{s}", .{ tv.colName(dcol), drows, mark });
                    for (dkeys.items[dskip .. dskip + drows]) |k| {
                        try aw.writer.print("\n{d}", .{@as(f64, @bitCast(k))});
                    }
                    return aw.toOwnedSlice();
                }

                // 第70轮：ORDER BY ts DESC 也支持 INTERVAL（桶倒序）与单行聚合（无影响）；SELECT * 走下方尾部取行
                if (stmt.has_star) {
                    // 第56轮（多列 schema）：SELECT * 输出全部列（列名取表 schema）
                    const tv = eng.getTable(stmt.table) orelse
                        return std.fmt.allocPrint(self.gpa, "ERR table_not_found table={s}", .{stmt.table});
                    var got: std.ArrayList(engine_mod.WideRow) = .empty;
                    defer got.deinit(self.gpa);
                    const limit = stmt.limit orelse 100;
                    // 第65轮：OFFSET（先跳过 N 行）+ ORDER BY ts DESC（改从尾部取）
                    const want = limit +| stmt.offset;
                    // 第74轮：值列过滤（谓词为空时 appendRangeWideFiltered 直接走 appendRangeWide，行为不变）
                    if (stmt.order_desc and vpred != null)
                        return std.fmt.allocPrint(self.gpa, "ERR 值列过滤暂不支持 ORDER BY ts DESC（请去掉 DESC 或去掉数值列条件）", .{});
                    const got_n = (if (stmt.order_desc)
                        eng.appendRangeWideTail(stmt.table, since, until, want, &got)
                    else
                        eng.appendRangeWideFiltered(stmt.table, since, until, if (vpred) |*p| p else null, want, &got)) catch |e| {
                        return std.fmt.allocPrint(self.gpa, "ERR SQL 查询失败 table={s}：{s}", .{ stmt.table, @errorName(e) });
                    } orelse {
                        return std.fmt.allocPrint(self.gpa, "ERR table_not_found table={s}", .{stmt.table});
                    };
                    const skip = @min(stmt.offset, got_n);
                    const rows_out = got_n - skip;
                    try aw.writer.print("OK cols=ts", .{});
                    var c: usize = 0;
                    while (c < tv.ncols) : (c += 1) try aw.writer.print(",{s}", .{tv.colName(c)});
                    try aw.writer.print(" rows={d}{s}", .{ rows_out, mark });
                    for (got.items[skip..got_n]) |r| {
                        try aw.writer.print("\n{d}", .{r.ts});
                        var k: usize = 0;
                        while (k < tv.ncols) : (k += 1) try aw.writer.print(" {d}", .{r.vals[k]});
                    }
                    return aw.toOwnedSlice();
                }

                // 第56轮（多列 schema）：把聚合投影的列名解成列下标（不写 / 写 * → 第 0 列；旧别名 v/val 也算第 0 列）
                const pcol: u8 = blk: {
                    const tv = eng.getTable(stmt.table) orelse
                        return std.fmt.allocPrint(self.gpa, "ERR table_not_found table={s}", .{stmt.table});
                    var resolved: u8 = 0;
                    var have_col = false;
                    for (stmt.projs, 0..) |pj, i| {
                        const nm: ?[]const u8 = switch (pj) {
                            .agg => |ap| ap.col,
                            .star => null,
                        };
                        // `count(*)` / 不写列名：不限定列（不参与「同一列」判断）
                        const cname = nm orelse continue;
                        var col: u8 = 0;
                        if (std.ascii.eqlIgnoreCase(cname, "v") or std.ascii.eqlIgnoreCase(cname, "val")) {
                            col = 0;
                        } else {
                            col = tv.colIndex(cname) orelse return std.fmt.allocPrint(
                                self.gpa,
                                "ERR unknown_column table={s} col={s}（表共有 {d} 列，第 1 列是 {s}）",
                                .{ stmt.table, cname, tv.ncols, tv.colName(0) },
                            );
                        }
                        if (!have_col) {
                            resolved = col;
                            have_col = true;
                        } else if (col != resolved) {
                            return std.fmt.allocPrint(
                                self.gpa,
                                "ERR 一次查询里的聚合只能针对同一列（第 {d} 个投影列是第 {d} 列，与前面的第 {d} 列不同；请分开查）",
                                .{ i + 1, col, resolved },
                            );
                        }
                    }
                    break :blk resolved;
                };

                if (stmt.interval_ms) |w| {
                    if (projsNeedDistinct(stmt.projs))
                        return std.fmt.allocPrint(self.gpa, "ERR count(distinct …) 不支持 INTERVAL 分窗（请去掉 INTERVAL 再查）", .{});
                    if (projsNeedTwa(stmt.projs))
                        return std.fmt.allocPrint(self.gpa, "ERR twa(…) 不支持 INTERVAL 分窗（请去掉 INTERVAL 再查）", .{});
                    // 第76轮（SLIDING）：滑动步长 != 窗口长度 → 逐窗口聚合（步长 == 窗口长度时就是普通 INTERVAL，直接走下面的老路径）
                    if (stmt.sliding_ms) |sl| {
                        if (sl != w)
                            return self.handleSqlSliding(&aw, &stmt, eng, pcol, stmt.since, stmt.until, w, sl, if (vpred) |*p| p else null, mark);
                    }
                    var buckets: std.ArrayList(engine_mod.Bucket) = .empty;
                    defer buckets.deinit(self.gpa);
                    const res = eng.aggregateWindowedColFiltered(stmt.table, pcol, since, until, w, if (vpred) |*p| p else null, projsNeedBounds(stmt.projs), &buckets) catch |e| {
                        return std.fmt.allocPrint(self.gpa, "ERR SQL 时间窗聚合失败 table={s} window={d}：{s}", .{ stmt.table, w, @errorName(e) });
                    };
                    if (res == null) return std.fmt.allocPrint(self.gpa, "ERR table_not_found table={s}", .{stmt.table});
                    // 第75轮（FILL）：空桶补齐（NONE = 保持老行为「只输出非空桶」）
                    if (stmt.fill) |fm| {
                        if (fm != .none) {
                            if (stmt.order_desc)
                                return std.fmt.allocPrint(self.gpa, "ERR FILL 暂不支持 ORDER BY ts DESC（请去掉 DESC 或去掉 FILL）", .{});
                            return self.writeFilledBuckets(&aw, &stmt, buckets.items, w, mark);
                        }
                    }
                    if (stmt.order_desc) std.mem.reverse(engine_mod.Bucket, buckets.items); // 第70轮：INTERVAL 桶按时间倒序
                    // 第65轮：OFFSET 跳过前 N 个桶
                    const bskip = @min(stmt.offset, buckets.items.len);
                    const bavail = buckets.items.len - bskip;
                    const rows = if (stmt.limit) |lim| @min(lim, bavail) else bavail;
                    try aw.writer.print("OK cols=start_ts", .{});
                    for (stmt.projs) |pj| try aw.writer.print(",{s}", .{sqlProjName(pj)});
                    try aw.writer.print(" rows={d}{s}", .{ rows, mark });
                    for (buckets.items[bskip .. bskip + rows]) |bk| {
                        try aw.writer.print("\n{d}", .{bk.start_ts});
                        for (stmt.projs) |pj| try aw.writer.print(" {d}", .{sqlAggValue(bk.agg, pj)});
                    }
                    return aw.toOwnedSlice();
                }

                // 第61轮（查询性能）：`SELECT count(*) FROM t`（不带时间范围）直接用表计数（内存点 + 段点）—— O(1)
                // 不再扫全部点（1000 万点全表 count 原来 12.8ms，快路径 ~0.05ms）
                if (stmt.since == null and stmt.until == null and stmt.projs.len > 0 and vpred == null) {
                    var all_count = true;
                    for (stmt.projs) |pj| switch (pj) {
                        .agg => |ap| if (ap.fn_ != .count) {
                            all_count = false;
                        },
                        .star => {
                            all_count = false;
                        },
                    };
                    if (all_count) {
                        const tv = eng.getTable(stmt.table) orelse
                            return std.fmt.allocPrint(self.gpa, "ERR table_not_found table={s}", .{stmt.table});
                        var fast: engine_mod.Aggregate = .{};
                        fast.count = tv.rowCount() + tv.segPoints();
                        const one0: usize = @as(usize, 1) - @min(stmt.offset, @as(usize, 1)); // 第65轮：OFFSET
                        const rows0: usize = if (stmt.limit) |lim| @min(lim, one0) else one0;
                        try aw.writer.print("OK cols=", .{});
                        for (stmt.projs, 0..) |pj, i| {
                            if (i > 0) try aw.writer.print(",", .{});
                            try aw.writer.print("{s}", .{sqlProjName(pj)});
                        }
                        try aw.writer.print(" rows={d}{s}", .{ rows0, mark });
                        if (rows0 == 1) {
                            try aw.writer.print("\n", .{});
                            for (stmt.projs, 0..) |pj, i| {
                                if (i > 0) try aw.writer.print(" ", .{});
                                try aw.writer.print("{d}", .{sqlAggValue(fast, pj)});
                            }
                        }
                        return aw.toOwnedSlice();
                    }
                }

                var agg = eng.aggregateColFiltered(stmt.table, pcol, since, until, if (vpred) |*p| p else null, projsNeedBounds(stmt.projs)) orelse {
                    return std.fmt.allocPrint(self.gpa, "ERR table_not_found table={s}", .{stmt.table});
                };
                // 第77轮：twa(<col>) —— 单独逐点算（时间加权），既有聚合快路径不受影响
                if (projsNeedTwa(stmt.projs)) {
                    if (vpred != null)
                        return std.fmt.allocPrint(self.gpa, "ERR twa(…) 暂不支持值列过滤（请去掉 WHERE 里的数值列条件）", .{});
                    if (agg.count > 0) {
                        agg.twa = eng.aggregateColTwa(stmt.table, pcol, since, until) orelse
                            return std.fmt.allocPrint(self.gpa, "ERR table_not_found table={s}", .{stmt.table});
                    }
                }
                // 第71轮：count(distinct <col>) —— 单独走哈希去重（内存 ∝ 不重复值个数），既有聚合快路径不受影响
                if (projsNeedDistinct(stmt.projs)) {
                    if (vpred != null)
                        return std.fmt.allocPrint(self.gpa, "ERR count(distinct …) 暂不支持值列过滤（请去掉 WHERE 里的数值列条件）", .{});
                    var dset = std.AutoHashMap(u64, void).init(self.gpa);
                    defer dset.deinit();
                    const dres = eng.distinctColSet(stmt.table, pcol, since, until, &dset) catch |e| {
                        return std.fmt.allocPrint(self.gpa, "ERR count(distinct) 失败 table={s}：{s}", .{ stmt.table, @errorName(e) });
                    };
                    if (dres == null) return std.fmt.allocPrint(self.gpa, "ERR table_not_found table={s}", .{stmt.table});
                    agg.distinct_count = dset.count();
                }
                const one1: usize = @as(usize, 1) - @min(stmt.offset, @as(usize, 1)); // 第65轮：OFFSET
                const rows: usize = if (stmt.limit) |lim| @min(lim, one1) else one1;
                try aw.writer.print("OK cols=", .{});
                for (stmt.projs, 0..) |pj, i| {
                    if (i > 0) try aw.writer.print(",", .{});
                    try aw.writer.print("{s}", .{sqlProjName(pj)});
                }
                try aw.writer.print(" rows={d}{s}", .{ rows, mark });
                if (rows == 1) {
                    try aw.writer.print("\n", .{});
                    for (stmt.projs, 0..) |pj, i| {
                        if (i > 0) try aw.writer.print(" ", .{});
                        try aw.writer.print("{d}", .{sqlAggValue(agg, pj)});
                    }
                }
                return aw.toOwnedSlice();
            },
        }
    }

    fn handleInsert(self: *Node, line: []const u8) anyerror![]u8 {
        var it = std.mem.tokenizeAny(u8, line, " \t");
        _ = it.next(); // INSERT
        const second = it.next() orelse return self.simpleReply("ERR 用法：INSERT <table> <ts> <value> 或 INSERT INTO <table> VALUES (<ts>, <value>)");
        // 第53轮（SQL 子集）：INSERT INTO ... 走 SQL 解析
        if (std.ascii.eqlIgnoreCase(second, "INTO")) return self.handleSqlInsert(line);
        const table = second;
        const ts_text = it.next() orelse return self.simpleReply("ERR 用法：INSERT <table> <ts> <value>");
        const value_text = it.next() orelse return self.simpleReply("ERR 用法：INSERT <table> <ts> <value>");

        const ts = std.fmt.parseInt(i64, ts_text, 10) catch |e| {
            return std.fmt.allocPrint(self.gpa, "ERR 解析时间戳失败：{s}（{s}）", .{ ts_text, @errorName(e) });
        };
        const value = std.fmt.parseFloat(f64, value_text) catch |e| {
            return std.fmt.allocPrint(self.gpa, "ERR 解析数值失败：{s}（{s}）", .{ value_text, @errorName(e) });
        };

        switch (self.routeTable(table)) {
            .forward => |node_id| return self.forwardToNode(node_id, line),
            .no_vgroup => return std.fmt.allocPrint(self.gpa, "ERR no_vgroup table={s}（还没有 vgroup，先 CREATE_VGROUP）", .{table}),
            .no_leader => return std.fmt.allocPrint(self.gpa, "ERR no_leader table={s}（vgroup leader 尚未选出，稍后重试）", .{table}),
            .local => |g| {
                var bytes: std.ArrayList(u8) = .empty;
                defer bytes.deinit(self.gpa);
                engine_mod.encodeInsert(self.gpa, &bytes, table, ts, value) catch |e| {
                    return std.fmt.allocPrint(self.gpa, "ERR 编码写入失败：{s}", .{@errorName(e)});
                };
                return self.proposeAndWait(g, bytes.items, 3000);
            },
        }
    }

    /// 批量写入：`BATCH <table> <ts> <value> <ts> <value> ...`（一次 Raft 条目 = 一批点）
    fn handleBatch(self: *Node, line: []const u8) ![]u8 {
        var it = std.mem.tokenizeAny(u8, line, " \t\r\n");
        _ = it.next(); // BATCH
        const table = it.next() orelse return self.simpleReply("ERR 用法：BATCH <table> <ts> <value> ...");
        var pts: std.ArrayList(engine_mod.Point) = .empty;
        defer pts.deinit(self.gpa);

        while (it.next()) |ts_text| {
            const val_text = it.next() orelse {
                return std.fmt.allocPrint(self.gpa, "ERR BATCH 参数不成对（ts={s} 缺 value）", .{ts_text});
            };
            const ts = std.fmt.parseInt(i64, ts_text, 10) catch |e| {
                return std.fmt.allocPrint(self.gpa, "ERR BATCH 解析时间戳失败：{s}（{s}）", .{ ts_text, @errorName(e) });
            };
            const value = std.fmt.parseFloat(f64, val_text) catch |e| {
                return std.fmt.allocPrint(self.gpa, "ERR BATCH 解析数值失败：{s}（{s}）", .{ val_text, @errorName(e) });
            };
            if (pts.items.len >= engine_mod.max_batch_rows) {
                return std.fmt.allocPrint(self.gpa, "ERR BATCH 单批最多 {d} 行", .{engine_mod.max_batch_rows});
            }
            try pts.append(self.gpa, .{ .ts = ts, .value = value });
        }
        if (pts.items.len == 0) return self.simpleReply("ERR BATCH 至少要一行（BATCH <table> <ts> <value> ...）");

        switch (self.routeTable(table)) {
            .forward => |node_id| return self.forwardToNode(node_id, line),
            .no_vgroup => return std.fmt.allocPrint(self.gpa, "ERR no_vgroup table={s}（还没有 vgroup，先 CREATE_VGROUP）", .{table}),
            .no_leader => return std.fmt.allocPrint(self.gpa, "ERR no_leader table={s}（vgroup leader 尚未选出，稍后重试）", .{table}),
            .local => |g| {
                var bytes: std.ArrayList(u8) = .empty;
                defer bytes.deinit(self.gpa);
                engine_mod.encodeInsertBatch(self.gpa, &bytes, table, pts.items) catch |e| {
                    return std.fmt.allocPrint(self.gpa, "ERR 编码批量写入失败：{s}（{d} 行）", .{ @errorName(e), pts.items.len });
                };
                // 第43轮：时间戳等步长 → op_insert_batch_step（载荷减半）；只在 strict 下做（见 onIngestFrame）
                var packed_buf: std.ArrayList(u8) = .empty;
                defer packed_buf.deinit(self.gpa);
                const is_packed = if (self.wal_sync == .strict)
                    engine_mod.compactBatchCommand(self.gpa, &packed_buf, bytes.items) catch false
                else
                    false;
                return self.proposeAndWait(g, if (is_packed) packed_buf.items else bytes.items, 30000);
            },
        }
    }

    // ------------------------- 二进制批量写入（ingest 帧） -------------------------

    /// ingest 帧 payload = 引擎命令字节（op_insert / op_insert_batch）；
    /// 校验帧头拿表名路由，leader 本地直接把这段字节作为 Raft 命令提交（不再解码 / 重新编码）。
    fn onIngestFrame(self: *Node, data: []const u8) ![]u8 {
        if (data.len < 3) return self.simpleReply("ERR ingest 帧太短（缺命令头）");
        const op = data[0];
        if (op != engine_mod.op_insert and op != engine_mod.op_insert_batch and
            op != engine_mod.op_insert_batch_step and op != engine_mod.op_insert_batch_packed)
            return std.fmt.allocPrint(self.gpa, "ERR ingest 未知命令 op={d}", .{op});
        const nl = std.mem.readInt(u16, data[1..3], .little);
        if (nl == 0 or 3 + @as(usize, nl) > data.len) return self.simpleReply("ERR ingest 表名长度非法");
        const table = data[3 .. 3 + nl];

        switch (self.routeTable(table)) {
            .forward => |node_id| return self.forwardIngest(node_id, data),
            .no_vgroup => return std.fmt.allocPrint(self.gpa, "ERR no_vgroup table={s}（还没有 vgroup，先 CREATE_VGROUP）", .{table}),
            .no_leader => return std.fmt.allocPrint(self.gpa, "ERR no_leader table={s}（vgroup leader 尚未选出，稍后重试）", .{table}),
            .local => |g| {
                // 第43轮：载荷压缩只在 strict 下做（strict 撞盘带宽；window 是 CPU/锁瓶颈，压一遍反而慢）
                // 等步长的 op_insert_batch → op_insert_batch_step（16B/点 → 8B/点）再进 Raft/WAL
                if (op == engine_mod.op_insert_batch and self.wal_sync == .strict) {
                    var compact_buf: std.ArrayList(u8) = .empty;
                    defer compact_buf.deinit(self.gpa);
                    const did_pack = engine_mod.compactBatchCommand(self.gpa, &compact_buf, data) catch |e| blk: {
                        log.warn("节点 {d} 压缩批量命令失败（{d} 字节，按原命令进 Raft）：{s}", .{ self.id, data.len, @errorName(e) });
                        break :blk false;
                    };
                    if (did_pack) return self.proposeAndWait(g, compact_buf.items, 30000);
                }
                return self.proposeAndWait(g, data, 30000);
            },
        }
    }

    fn forwardIngest(self: *Node, node_id: NodeId, data: []const u8) ![]u8 {
        const addr_text = self.peerAddr(node_id) orelse {
            log.warn("节点 {d} 转发 ingest 失败：找不到节点 {d} 的地址", .{ self.id, node_id });
            return std.fmt.allocPrint(self.gpa, "ERR unknown_peer id={d}", .{node_id});
        };
        const hp = zzig.hostport.parse(addr_text) catch |e| {
            log.warn("节点 {d} 转发 ingest 失败：节点 {d} 地址 {s} 非法：{s}", .{ self.id, node_id, addr_text, @errorName(e) });
            return std.fmt.allocPrint(self.gpa, "ERR bad_peer_addr id={d}", .{node_id});
        };
        const cli = client_mod.Client.connect(self.gpa, self.io, hp.host, hp.port) catch |e| {
            log.warn("节点 {d} 转发 ingest 到节点 {d}（{s}）失败：{s}", .{ self.id, node_id, addr_text, @errorName(e) });
            return std.fmt.allocPrint(self.gpa, "ERR forward_failed to={d} err={s}", .{ node_id, @errorName(e) });
        };
        defer cli.close();
        return cli.callKind(.ingest, data) catch |e| {
            log.warn("节点 {d} 转发 ingest 到节点 {d}（{s}）等待回包失败：{s}", .{ self.id, node_id, addr_text, @errorName(e) });
            return std.fmt.allocPrint(self.gpa, "ERR forward_failed to={d} err={s}", .{ node_id, @errorName(e) });
        };
    }

    fn handleAgg(self: *Node, line: []const u8) ![]u8 {
        var it = std.mem.tokenizeAny(u8, line, " \t");
        _ = it.next(); // AGG
        const table = it.next() orelse return self.simpleReply("ERR 用法：AGG <table> <since_ts> <until_ts> [window_ms]");
        const since_text = it.next() orelse return self.simpleReply("ERR 用法：AGG <table> <since_ts> <until_ts> [window_ms]");
        const until_text = it.next() orelse return self.simpleReply("ERR 用法：AGG <table> <since_ts> <until_ts> [window_ms]");
        const window_text = it.next(); // 第47轮：可选窗口（INTERVAL 聚合）
        const since = std.fmt.parseInt(i64, since_text, 10) catch |e| {
            return std.fmt.allocPrint(self.gpa, "ERR 解析 since_ts 失败：{s}（{s}）", .{ since_text, @errorName(e) });
        };
        const until = std.fmt.parseInt(i64, until_text, 10) catch |e| {
            return std.fmt.allocPrint(self.gpa, "ERR 解析 until_ts 失败：{s}（{s}）", .{ until_text, @errorName(e) });
        };

        switch (self.routeTableRead(table)) {
            .forward => |node_id| return self.forwardToNode(node_id, line),
            .no_vgroup => return std.fmt.allocPrint(self.gpa, "ERR no_vgroup table={s}", .{table}),
            .no_leader => return std.fmt.allocPrint(self.gpa, "ERR no_leader table={s}", .{table}),
            .local => |g| {
                if (!self.followerLeaseReady(g)) {
                    if (self.groupLeaderId(g)) |lid| return self.forwardToNode(lid, line);
                    return std.fmt.allocPrint(self.gpa, "ERR no_leader table={s}", .{table});
                }
                self.mutex.lockUncancelable(self.io);
                defer self.mutex.unlock(self.io);
                const mark = self.readServedMark(g);
                const eng = switch (g.app) {
                    .data => |*e| e,
                    else => return self.simpleReply("ERR 目标组不是数据组"),
                };
                if (window_text) |wt| {
                    // 第47轮（INTERVAL）：按窗口分桶聚合，逐桶一行输出
                    const window = std.fmt.parseInt(i64, wt, 10) catch |e| {
                        return std.fmt.allocPrint(self.gpa, "ERR 解析 window_ms 失败：{s}（{s}）", .{ wt, @errorName(e) });
                    };
                    if (window <= 0) return self.simpleReply("ERR window_ms 必须大于 0");
                    var buckets: std.ArrayList(engine_mod.Bucket) = .empty;
                    defer buckets.deinit(self.gpa);
                    const res = eng.aggregateWindowed(table, since, until, window, &buckets) catch |e| {
                        return std.fmt.allocPrint(self.gpa, "ERR 时间窗聚合失败 table={s} window={d}：{s}", .{ table, window, @errorName(e) });
                    };
                    if (res == null) {
                        return std.fmt.allocPrint(self.gpa, "ERR table_not_found table={s}", .{table});
                    }
                    var aw: std.Io.Writer.Allocating = .init(self.gpa);
                    errdefer aw.deinit();
                    try aw.writer.print("OK table={s} window={d} buckets={d}{s}", .{ table, window, buckets.items.len, mark });
                    for (buckets.items) |bk| {
                        try aw.writer.print("\nstart={d} count={d} sum={d} avg={d} min={d} max={d} first_ts={d} last_ts={d}", .{
                            bk.start_ts, bk.agg.count, bk.agg.sum, bk.agg.avg, bk.agg.min, bk.agg.max, bk.agg.first_ts, bk.agg.last_ts,
                        });
                    }
                    return aw.toOwnedSlice();
                }
                const agg = eng.aggregate(table, since, until) orelse {
                    return std.fmt.allocPrint(self.gpa, "ERR table_not_found table={s}", .{table});
                };
                return std.fmt.allocPrint(
                    self.gpa,
                    "OK table={s} count={d} sum={d} avg={d} min={d} max={d} first_ts={d} last_ts={d}{s}",
                    .{ table, agg.count, agg.sum, agg.avg, agg.min, agg.max, agg.first_ts, agg.last_ts, mark },
                );
            },
        }
    }

    fn handleQuery(self: *Node, line: []const u8) ![]u8 {
        var it = std.mem.tokenizeAny(u8, line, " \t");
        _ = it.next(); // QUERY
        const table = it.next() orelse return self.simpleReply("ERR 用法：QUERY <table> <since_ts> <until_ts> [limit]");
        const since_text = it.next() orelse return self.simpleReply("ERR 用法：QUERY <table> <since_ts> <until_ts> [limit]");
        const until_text = it.next() orelse return self.simpleReply("ERR 用法：QUERY <table> <since_ts> <until_ts> [limit]");
        const since = std.fmt.parseInt(i64, since_text, 10) catch |e| {
            return std.fmt.allocPrint(self.gpa, "ERR 解析 since_ts 失败：{s}（{s}）", .{ since_text, @errorName(e) });
        };
        const until = std.fmt.parseInt(i64, until_text, 10) catch |e| {
            return std.fmt.allocPrint(self.gpa, "ERR 解析 until_ts 失败：{s}（{s}）", .{ until_text, @errorName(e) });
        };
        const limit: usize = blk: {
            if (it.next()) |lim_text| {
                break :blk std.fmt.parseInt(usize, lim_text, 10) catch 100;
            }
            break :blk 100;
        };

        switch (self.routeTableRead(table)) {
            .forward => |node_id| return self.forwardToNode(node_id, line),
            .no_vgroup => return std.fmt.allocPrint(self.gpa, "ERR no_vgroup table={s}", .{table}),
            .no_leader => return std.fmt.allocPrint(self.gpa, "ERR no_leader table={s}", .{table}),
            .local => |g| {
                if (!self.followerLeaseReady(g)) {
                    if (self.groupLeaderId(g)) |lid| return self.forwardToNode(lid, line);
                    return std.fmt.allocPrint(self.gpa, "ERR no_leader table={s}", .{table});
                }
                self.mutex.lockUncancelable(self.io);
                defer self.mutex.unlock(self.io);
                const mark = self.readServedMark(g);
                const eng = switch (g.app) {
                    .data => |*e| e,
                    else => return self.simpleReply("ERR 目标组不是数据组"),
                };
                var got: std.ArrayList(engine_mod.Point) = .empty;
                defer got.deinit(self.gpa);
                const added = (eng.appendRange(table, since, until, limit, &got) catch |e| {
                    return std.fmt.allocPrint(self.gpa, "ERR 查询失败 table={s}：{s}", .{ table, @errorName(e) });
                }) orelse {
                    return std.fmt.allocPrint(self.gpa, "ERR table_not_found table={s}", .{table});
                };
                var aw: std.Io.Writer.Allocating = .init(self.gpa);
                errdefer aw.deinit();
                try aw.writer.print("OK n={d}{s}", .{ added, mark });
                for (got.items) |p| try aw.writer.print("\n{d} {d}", .{ p.ts, p.value });
                return aw.toOwnedSlice();
            },
        }
    }

    /// 第49轮（SST 落盘）：`FLUSH_SST <table> <cutoff_ts>` —— 把最后一点 < cutoff 的块落成一个段文件
    /// 并从内存移除（本地操作，不写 Raft：逻辑数据未变，只是本节点内存/盘上的存放方式）；
    /// 快照会带上段内容（writeSnapshot），因此主从切换/重启不丢数据。
    fn handleFlushSst(self: *Node, line: []const u8) ![]u8 {
        var it = std.mem.tokenizeAny(u8, line, " \t");
        _ = it.next(); // FLUSH_SST
        const table = it.next() orelse return self.simpleReply("ERR 用法：FLUSH_SST <table> <cutoff_ts>");
        const cutoff_text = it.next() orelse return self.simpleReply("ERR 用法：FLUSH_SST <table> <cutoff_ts>");
        const cutoff = std.fmt.parseInt(i64, cutoff_text, 10) catch |e| {
            return std.fmt.allocPrint(self.gpa, "ERR 解析 cutoff_ts 失败：{s}（{s}）", .{ cutoff_text, @errorName(e) });
        };
        switch (self.routeTable(table)) {
            .forward => |node_id| return self.forwardToNode(node_id, line),
            .no_vgroup => return std.fmt.allocPrint(self.gpa, "ERR no_vgroup table={s}", .{table}),
            .no_leader => return std.fmt.allocPrint(self.gpa, "ERR no_leader table={s}", .{table}),
            .local => |g| {
                self.mutex.lockUncancelable(self.io);
                defer self.mutex.unlock(self.io);
                const eng = switch (g.app) {
                    .data => |*e| e,
                    else => return self.simpleReply("ERR 目标组不是数据组"),
                };
                const res = eng.flushToSegment(table, cutoff) catch |e| {
                    return std.fmt.allocPrint(self.gpa, "ERR 落盘段失败 table={s} cutoff={d}：{s}", .{ table, cutoff, @errorName(e) });
                };
                if (res == null) {
                    return std.fmt.allocPrint(self.gpa, "ERR table_not_found table={s}", .{table});
                }
                const t = eng.getTable(table).?;
                return std.fmt.allocPrint(self.gpa, "OK table={s} flushed={d} mem_rows={d} segs={d} seg_points={d}", .{
                    table, res.?, t.rowCount(), t.segments.items.len, t.segPoints(),
                });
            },
        }
    }

    /// 第54轮（follower read / lease）：`READ_INDEX <group_id>` —— 本节点是该组 leader 时回自己的提交下标，
    /// 供 follower 等本地 apply 追平后做本地读（ReadIndex 语义的最小版）。
    fn handleReadIndex(self: *Node, line: []const u8) ![]u8 {
        var it = std.mem.tokenizeAny(u8, line, " \t");
        _ = it.next(); // READ_INDEX
        const gid_text = it.next() orelse return self.simpleReply("ERR 用法：READ_INDEX <group_id>");
        const gid = std.fmt.parseInt(u32, gid_text, 10) catch |e| {
            return std.fmt.allocPrint(self.gpa, "ERR 解析 group_id 失败：{s}（{s}）", .{ gid_text, @errorName(e) });
        };
        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const g = self.findGroup(gid) orelse return std.fmt.allocPrint(self.gpa, "ERR group_not_found group={d}", .{gid});
        if (g.app != .data) return std.fmt.allocPrint(self.gpa, "ERR group {d} 不是数据组", .{gid});
        if (g.raft.role != .leader) {
            return std.fmt.allocPrint(self.gpa, "ERR not_leader group={d} role={s} leader={d}", .{ gid, g.raft.role.name(), g.raft.leader_id orelse 0 });
        }
        // 第55轮（leader lease）：租约失效的 leader（被分区隔离的旧主）不得应答 READ_INDEX，
        // 否则它会按旧的 commit_index 骗到 follower 本地读（读到旧值）→ 让读者走回退（转发 leader 读）
        const lease_ms = g.raft.leaseMs();
        const now = nowMs(self.io);
        if (!g.raft.leaderLeaseValid(now, lease_ms)) {
            log.warn("节点 {d} READ_INDEX 拒答：组 {d} 虽 role=leader 但租约失效（最近 {d}ms 内未收到多数派回包，term={d}）", .{ self.id, gid, lease_ms, g.raft.term });
            return std.fmt.allocPrint(self.gpa, "ERR not_leader group={d} reason=lease_expired term={d} lease_ms={d}", .{ gid, g.raft.term, lease_ms });
        }
        return std.fmt.allocPrint(self.gpa, "OK group={d} commit={d} applied={d}", .{ gid, g.raft.commit_index, g.raft.last_applied });
    }

    /// 第48轮（时间分区）：`SHOW_PARTITIONS <table> <partition_ms>` —— 逐分区列出点数与时间范围
    fn handleShowPartitions(self: *Node, line: []const u8) ![]u8 {
        var it = std.mem.tokenizeAny(u8, line, " \t");
        _ = it.next(); // SHOW_PARTITIONS
        const table = it.next() orelse return self.simpleReply("ERR 用法：SHOW_PARTITIONS <table> <partition_ms>");
        const pm_text = it.next() orelse return self.simpleReply("ERR 用法：SHOW_PARTITIONS <table> <partition_ms>");
        const partition_ms = std.fmt.parseInt(i64, pm_text, 10) catch |e| {
            return std.fmt.allocPrint(self.gpa, "ERR 解析 partition_ms 失败：{s}（{s}）", .{ pm_text, @errorName(e) });
        };
        if (partition_ms <= 0) return self.simpleReply("ERR partition_ms 必须大于 0");
        switch (self.routeTableRead(table)) {
            .forward => |node_id| return self.forwardToNode(node_id, line),
            .no_vgroup => return std.fmt.allocPrint(self.gpa, "ERR no_vgroup table={s}", .{table}),
            .no_leader => return std.fmt.allocPrint(self.gpa, "ERR no_leader table={s}", .{table}),
            .local => |g| {
                if (!self.followerLeaseReady(g)) {
                    if (self.groupLeaderId(g)) |lid| return self.forwardToNode(lid, line);
                    return std.fmt.allocPrint(self.gpa, "ERR no_leader table={s}", .{table});
                }
                self.mutex.lockUncancelable(self.io);
                defer self.mutex.unlock(self.io);
                const mark = self.readServedMark(g);
                const eng = switch (g.app) {
                    .data => |*e| e,
                    else => return self.simpleReply("ERR 目标组不是数据组"),
                };
                var parts: std.ArrayList(engine_mod.Partition) = .empty;
                defer parts.deinit(self.gpa);
                const res = eng.listPartitions(table, partition_ms, &parts) catch |e| {
                    return std.fmt.allocPrint(self.gpa, "ERR 列分区失败 table={s} partition_ms={d}：{s}", .{ table, partition_ms, @errorName(e) });
                };
                if (res == null) {
                    return std.fmt.allocPrint(self.gpa, "ERR table_not_found table={s}", .{table});
                }
                var aw: std.Io.Writer.Allocating = .init(self.gpa);
                errdefer aw.deinit();
                try aw.writer.print("OK table={s} partition_ms={d} partitions={d}{s}", .{ table, partition_ms, parts.items.len, mark });
                for (parts.items) |pt| {
                    try aw.writer.print("\nstart={d} end={d} points={d} min_ts={d} max_ts={d}", .{
                        pt.start_ts, pt.end_ts, pt.points, pt.min_ts, pt.max_ts,
                    });
                }
                return aw.toOwnedSlice();
            },
        }
    }

    /// 第48轮（分区级 TTL）：`DROP_PART_BEFORE <table> <partition_ms> <cutoff_ts>` ——
    /// cutoff 先对齐到分区起点，只删整个已过期分区（走 Raft）
    fn handleDropPartBefore(self: *Node, line: []const u8) ![]u8 {
        var it = std.mem.tokenizeAny(u8, line, " \t");
        _ = it.next(); // DROP_PART_BEFORE
        const table = it.next() orelse return self.simpleReply("ERR 用法：DROP_PART_BEFORE <table> <partition_ms> <cutoff_ts>");
        const pm_text = it.next() orelse return self.simpleReply("ERR 用法：DROP_PART_BEFORE <table> <partition_ms> <cutoff_ts>");
        const cutoff_text = it.next() orelse return self.simpleReply("ERR 用法：DROP_PART_BEFORE <table> <partition_ms> <cutoff_ts>");
        const partition_ms = std.fmt.parseInt(i64, pm_text, 10) catch |e| {
            return std.fmt.allocPrint(self.gpa, "ERR 解析 partition_ms 失败：{s}（{s}）", .{ pm_text, @errorName(e) });
        };
        if (partition_ms <= 0) return self.simpleReply("ERR partition_ms 必须大于 0");
        const cutoff = std.fmt.parseInt(i64, cutoff_text, 10) catch |e| {
            return std.fmt.allocPrint(self.gpa, "ERR 解析 cutoff_ts 失败：{s}（{s}）", .{ cutoff_text, @errorName(e) });
        };
        const aligned = engine_mod.Engine.alignPartitionCutoff(partition_ms, cutoff);
        switch (self.routeTable(table)) {
            .forward => |node_id| return self.forwardToNode(node_id, line),
            .no_vgroup => return std.fmt.allocPrint(self.gpa, "ERR no_vgroup table={s}", .{table}),
            .no_leader => return std.fmt.allocPrint(self.gpa, "ERR no_leader table={s}", .{table}),
            .local => |g| {
                var buf: std.ArrayList(u8) = .empty;
                defer buf.deinit(self.gpa);
                engine_mod.encodeDropBefore(self.gpa, &buf, table, aligned) catch |e| {
                    return std.fmt.allocPrint(self.gpa, "ERR 编码分区删除命令失败 table={s}：{s}", .{ table, @errorName(e) });
                };
                return self.proposeAndWait(g, buf.items, 30000);
            },
        }
    }

    /// 第45轮（TTL / 保留期）：`DROP_BEFORE <table> <cutoff_ts>` —— 删掉 ts < cutoff 的点（经 Raft 复制）
    fn handleDropBefore(self: *Node, line: []const u8) ![]u8 {
        var it = std.mem.tokenizeAny(u8, line, " \t");
        _ = it.next(); // DROP_BEFORE
        const table = it.next() orelse return self.simpleReply("ERR 用法：DROP_BEFORE <table> <cutoff_ts>");
        const cutoff_text = it.next() orelse return self.simpleReply("ERR 用法：DROP_BEFORE <table> <cutoff_ts>");
        const cutoff = std.fmt.parseInt(i64, cutoff_text, 10) catch |e| {
            return std.fmt.allocPrint(self.gpa, "ERR 解析 cutoff_ts 失败：{s}（{s}）", .{ cutoff_text, @errorName(e) });
        };
        switch (self.routeTable(table)) {
            .forward => |node_id| return self.forwardToNode(node_id, line),
            .no_vgroup => return std.fmt.allocPrint(self.gpa, "ERR no_vgroup table={s}", .{table}),
            .no_leader => return std.fmt.allocPrint(self.gpa, "ERR no_leader table={s}", .{table}),
            .local => |g| {
                var buf: std.ArrayList(u8) = .empty;
                defer buf.deinit(self.gpa);
                engine_mod.encodeDropBefore(self.gpa, &buf, table, cutoff) catch |e| {
                    return std.fmt.allocPrint(self.gpa, "ERR 编码 TTL 删除命令失败 table={s}：{s}", .{ table, @errorName(e) });
                };
                return self.proposeAndWait(g, buf.items, 30000);
            },
        }
    }

    /// 第45轮：`DROP_TABLE <table>` —— 删整张表（经 Raft 复制）
    fn handleDropTable(self: *Node, line: []const u8) ![]u8 {
        var it = std.mem.tokenizeAny(u8, line, " \t");
        _ = it.next(); // DROP_TABLE
        const table = it.next() orelse return self.simpleReply("ERR 用法：DROP_TABLE <table>");
        switch (self.routeTable(table)) {
            .forward => |node_id| return self.forwardToNode(node_id, line),
            .no_vgroup => return std.fmt.allocPrint(self.gpa, "ERR no_vgroup table={s}", .{table}),
            .no_leader => return std.fmt.allocPrint(self.gpa, "ERR no_leader table={s}", .{table}),
            .local => |g| {
                var buf: std.ArrayList(u8) = .empty;
                defer buf.deinit(self.gpa);
                engine_mod.encodeDropTable(self.gpa, &buf, table) catch |e| {
                    return std.fmt.allocPrint(self.gpa, "ERR 编码删表命令失败 table={s}：{s}", .{ table, @errorName(e) });
                };
                return self.proposeAndWait(g, buf.items, 30000);
            },
        }
    }

    fn handleShowTables(self: *Node, line: []const u8) ![]u8 {
        var it = std.mem.tokenizeAny(u8, line, " \t");
        _ = it.next(); // SHOW_TABLES
        const gid_text = it.next() orelse return self.simpleReply("ERR 用法：SHOW_TABLES <group_id>");
        const gid = std.fmt.parseInt(u32, gid_text, 10) catch |e| {
            return std.fmt.allocPrint(self.gpa, "ERR 解析 group_id 失败：{s}（{s}）", .{ gid_text, @errorName(e) });
        };

        self.mutex.lockUncancelable(self.io);
        defer self.mutex.unlock(self.io);
        const g = self.findGroup(gid) orelse {
            return std.fmt.allocPrint(self.gpa, "ERR group_not_found group={d}", .{gid});
        };
        const eng = switch (g.app) {
            .data => |*e| e,
            else => return std.fmt.allocPrint(self.gpa, "ERR group {d} 不是数据组", .{gid}),
        };
        var aw: std.Io.Writer.Allocating = .init(self.gpa);
        errdefer aw.deinit();
        // 第57轮（超级表）：子表（hidden）不单独列出；超级表单独一行（列/tag 数）
        var shown: usize = 0;
        for (eng.order.items) |t| {
            if (!t.hidden) shown += 1;
        }
        shown += eng.stables.count();
        try aw.writer.print("OK {d}", .{shown});
        var sit = eng.stables.iterator();
        while (sit.next()) |en| {
            const st = en.value_ptr.*;
            try aw.writer.print("\n{s} stable cols={d} tags={d} subtables={d}", .{ st.name, st.ncols, st.ntags, st.children.items.len });
        }
        for (eng.order.items) |t| {
            if (t.hidden) continue;
            try aw.writer.print("\n{s} rows={d} mem_rows={d} segs={d}", .{ t.name, t.rowCount() + t.segPoints(), t.rowCount(), t.segments.items.len });
        }
        return aw.toOwnedSlice();
    }

    /// 第76轮（SLIDING）：滑动窗口聚合 —— 窗口长度 `w`、步长 `sl`（`0 < sl < w`），
    /// 第 k 个窗口 = `[bs, bs + w - 1]`，`bs = base + k*sl`（对齐基准 base = `WHERE ts >= X` 的 X，
    /// 没写下界时用**第一个数据点**——否则 1e12 级毫秒时间戳会生成天文数字个窗口）。
    /// 每个窗口复用既有 `aggregateColFiltered`（块/段/帧/子块摘要照样生效）；
    /// 输出与 INTERVAL 同形（`OK cols=start_ts,…` + 每窗口一行），`OFFSET / LIMIT` 作用在这些窗口上。
    /// 有 `FILL(...)` 时交给 `writeFilledBuckets`（步长 = `sl`）。
    fn handleSqlSliding(
        self: *Node,
        aw: *std.Io.Writer.Allocating,
        stmt: *const sql_mod.Stmt,
        eng: *engine_mod.Engine,
        pcol: u8,
        since_opt: ?i64,
        until_opt: ?i64,
        w: i64,
        sl: i64,
        vpred: ?*const engine_mod.Engine.ValPred,
        mark: []const u8,
    ) ![]u8 {
        const need_bounds = projsNeedBounds(stmt.projs);
        // 数据范围：整段聚合一次拿 first_ts / last_ts（也顺手拿到总数）
        const whole = eng.aggregateColFiltered(stmt.table, pcol, since_opt orelse std.math.minInt(i64), until_opt orelse std.math.maxInt(i64), vpred, false) orelse
            return std.fmt.allocPrint(self.gpa, "ERR table_not_found table={s}", .{stmt.table});
        if (whole.count == 0) {
            try aw.writer.print("OK cols=start_ts", .{});
            for (stmt.projs) |pj| try aw.writer.print(",{s}", .{sqlProjName(pj)});
            try aw.writer.print(" rows=0{s}", .{mark});
            return aw.toOwnedSlice();
        }
        const base: i64 = since_opt orelse whole.first_ts;
        const last: i64 = if (until_opt) |u| @min(u, whole.last_ts) else whole.last_ts;
        if (last < base) {
            try aw.writer.print("OK cols=start_ts", .{});
            for (stmt.projs) |pj| try aw.writer.print(",{s}", .{sqlProjName(pj)});
            try aw.writer.print(" rows=0{s}", .{mark});
            return aw.toOwnedSlice();
        }
        const n_all: i128 = @divTrunc(@as(i128, last) - @as(i128, base), @as(i128, sl)) + 1;
        if (n_all > 1_000_000)
            return std.fmt.allocPrint(self.gpa, "ERR SLIDING 会生成 {d} 个窗口（超过 100 万上限），请加 WHERE 收窄时间范围或加大 SLIDING", .{n_all});

        var buckets: std.ArrayList(engine_mod.Bucket) = .empty;
        defer buckets.deinit(self.gpa);
        var k: i128 = 0;
        while (k < n_all) : (k += 1) {
            const bs_i: i128 = @as(i128, base) + k * @as(i128, sl);
            const be_i: i128 = bs_i + @as(i128, w) - 1;
            const bs: i64 = std.math.cast(i64, bs_i) orelse break;
            const be_raw: i64 = std.math.cast(i64, be_i) orelse std.math.maxInt(i64);
            // 窗口右端不能越过查询上界（否则窗口内会算进 WHERE 之外的点，实测踩过）
            const be: i64 = if (until_opt) |u| @min(be_raw, u) else be_raw;
            const a = eng.aggregateColFiltered(stmt.table, pcol, bs, be, vpred, need_bounds) orelse continue;
            if (a.count == 0) continue;
            try buckets.append(self.gpa, .{ .start_ts = bs, .agg = a });
        }
        // 有 FILL：补齐空窗口（步长 = sl）
        if (stmt.fill) |fm| {
            if (fm != .none) {
                if (stmt.order_desc)
                    return std.fmt.allocPrint(self.gpa, "ERR FILL 暂不支持 ORDER BY ts DESC（请去掉 DESC 或去掉 FILL）", .{});
                return self.writeFilledBuckets(aw, stmt, buckets.items, sl, mark);
            }
        }
        if (stmt.order_desc) std.mem.reverse(engine_mod.Bucket, buckets.items);
        const bskip = @min(stmt.offset, buckets.items.len);
        const bavail = buckets.items.len - bskip;
        const rows = if (stmt.limit) |lim| @min(lim, bavail) else bavail;
        try aw.writer.print("OK cols=start_ts", .{});
        for (stmt.projs) |pj| try aw.writer.print(",{s}", .{sqlProjName(pj)});
        try aw.writer.print(" rows={d}{s}", .{ rows, mark });
        for (buckets.items[bskip .. bskip + rows]) |bk| {
            try aw.writer.print("\n{d}", .{bk.start_ts});
            for (stmt.projs) |pj| try aw.writer.print(" {d}", .{sqlAggValue(bk.agg, pj)});
        }
        return aw.toOwnedSlice();
    }

    /// 第75轮（FILL）：把窗口桶按「第一个非空桶 → 最后一个非空桶」补齐（步长 = window），
    /// 空桶按 FILL 策略填；`OFFSET / LIMIT` 作用在**补齐后的桶序列**上。
    /// 注：起点取第一个非空桶（不是 since/0）—— 否则不加 WHERE 的 1e12 级时间戳会生成十亿个空桶。
    fn writeFilledBuckets(
        self: *Node,
        aw: *std.Io.Writer.Allocating,
        stmt: *const sql_mod.Stmt,
        buckets: []const engine_mod.Bucket,
        w: i64,
        mark: []const u8,
    ) ![]u8 {
        const fm = stmt.fill.?;
        if (buckets.len == 0) {
            try aw.writer.print("OK cols=start_ts", .{});
            for (stmt.projs) |pj| try aw.writer.print(",{s}", .{sqlProjName(pj)});
            try aw.writer.print(" rows=0{s}", .{mark});
            return aw.toOwnedSlice();
        }
        const first_bs = buckets[0].start_ts;
        const last_bs = buckets[buckets.len - 1].start_ts;
        if (last_bs < first_bs or w <= 0) return self.simpleReply("ERR FILL 内部状态异常（桶未按时间升序）");
        const n_all: usize = @intCast(@divTrunc(last_bs - first_bs, w) + 1);
        if (n_all > 1_000_000)
            return std.fmt.allocPrint(self.gpa, "ERR FILL 会生成 {d} 个桶（超过 100 万上限），请加 WHERE 收窄时间范围或换个更大的 INTERVAL", .{n_all});
        const skip = @min(stmt.offset, n_all);
        const avail = n_all - skip;
        const rows = if (stmt.limit) |lim| @min(lim, avail) else avail;
        try aw.writer.print("OK cols=start_ts", .{});
        for (stmt.projs) |pj| try aw.writer.print(",{s}", .{sqlProjName(pj)});
        try aw.writer.print(" rows={d}{s}", .{ rows, mark });

        const m = stmt.projs.len;
        const prev_vals = try self.gpa.alloc(f64, m);
        defer self.gpa.free(prev_vals);
        var prev_bs: i64 = 0;
        var have_prev = false;
        var idx: usize = 0;
        var printed: usize = 0;
        var k: usize = 0;
        while (k < n_all) : (k += 1) {
            const bs = first_bs + @as(i64, @intCast(k)) * w;
            const hit = idx < buckets.len and buckets[idx].start_ts == bs;
            if (hit) {
                for (stmt.projs, 0..) |pj, pi| prev_vals[pi] = sqlAggValue(buckets[idx].agg, pj);
                prev_bs = bs;
                have_prev = true;
                if (k >= skip and printed < rows) {
                    try aw.writer.print("\n{d}", .{bs});
                    for (stmt.projs) |pj| try aw.writer.print(" {d}", .{sqlAggValue(buckets[idx].agg, pj)});
                    printed += 1;
                }
                idx += 1;
                continue;
            }
            if (k < skip or printed >= rows) continue;
            try aw.writer.print("\n{d}", .{bs});
            switch (fm) {
                .none => {},
                .null_ => for (stmt.projs) |_| try aw.writer.print(" NULL", .{}),
                .value => |x| for (stmt.projs) |_| try aw.writer.print(" {d}", .{x}),
                .prev => for (stmt.projs, 0..) |_, pi| {
                    if (have_prev) try aw.writer.print(" {d}", .{prev_vals[pi]}) else try aw.writer.print(" NULL", .{});
                },
                .linear => {
                    const next_ok = idx < buckets.len;
                    for (stmt.projs, 0..) |pj, pi| {
                        if (!have_prev or !next_ok) {
                            try aw.writer.print(" NULL", .{});
                            continue;
                        }
                        const nv = sqlAggValue(buckets[idx].agg, pj);
                        const nbs = buckets[idx].start_ts;
                        const span: f64 = @floatFromInt(nbs - prev_bs);
                        const t: f64 = @as(f64, @floatFromInt(bs - prev_bs)) / span;
                        try aw.writer.print(" {d}", .{prev_vals[pi] + (nv - prev_vals[pi]) * t});
                    }
                },
            }
            printed += 1;
        }
        return aw.toOwnedSlice();
    }

    fn simpleReply(self: *Node, text: []const u8) ![]u8 {
        return self.gpa.dupe(u8, text);
    }
};

// ------------------------- 工具函数 -------------------------

/// 从文本回包里抠 `key=value` 的 value（到空格/换行止）
fn replyField(reply: []const u8, comptime key: []const u8) ?[]const u8 {
    const idx = std.mem.indexOf(u8, reply, key) orelse return null;
    const start = idx + key.len;
    var end = start;
    while (end < reply.len and reply[end] != ' ' and reply[end] != '\n' and reply[end] != '\r') end += 1;
    return reply[start..end];
}

/// 第53轮（SQL 子集）：投影项的输出列名（聚合函数名；`*` 不会走到这里，但给出合理值）
/// 第66轮：投影里是否要 first/last 的**值** —— 有则聚合必须带首末值（段级/帧级摘要快路径要跳过）
fn projsNeedBounds(projs: []const sql_mod.Proj) bool {
    for (projs) |pj| switch (pj) {
        .agg => |ap| if (ap.fn_ == .first or ap.fn_ == .last or ap.fn_ == .stddev) return true, // 第66/68轮
        .star => {},
    };
    return false;
}

/// 第77轮：投影里是否有 `twa(<col>)`（要另做一次逐点时间加权）
fn projsNeedTwa(projs: []const sql_mod.Proj) bool {
    for (projs) |pj| switch (pj) {
        .agg => |ap| if (ap.fn_ == .twa) return true,
        .star => {},
    };
    return false;
}

/// 第71轮：投影里是否有 `count(distinct <col>)`（要另做一次哈希去重）
fn projsNeedDistinct(projs: []const sql_mod.Proj) bool {
    for (projs) |pj| switch (pj) {
        .agg => |ap| if (ap.fn_ == .count_distinct) return true,
        .star => {},
    };
    return false;
}

fn sqlProjName(pj: sql_mod.Proj) []const u8 {
    return switch (pj) {
        .star => "ts,value",
        .agg => |a| sql_mod.aggName(a.fn_),
    };
}

/// 第53轮（SQL 子集）：把聚合结果按投影项取值（count 转 f64，输出统一 `{d}`）
fn sqlAggValue(agg: engine_mod.Aggregate, pj: sql_mod.Proj) f64 {
    return switch (pj) {
        .star => 0,
        .agg => |a| switch (a.fn_) {
            .count => @floatFromInt(agg.count),
            .sum => agg.sum,
            .avg => agg.avg,
            .min => agg.min,
            .max => agg.max,
            .first => agg.first_val, // 第66轮：最早时间点处的值
            .last => agg.last_val,
            .stddev => agg.stddev, // 第68轮
            .count_distinct => @floatFromInt(agg.distinct_count), // 第71轮
            .twa => agg.twa, // 第77轮：时间加权平均
        },
    };
}

/// 取当前时间（毫秒）；时间源复用 `zzig.compat.milliTimestamp()`
pub fn nowMs(_: std.Io) u64 {
    const ms = zzig.compat.milliTimestamp();
    return if (ms > 0) @intCast(ms) else 0;
}

/// "127.0.0.1:7301" / "[::1]:7302" → IpAddress（解析复用 `zzig.hostport`）
pub fn parseListenAddr(text: []const u8) !std.Io.net.IpAddress {
    return zzig.hostport.toIpAddress(text);
}

/// 监听端口 0 时，从 Socket 地址里回读实际绑定的地址
fn listenAddr(listener: *const std.Io.net.Server, requested: std.Io.net.IpAddress) std.Io.net.IpAddress {
    const actual = listener.socket.address;
    if (requested.getPort() != 0) return requested;
    return actual;
}

/// 短连接客户端命令的 connect 超时（ms）与轮询间隔（ms）
const client_connect_timeout_ms: u32 = 3000;
const client_connect_poll_ms: u64 = 5;

/// 发一条客户端命令并读回包（短连接；CLI / 节点间转发 / 集成测试共用）
pub fn clientCall(gpa: std.mem.Allocator, io: std.Io, addr_text: []const u8, cmd: []const u8) ![]u8 {
    const hp = try zzig.hostport.parse(addr_text);
    const stream = try zzig.connect.tcpWithTimeout(io, gpa, hp.host, hp.port, client_connect_timeout_ms, client_connect_poll_ms);
    defer stream.close(io);

    const conn = try gpa.create(net.Conn);
    defer gpa.destroy(conn);
    conn.init(gpa, io, stream);

    try conn.writeFrame(.client_request, cmd);
    var frame = (try conn.readFrame()) orelse return error.ConnectionClosed;
    defer frame.deinit();
    if (frame.kind != .client_reply) return error.UnexpectedFrame;
    return gpa.dupe(u8, frame.payload());
}

test "第60轮 tag LIKE 匹配：% 任意长度、_ 单字符、其余精确（含空串/多通配）" {
    // 前缀 / 后缀 / 包含
    try std.testing.expect(Node.likeMatch("h1", "h%"));
    try std.testing.expect(Node.likeMatch("h1", "%1"));
    try std.testing.expect(Node.likeMatch("h1", "%h%"));
    try std.testing.expect(Node.likeMatch("h1", "%"));
    try std.testing.expect(!Node.likeMatch("h1", "i%"));
    try std.testing.expect(!Node.likeMatch("h1", "%2"));
    // 精确（无通配符）
    try std.testing.expect(Node.likeMatch("h1", "h1"));
    try std.testing.expect(!Node.likeMatch("h1", "h"));
    try std.testing.expect(!Node.likeMatch("h1", "h11"));
    // 单字符 _
    try std.testing.expect(Node.likeMatch("h1", "_1"));
    try std.testing.expect(Node.likeMatch("h1", "h_"));
    try std.testing.expect(Node.likeMatch("h1", "__"));
    try std.testing.expect(!Node.likeMatch("h1", "___"));
    // 中间通配
    try std.testing.expect(Node.likeMatch("abc", "a%c"));
    try std.testing.expect(Node.likeMatch("abc", "a_c"));
    try std.testing.expect(!Node.likeMatch("abc", "a%d"));
    try std.testing.expect(Node.likeMatch("host-01", "host%-%1"));
    // 空串边界
    try std.testing.expect(Node.likeMatch("", "%"));
    try std.testing.expect(Node.likeMatch("", ""));
    try std.testing.expect(!Node.likeMatch("", "h%"));
    try std.testing.expect(!Node.likeMatch("h1", ""));
}

test "parseListenAddr：IPv4 / IPv6 / 非法输入" {
    const a4 = try parseListenAddr("127.0.0.1:7301");
    try std.testing.expectEqual(@as(u16, 7301), a4.getPort());
    const a6 = try parseListenAddr("[::1]:7302");
    try std.testing.expectEqual(@as(u16, 7302), a6.getPort());
    try std.testing.expectError(error.MissingPort, parseListenAddr("127.0.0.1"));
    try std.testing.expectError(error.BadPort, parseListenAddr("127.0.0.1:99999"));
}

test "默认 WAL 落盘模式是 window（§40：对齐 TDengine 默认口径，strict 要显式开）" {
    // 防回退：默认值一旦被改回 strict，写路径就会退回「每批 fsync 才回包」（§39 实测受盘带宽限制，只有 9M）
    const cfg: Config = .{ .id = 1, .listen = "127.0.0.1:7301", .peers = &.{}, .data_dir = "tmp" };
    try std.testing.expectEqual(WalSync.window, cfg.wal_sync);
    try std.testing.expectEqual(@as(u64, 5), cfg.wal_window_ms);
}

test "自动 TTL 默认关闭（§46：不传 --ttl-ms 就不会删任何数据）" {
    const cfg: Config = .{ .id = 1, .listen = "127.0.0.1:7301", .peers = &.{}, .data_dir = "tmp" };
    try std.testing.expectEqual(@as(u64, 0), cfg.ttl_ms);
    try std.testing.expectEqual(@as(u64, 1000), cfg.ttl_check_ms);
}

test "自动 SST 落盘默认关闭（§50：不传 --sst-flush-rows 就不会自动落盘）" {
    const cfg: Config = .{ .id = 1, .listen = "127.0.0.1:7301", .peers = &.{}, .data_dir = "tmp" };
    try std.testing.expectEqual(@as(u64, 0), cfg.sst_flush_rows);
    try std.testing.expectEqual(@as(u64, 1000), cfg.sst_check_ms);
    try std.testing.expectEqual(@as(u64, 4096), cfg.sst_keep_rows);
}

test "follower read 默认关闭（§54：不传 --follower-read 时读也只走 leader）" {
    const cfg: Config = .{ .id = 1, .listen = "127.0.0.1:7301", .peers = &.{}, .data_dir = "tmp" };
    try std.testing.expectEqual(FollowerRead.off, cfg.follower_read);
}

test "第72轮 Node.stop：长连接阻塞在 readFrame 也能立刻退出（shutdown 唤醒，不再跨线程 close）" {
    const gpa = std.testing.allocator;
    var threaded = std.Io.Threaded.init(gpa, .{});
    defer threaded.deinit();
    const io = threaded.io();

    var port: u16 = 0;
    {
        const any = try std.Io.net.IpAddress.parse("127.0.0.1", 0);
        var srv = try any.listen(io, .{ .reuse_address = true });
        port = srv.socket.address.getPort();
        srv.deinit(io);
    }
    const addr = try std.fmt.allocPrint(gpa, "127.0.0.1:{d}", .{port});
    defer gpa.free(addr);
    const dir = "zig-test-tmp/sx-nd72";
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    const peers = [_]PeerAddr{.{ .id = 1, .addr = addr }};
    const node = try Node.start(gpa, io, .{
        .id = 1,
        .listen = addr,
        .peers = &peers,
        .data_dir = dir,
        .tick_ms = 20,
        .wal_sync = .window,
    });

    // 建一条长连接：发一条 STATUS 拿回包，确认连接线程已起来；**然后不关**（线程会阻塞在 readFrame 上）
    const stream = try zzig.connect.tcpWithTimeout(io, gpa, "127.0.0.1", port, 3000, 5);
    {
        const conn = try gpa.create(net.Conn);
        defer gpa.destroy(conn);
        conn.init(gpa, io, stream);
        try conn.writeFrame(.client_request, "STATUS");
        var frame = (try conn.readFrame()) orelse return error.ConnectionClosed;
        defer frame.deinit();
        try std.testing.expectEqual(net.Kind.client_reply, frame.kind);
    }

    // stop 必须很快返回：靠 shutdown 唤醒阻塞的 readFrame。
    // 修之前是「跨线程 close + 干等 400×5ms（Windows 上 ~6s）」，这里会远超 1500ms（撤掉修复 → 用例必挂）
    const t0 = std.Io.Clock.real.now(io).nanoseconds;
    node.stop();
    const ms = @as(f64, @floatFromInt(std.Io.Clock.real.now(io).nanoseconds - t0)) / 1e6;
    if (ms > 1500) {
        std.debug.print("第72轮：node.stop() 用了 {d:.1}ms（应当 < 1500ms；说明连接线程没被 shutdown 唤醒）\n", .{ms});
        return error.TestUnexpectedResult;
    }
    std.debug.print("第72轮：带长连接的 node.stop() 用时 {d:.1}ms\n", .{ms});
    stream.close(io);
}
