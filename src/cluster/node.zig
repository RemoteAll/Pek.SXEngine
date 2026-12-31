//! 节点运行时：把 Raft 核心接到真实 TCP 上。
//!
//! - 当前阶段：一个 meta group（元数据 Raft 组）承载集群元数据（节点表、vgroup 分配表）
//! - tick 线程：每 `tick_ms` 推进 Raft（选主 / 心跳），发送 outbox 消息
//! - 监听线程：`accept` → 每连接一个线程读帧（Raft RPC 或客户端命令）
//! - 线程模型：`mutex` 保护 raft + meta（Raft 纯状态机自身不是线程安全的）；
//!   **网络 I/O 一律在锁外做**，避免阻塞状态机。

const std = @import("std");
const log = @import("../log_tag.zig");
const types = @import("../raft/types.zig");
const storage = @import("../raft/storage.zig");
const raft_mod = @import("../raft/raft.zig");
const meta_mod = @import("meta.zig");
const net = @import("../net/frame.zig");

const NodeId = types.NodeId;
const Message = types.Message;
const Raft = raft_mod.Raft;
const Meta = meta_mod.Meta;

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
    /// 数据目录（放 meta / log.wal）
    data_dir: []const u8,
    tick_ms: u64 = 20,
};

pub const Node = struct {
    gpa: std.mem.Allocator,
    io: std.Io,
    id: NodeId,
    listen: []const u8, // owned
    data_dir: []const u8, // owned
    peers: []PeerAddr, // owned
    tick_ms: u64,

    mutex: std.Io.Mutex = .init,
    raft: *Raft,
    meta: Meta,
    store_file: *storage.FileStore,

    listener: std.Io.net.Server,
    bind_addr: std.Io.net.IpAddress,
    running: std.atomic.Value(bool) = .init(true),
    /// 活动连接数：stop 时等它归零再释放内存（避免连接线程还在用 self）
    active_conns: std.atomic.Value(u32) = .init(0),
    tick_thread: ?std.Thread = null,
    serve_thread: ?std.Thread = null,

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

        const store_file = storage.FileStore.open(gpa, io, data_dir) catch |e| {
            log.err("启动节点 {d} 失败：打开数据目录 {s} 出错：{s}", .{ cfg.id, data_dir, @errorName(e) });
            return e;
        };
        errdefer store_file.close();

        const ids = try gpa.alloc(NodeId, peers.len);
        defer gpa.free(ids);
        for (peers, 0..) |p, i| ids[i] = p.id;

        const bind_addr = parseListenAddr(listen) catch |e| {
            log.err("启动节点 {d} 失败：监听地址 {s} 不是 host:port 格式：{s}", .{ cfg.id, listen, @errorName(e) });
            return e;
        };
        var listener = bind_addr.listen(io, .{ .reuse_address = true }) catch |e| {
            log.err("启动节点 {d} 失败：监听 {s} 出错：{s}", .{ cfg.id, listen, @errorName(e) });
            return e;
        };
        errdefer listener.deinit(io);

        const now = nowMs(io);
        const raft = Raft.init(gpa, .{ .id = cfg.id, .peers = ids }, .{ .file = store_file }, now) catch |e| {
            log.err("启动节点 {d} 失败：初始化 Raft（数据目录 {s}）出错：{s}", .{ cfg.id, data_dir, @errorName(e) });
            return e;
        };
        errdefer raft.deinit();

        self.* = .{
            .gpa = gpa,
            .io = io,
            .id = cfg.id,
            .listen = listen,
            .data_dir = data_dir,
            .peers = peers,
            .tick_ms = if (cfg.tick_ms == 0) 20 else cfg.tick_ms,
            .raft = raft,
            .meta = Meta.init(gpa),
            .store_file = store_file,
            .listener = listener,
            .bind_addr = listenAddr(&listener, bind_addr),
        };

        // 线程：监听 + tick
        self.serve_thread = std.Thread.spawn(.{}, serveThread, .{self}) catch |e| {
            log.err("启动节点 {d} 失败：创建监听线程出错：{s}", .{ cfg.id, @errorName(e) });
            return e;
        };
        self.tick_thread = std.Thread.spawn(.{}, tickThread, .{self}) catch |e| {
            log.err("启动节点 {d} 失败：创建 tick 线程出错：{s}", .{ cfg.id, @errorName(e) });
            self.running.store(false, .release);
            return e;
        };

        log.info("节点 {d} 已启动：监听 {s}（实际端口 {d}），peers={d}，数据目录 {s}", .{
            self.id, self.listen, self.boundPort(), self.peers.len, self.data_dir,
        });
        return self;
    }

    /// 停止并释放（先置停止标志 + 回连唤醒 accept，再 join 线程）
    pub fn stop(self: *Node) void {
        if (!self.running.swap(false, .acq_rel)) return;
        // 唤醒阻塞在 accept 的监听线程
        if (self.bind_addr.connect(self.io, .{ .mode = .stream })) |s| {
            s.close(self.io);
        } else |_| {}
        if (self.tick_thread) |t| {
            t.join();
            self.tick_thread = null;
        }
        if (self.serve_thread) |t| {
            t.join();
            self.serve_thread = null;
        }
        // 等连接线程退出（最多 2 秒；正常客户端已断开，几乎立即归零）
        var waited: u32 = 0;
        while (self.active_conns.load(.acquire) > 0 and waited < 400) : (waited += 1) {
            std.Io.sleep(self.io, .{ .nanoseconds = 5 * std.time.ns_per_ms }, .awake) catch {};
        }
        if (self.active_conns.load(.acquire) > 0) {
            log.warn("节点 {d} 停止时仍有 {d} 个连接线程未退出（等待超时）", .{ self.id, self.active_conns.load(.acquire) });
        }
        self.listener.deinit(self.io);
        self.raft.deinit();
        self.meta.deinit();
        self.store_file.close();
        for (self.peers) |p| self.gpa.free(p.addr);
        self.gpa.free(self.peers);
        self.gpa.free(self.listen);
        self.gpa.free(self.data_dir);
        self.gpa.destroy(self);
    }

    fn boundPort(self: *const Node) u16 {
        return self.listener.socket.address.getPort();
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

    fn serveThread(self: *Node) void {
        while (self.running.load(.acquire)) {
            const stream = self.listener.accept(self.io) catch |e| {
                if (!self.running.load(.acquire)) break;
                log.warn("节点 {d} accept 失败（继续监听）：{s}", .{ self.id, @errorName(e) });
                std.Io.sleep(self.io, .{ .nanoseconds = 10 * std.time.ns_per_ms }, .awake) catch {};
                continue;
            };
            _ = self.active_conns.fetchAdd(1, .acq_rel);
            const t = std.Thread.spawn(.{}, connThread, .{ self, stream }) catch |e| {
                _ = self.active_conns.fetchSub(1, .acq_rel);
                log.err("节点 {d} 创建连接线程失败：{s}（关闭该连接）", .{ self.id, @errorName(e) });
                stream.close(self.io);
                continue;
            };
            t.detach();
        }
    }

    fn connThread(self: *Node, stream: std.Io.net.Stream) void {
        defer _ = self.active_conns.fetchSub(1, .acq_rel);
        defer stream.close(self.io);
        self.handleConn(stream) catch |e| {
            log.warn("节点 {d} 处理连接出错：{s}", .{ self.id, @errorName(e) });
        };
    }

    fn handleConn(self: *Node, stream: std.Io.net.Stream) !void {
        const conn = try self.gpa.create(net.Conn);
        defer self.gpa.destroy(conn);
        conn.init(self.gpa, self.io, stream);

        while (true) {
            var frame = (try conn.readFrame()) orelse return; // 对端关闭
            defer frame.deinit();

            switch (frame.kind) {
                .raft => try self.onRaftFrame(frame.payload),
                .client_request => {
                    const reply = try self.onClientCommand(frame.payload);
                    defer self.gpa.free(reply);
                    try conn.writeFrame(.client_reply, reply);
                },
                .client_reply => {
                    log.warn("节点 {d} 收到意外的 client_reply 帧（忽略 {d} 字节）", .{ self.id, frame.payload.len });
                },
            }
        }
    }

    // ------------------------- tick -------------------------

    fn tickOnce(self: *Node) !void {
        var out: std.ArrayList(Message) = .empty;
        defer {
            for (out.items) |*m| m.deinit(self.gpa);
            out.deinit(self.gpa);
        }

        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);

            try self.raft.tick(nowMs(self.io));
            try self.applyPendingLocked();
            try self.drainOutboxLocked(&out);
        }

        // 锁外发网络
        self.sendMessages(out.items);
    }

    // ------------------------- Raft 帧 -------------------------

    fn onRaftFrame(self: *Node, payload: []const u8) !void {
        var msg = types.decodeMessage(self.gpa, payload) catch |e| {
            log.warn("节点 {d} 解码 Raft 帧失败（{d} 字节）：{s}", .{ self.id, payload.len, @errorName(e) });
            return e;
        };
        defer msg.deinit(self.gpa);

        var out: std.ArrayList(Message) = .empty;
        defer {
            for (out.items) |*m| m.deinit(self.gpa);
            out.deinit(self.gpa);
        }

        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);

            try self.raft.step(msg, nowMs(self.io));
            try self.applyPendingLocked();
            try self.drainOutboxLocked(&out);
        }

        self.sendMessages(out.items);
    }

    fn applyPendingLocked(self: *Node) !void {
        const Ctx = struct {
            meta: *Meta,
            fn cb(ctx: *@This(), e: *const types.Entry) anyerror!void {
                if (e.kind == .command) try ctx.meta.applyBytes(e.data);
            }
        };
        var ctx = Ctx{ .meta = &self.meta };
        try self.raft.applyPending(&ctx, Ctx.cb);
    }

    fn drainOutboxLocked(self: *Node, out: *std.ArrayList(Message)) !void {
        var taken = self.raft.takeOutbox();
        defer taken.deinit(self.gpa);
        try out.appendSlice(self.gpa, taken.items);
    }

    fn sendMessages(self: *Node, msgs: []const Message) void {
        for (msgs) |*m| {
            self.sendMessage(m) catch |e| {
                log.warn("节点 {d} 发送 Raft 消息失败：to={d} payload={s} 出错：{s}", .{
                    self.id, m.to, @tagName(m.payload), @errorName(e),
                });
            };
        }
    }

    fn sendMessage(self: *Node, msg: *const Message) !void {
        const addr_text = self.peerAddr(msg.to) orelse return error.UnknownPeer;
        const addr = try parseListenAddr(addr_text);
        const stream = try addr.connect(self.io, .{ .mode = .stream });
        defer stream.close(self.io);

        var buf: std.ArrayList(u8) = .empty;
        defer buf.deinit(self.gpa);
        try types.encodeMessage(msg.*, &buf, self.gpa);
        try net.writeFrameOnce(self.io, stream, .raft, buf.items);
    }

    fn peerAddr(self: *const Node, id: NodeId) ?[]const u8 {
        for (self.peers) |p| {
            if (p.id == id) return p.addr;
        }
        return null;
    }

    // ------------------------- 客户端命令 -------------------------

    fn onClientCommand(self: *Node, payload: []const u8) ![]u8 {
        var aw: std.Io.Writer.Allocating = .init(self.gpa);
        errdefer aw.deinit();

        const line = std.mem.trim(u8, payload, " \t\r\n");
        var it = std.mem.tokenizeAny(u8, line, " \t");
        const cmd = it.next() orelse {
            try aw.writer.writeAll("ERR empty command");
            return aw.toOwnedSlice();
        };

        if (std.ascii.eqlIgnoreCase(cmd, "PING")) {
            try aw.writer.writeAll("PONG");
        } else if (std.ascii.eqlIgnoreCase(cmd, "STATUS")) {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            try aw.writer.print(
                "OK id={d} listen={s} role={s} term={d} commit={d} applied={d} leader={d} nodes={d} vgroups={d}",
                .{
                    self.id,
                    self.listen,
                    self.raft.role.name(),
                    self.raft.term,
                    self.raft.commit_index,
                    self.raft.last_applied,
                    self.raft.leader_id orelse 0,
                    self.meta.nodes.items.len,
                    self.meta.vgroups.items.len,
                },
            );
        } else if (std.ascii.eqlIgnoreCase(cmd, "SHOW_NODES")) {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            try aw.writer.print("OK {d}", .{self.meta.nodes.items.len});
            for (self.meta.nodes.items) |n| {
                try aw.writer.print("\nid={d} addr={s} status={s}", .{ n.id, n.addr, @tagName(n.status) });
            }
        } else if (std.ascii.eqlIgnoreCase(cmd, "SHOW_VGROUPS")) {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);
            try aw.writer.print("OK {d}", .{self.meta.vgroups.items.len});
            for (self.meta.vgroups.items) |v| {
                try aw.writer.print("\nid={d} replicas=", .{v.id});
                for (v.replicas, 0..) |r, i| {
                    if (i > 0) try aw.writer.writeAll(",");
                    try aw.writer.print("{d}", .{r});
                }
            }
        } else if (std.ascii.eqlIgnoreCase(cmd, "ADD_NODE")) {
            const id_text = it.next() orelse return self.replyUsage(&aw, "ADD_NODE <id> <addr>");
            const addr_text = it.next() orelse return self.replyUsage(&aw, "ADD_NODE <id> <addr>");
            const id = std.fmt.parseInt(u32, id_text, 10) catch |e| {
                try aw.writer.print("ERR 解析节点 id 失败：{s}（{s}）", .{ id_text, @errorName(e) });
                return aw.toOwnedSlice();
            };
            try self.proposeCommand(&aw, .{ .add_node = .{ .id = id, .addr = addr_text } });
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
            try self.proposeCommand(&aw, .{ .set_node_status = .{ .id = id, .offline = offline } });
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
            try self.proposeCommand(&aw, .{ .create_vgroup = .{ .id = id, .replicas = replicas.items } });
        } else {
            try aw.writer.print("ERR 未知命令 {s}（可用：PING / STATUS / SHOW_NODES / SHOW_VGROUPS / ADD_NODE / SET_NODE_STATUS / CREATE_VGROUP）", .{cmd});
        }

        return aw.toOwnedSlice();
    }

    fn replyUsage(self: *Node, aw: *std.Io.Writer.Allocating, usage: []const u8) ![]u8 {
        _ = self;
        try aw.writer.print("ERR 参数不足，用法：{s}", .{usage});
        return aw.toOwnedSlice();
    }

    /// 把命令编成元数据日志条目并提交；非 leader 返回带 leader 提示的错误
    fn proposeCommand(self: *Node, aw: *std.Io.Writer.Allocating, cmd: meta_mod.Command) !void {
        var bytes: std.ArrayList(u8) = .empty;
        defer bytes.deinit(self.gpa);
        try cmd.encode(self.gpa, &bytes);

        var out: std.ArrayList(Message) = .empty;
        defer {
            for (out.items) |*m| m.deinit(self.gpa);
            out.deinit(self.gpa);
        }

        var proposed_index: ?types.Index = null;
        var leader_hint: NodeId = 0;
        {
            self.mutex.lockUncancelable(self.io);
            defer self.mutex.unlock(self.io);

            if (self.raft.propose(bytes.items)) |idx| {
                proposed_index = idx;
                try self.drainOutboxLocked(&out);
            } else |e| switch (e) {
                error.NotLeader => {
                    leader_hint = self.raft.leader_id orelse 0;
                },
                else => return e,
            }
        }

        if (proposed_index) |idx| {
            try aw.writer.print("OK proposed index={d}（leader 提交后生效，可用 STATUS 观察 applied）", .{idx});
        } else {
            try aw.writer.print("ERR not_leader leader={d}", .{leader_hint});
        }

        // 锁外发复制消息
        self.sendMessages(out.items);
    }
};

// ------------------------- 工具函数 -------------------------

/// 取当前时间（毫秒）
pub fn nowMs(io: std.Io) u64 {
    const ts = std.Io.Clock.real.now(io);
    const ms = ts.toMilliseconds();
    return if (ms > 0) @intCast(ms) else 0;
}

/// "127.0.0.1:7301" → IpAddress（支持 IPv6 字面量 [::1]:7301 的最右冒号切分）
pub fn parseListenAddr(text: []const u8) !std.Io.net.IpAddress {
    var host = text;
    var port_text: []const u8 = undefined;

    if (std.mem.lastIndexOfScalar(u8, text, ':')) |ci| {
        host = text[0..ci];
        port_text = text[ci + 1 ..];
    } else {
        return error.MissingPort;
    }
    // 去掉 IPv6 的方括号
    if (host.len >= 2 and host[0] == '[' and host[host.len - 1] == ']') {
        host = host[1 .. host.len - 1];
    }
    const port = std.fmt.parseInt(u16, port_text, 10) catch return error.BadPort;
    return std.Io.net.IpAddress.parse(host, port);
}

/// 监听端口 0 时，从 Socket 地址里回读实际绑定的地址
fn listenAddr(listener: *const std.Io.net.Server, requested: std.Io.net.IpAddress) std.Io.net.IpAddress {
    const actual = listener.socket.address;
    if (requested.getPort() != 0) return requested;
    return actual;
}

test "parseListenAddr：IPv4 / IPv6 / 非法输入" {
    const a4 = try parseListenAddr("127.0.0.1:7301");
    try std.testing.expectEqual(@as(u16, 7301), a4.getPort());
    const a6 = try parseListenAddr("[::1]:7302");
    try std.testing.expectEqual(@as(u16, 7302), a6.getPort());
    try std.testing.expectError(error.MissingPort, parseListenAddr("127.0.0.1"));
    try std.testing.expectError(error.BadPort, parseListenAddr("127.0.0.1:99999"));
}
