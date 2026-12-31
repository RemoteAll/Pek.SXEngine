//! 3 节点真实 TCP 集成测试：
//! 选主 → 多数派复制 → 客户端命令（ADD_NODE / CREATE_VGROUP）→ 非 leader 拒绝 → leader 宕机重选主 → 节点重启追平。

const std = @import("std");
const sxengine = @import("sxengine");
const node_mod = sxengine.cluster.node;
const net = sxengine.net.frame;

const gpa = std.heap.smp_allocator;

const RoleE = enum { follower, candidate, leader };

const Status = struct {
    id: u32,
    role: RoleE,
    term: u64,
    leader: u32,
    nodes: usize,
    vgroups: usize,
};

fn sleepMs(io: std.Io, ms: u64) void {
    std.Io.sleep(io, .{ .nanoseconds = ms * std.time.ns_per_ms }, .awake) catch {};
}

fn field(reply: []const u8, comptime key: []const u8) ?[]const u8 {
    const idx = std.mem.indexOf(u8, reply, key) orelse return null;
    const start = idx + key.len;
    var end = start;
    while (end < reply.len and reply[end] != ' ' and reply[end] != '\n' and reply[end] != '\r') : (end += 1) {}
    return reply[start..end];
}

/// 发一条客户端命令（短连接）
fn ctl(io: std.Io, addr: []const u8, cmd: []const u8) ![]u8 {
    const a = try node_mod.parseListenAddr(addr);
    const stream = a.connect(io, .{ .mode = .stream }) catch |e| return e;
    defer stream.close(io);

    const conn = try gpa.create(net.Conn);
    defer gpa.destroy(conn);
    conn.init(gpa, io, stream);

    try conn.writeFrame(.client_request, cmd);
    var frame = (try conn.readFrame()) orelse return error.ConnectionClosed;
    defer frame.deinit();
    if (frame.kind != .client_reply) return error.UnexpectedFrame;
    return gpa.dupe(u8, frame.payload);
}

fn getStatus(io: std.Io, addr: []const u8) !Status {
    const reply = ctl(io, addr, "STATUS") catch |e| return e;
    defer gpa.free(reply);
    return .{
        .id = try std.fmt.parseInt(u32, field(reply, "id=") orelse return error.BadReply, 10),
        .role = std.meta.stringToEnum(RoleE, field(reply, "role=") orelse return error.BadReply) orelse return error.BadReply,
        .term = try std.fmt.parseInt(u64, field(reply, "term=") orelse return error.BadReply, 10),
        .leader = try std.fmt.parseInt(u32, field(reply, "leader=") orelse return error.BadReply, 10),
        .nodes = try std.fmt.parseInt(usize, field(reply, "nodes=") orelse return error.BadReply, 10),
        .vgroups = try std.fmt.parseInt(usize, field(reply, "vgroups=") orelse return error.BadReply, 10),
    };
}

/// 在给定地址里等到出现 leader，返回其下标
fn waitLeader(io: std.Io, addrs: []const []const u8, skip: ?usize, max_iters: usize) !usize {
    var k: usize = 0;
    while (k < max_iters) : (k += 1) {
        for (addrs, 0..) |a, i| {
            if (skip != null and i == skip.?) continue;
            if (addrs[i].len == 0) continue;
            const st = getStatus(io, a) catch continue;
            if (st.role == .leader) return i;
        }
        sleepMs(io, 50);
    }
    return error.TimeoutWaitingLeader;
}

/// 等某个条件成立（返回 true 即成功）
fn waitUntil(io: std.Io, max_iters: usize, ctx: anytype, comptime pred: anytype) !void {
    var k: usize = 0;
    while (k < max_iters) : (k += 1) {
        if (try pred(ctx)) return;
        sleepMs(io, 50);
    }
    return error.TimeoutWaitingCondition;
}

fn countNodesIs(io: std.Io, addr: []const u8, want: usize) !bool {
    const reply = ctl(io, addr, "SHOW_NODES") catch return false;
    defer gpa.free(reply);
    if (!std.mem.startsWith(u8, reply, "OK ")) return false;
    const n = std.fmt.parseInt(usize, field(reply, "OK ") orelse return false, 10) catch return false;
    return n == want;
}

test "3 节点集群：选主 / 元数据复制 / 非 leader 拒绝 / leader 宕机重选主 / 节点重启追平" {
    // 回归脚本通过 -Drerun-nonce 改变编译输入，强制重跑集成测试
    _ = @import("test_options").rerun_nonce;
    var threaded = std.Io.Threaded.init(gpa, .{});
    defer threaded.deinit();
    const io = threaded.io();

    // 1) 找 3 个空闲端口（同时占住再放掉，避免重复）
    var ports: [3]u16 = undefined;
    {
        var servers: [3]std.Io.net.Server = undefined;
        var opened: usize = 0;
        defer for (servers[0..opened]) |*s| s.deinit(io);
        for (0..3) |i| {
            const any = try std.Io.net.IpAddress.parse("127.0.0.1", 0);
            servers[i] = try any.listen(io, .{ .reuse_address = true });
            opened = i + 1;
            ports[i] = servers[i].socket.address.getPort();
        }
    }

    var addrs: [3][]const u8 = undefined;
    var dirs: [3][]const u8 = undefined;
    defer for (0..3) |i| {
        if (addrs[i].len > 0) gpa.free(addrs[i]);
        if (dirs[i].len > 0) gpa.free(dirs[i]);
    };
    for (0..3) |i| {
        addrs[i] = try std.fmt.allocPrint(gpa, "127.0.0.1:{d}", .{ports[i]});
        const dir = try std.fmt.allocPrint(gpa, "zig-test-tmp/sx-it-node-{d}", .{i + 1});
        // 清掉上一轮残留
        std.Io.Dir.cwd().deleteTree(io, dir) catch {};
        dirs[i] = dir;
    }
    defer for (0..3) |i| std.Io.Dir.cwd().deleteTree(io, dirs[i]) catch {};

    var peers: [3]node_mod.PeerAddr = undefined;
    for (0..3) |i| peers[i] = .{ .id = @intCast(i + 1), .addr = addrs[i] };

    var nodes: [3]?*node_mod.Node = .{ null, null, null };
    defer for (nodes) |maybe_n| {
        if (maybe_n) |n| n.stop();
    };

    for (0..3) |i| {
        nodes[i] = try node_mod.Node.start(gpa, io, .{
            .id = @intCast(i + 1),
            .listen = addrs[i],
            .peers = &peers,
            .data_dir = dirs[i],
            .tick_ms = 20,
        });
    }

    const addr_slice: []const []const u8 = addrs[0..3];

    // 2) 选出唯一 leader
    const li = try waitLeader(io, addr_slice, null, 200);
    std.debug.print("集成测试：leader id={d}（下标 {d}）\n", .{ li + 1, li });

    // 其余节点应为 follower 且认识这个 leader
    {
        const li_ctx = struct { io: std.Io, addr_slice: []const []const u8, li: usize, leader_id: u32 }{
            .io = io,
            .addr_slice = addr_slice,
            .li = li,
            .leader_id = @intCast(li + 1),
        };
        try waitUntil(io, 60, li_ctx, struct {
            fn p(c: @TypeOf(li_ctx)) !bool {
                for (c.addr_slice, 0..) |a, i| {
                    if (i == c.li) continue;
                    const st = getStatus(c.io, a) catch return false;
                    if (st.role != .follower or st.leader != c.leader_id) return false;
                }
                return true;
            }
        }.p);
    }

    // 3) leader 上提交 ADD_NODE（3 个节点进元数据节点表）
    for (0..3) |i| {
        var buf: [128]u8 = undefined;
        const cmd = try std.fmt.bufPrint(&buf, "ADD_NODE {d} {s}", .{ i + 1, addrs[i] });
        const reply = try ctl(io, addrs[li], cmd);
        defer gpa.free(reply);
        if (!std.mem.startsWith(u8, reply, "OK")) {
            std.debug.print("ADD_NODE 回复异常：{s}\n", .{reply});
            return error.UnexpectedReply;
        }
    }

    // 等 3 个节点都看到 3 个节点（元数据复制 + 应用）
    for (0..3) |i| {
        const c = struct { io: std.Io, addr: []const u8 }{ .io = io, .addr = addrs[i] };
        try waitUntil(io, 100, c, struct {
            fn p(x: @TypeOf(c)) !bool {
                return countNodesIs(x.io, x.addr, 3);
            }
        }.p);
    }

    // 4) CREATE_VGROUP
    {
        const reply = try ctl(io, addrs[li], "CREATE_VGROUP 1 1,2,3");
        defer gpa.free(reply);
        if (!std.mem.startsWith(u8, reply, "OK")) return error.UnexpectedReply;
    }
    {
        const c = struct { io: std.Io, addr: []const u8 }{ .io = io, .addr = addrs[li] };
        try waitUntil(io, 100, c, struct {
            fn p(x: @TypeOf(c)) !bool {
                const reply = ctl(x.io, x.addr, "SHOW_VGROUPS") catch return false;
                defer gpa.free(reply);
                return std.mem.indexOf(u8, reply, "replicas=1,2,3") != null;
            }
        }.p);
    }
    std.debug.print("集成测试：ADD_NODE ×3 + CREATE_VGROUP 已在 3 节点生效\n", .{});

    // 5) 非 leader 写命令被拒绝，并带 leader 提示
    {
        var follower_addr: []const u8 = "";
        for (0..3) |i| {
            if (i != li) {
                follower_addr = addrs[i];
                break;
            }
        }
        const reply = try ctl(io, follower_addr, "ADD_NODE 9 127.0.0.1:7399");
        defer gpa.free(reply);
        var buf: [64]u8 = undefined;
        const want = try std.fmt.bufPrint(&buf, "ERR not_leader leader={d}", .{li + 1});
        try std.testing.expectEqualStrings(want, reply);
    }

    // 6) leader 宕机 → 剩余两个节点重选主
    nodes[li].?.stop();
    nodes[li] = null;
    const new_li = try waitLeader(io, addr_slice, li, 200);
    std.debug.print("集成测试：旧 leader 下线后新 leader id={d}\n", .{new_li + 1});
    try std.testing.expect(new_li != li);

    {
        const st = try getStatus(io, addrs[new_li]);
        try std.testing.expect(st.term > 1);
        try std.testing.expectEqual(@as(usize, 3), st.nodes);
    }

    // 新 leader 上继续写（ADD_NODE 4），活着两个节点都能看到 4 个节点
    {
        const reply = try ctl(io, addrs[new_li], "ADD_NODE 4 127.0.0.1:7399");
        defer gpa.free(reply);
        try std.testing.expect(std.mem.startsWith(u8, reply, "OK"));
    }
    for (0..3) |i| {
        if (i == li) continue;
        const c = struct { io: std.Io, addr: []const u8 }{ .io = io, .addr = addrs[i] };
        try waitUntil(io, 100, c, struct {
            fn p(x: @TypeOf(c)) !bool {
                return countNodesIs(x.io, x.addr, 4);
            }
        }.p);
    }

    // 7) 重启旧 leader（同一数据目录）：追平到 4 个节点
    nodes[li] = try node_mod.Node.start(gpa, io, .{
        .id = @intCast(li + 1),
        .listen = addrs[li],
        .peers = &peers,
        .data_dir = dirs[li],
        .tick_ms = 20,
    });
    {
        const c = struct { io: std.Io, addr: []const u8 }{ .io = io, .addr = addrs[li] };
        try waitUntil(io, 200, c, struct {
            fn p(x: @TypeOf(c)) !bool {
                return countNodesIs(x.io, x.addr, 4);
            }
        }.p);
    }
    {
        const st = try getStatus(io, addrs[li]);
        try std.testing.expect(st.role != .leader); // 重启后不应抢主（旧 leader 已下台）
        try std.testing.expectEqual(@as(usize, 4), st.nodes);
    }
    std.debug.print("集成测试：重启节点已从日志重放追平元数据（nodes=4）\n", .{});
}
