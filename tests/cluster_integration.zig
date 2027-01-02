//! 3 节点真实 TCP 集成测试：
//! 选主 → 多数派复制 → 客户端命令（ADD_NODE / CREATE_VGROUP）→ 非 leader 拒绝 → leader 宕机重选主 → 节点重启追平。

const std = @import("std");
const zzig = @import("zzig");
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

/// 发一条客户端命令（复用节点运行时的短连接调用，不再自己拼帧）
fn ctl(io: std.Io, addr: []const u8, cmd: []const u8) ![]u8 {
    return node_mod.clientCall(gpa, io, addr, cmd);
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

const GroupInfo = struct {
    role: RoleE,
    leader: u32,
    applied: u64,
};

/// 从 `GROUPS` 输出里取指定组那一行
fn groupInfo(io: std.Io, addr: []const u8, gid: u32) !GroupInfo {
    const reply = try ctlRetry(io, addr, "GROUPS");
    defer gpa.free(reply);
    var want_buf: [24]u8 = undefined;
    const want = try std.fmt.bufPrint(&want_buf, "group={d} ", .{gid});
    var lines = std.mem.splitScalar(u8, reply, '\n');
    while (lines.next()) |ln| {
        if (std.mem.startsWith(u8, ln, want)) {
            return .{
                .role = std.meta.stringToEnum(RoleE, field(ln, "role=") orelse return error.BadReply) orelse return error.BadReply,
                .leader = try std.fmt.parseInt(u32, field(ln, "leader=") orelse return error.BadReply, 10),
                .applied = try std.fmt.parseInt(u64, field(ln, "applied=") orelse return error.BadReply, 10),
            };
        }
    }
    return error.GroupNotFound;
}

fn groupsCountIs(io: std.Io, addr: []const u8, want: usize) !bool {
    const reply = ctl(io, addr, "STATUS") catch return false;
    defer gpa.free(reply);
    // 注意：必须带前导空格，"groups=" 会误命中 "vgroups="
    const n = std.fmt.parseInt(usize, field(reply, " groups=") orelse return false, 10) catch return false;
    return n == want;
}

/// 找出该组当前 leader 在 addrs 中的下标
fn findGroupLeaderIdx(io: std.Io, addrs: []const []const u8, gid: u32) !?usize {
    for (addrs, 0..) |a, i| {
        if (a.len == 0) continue;
        const gi = groupInfo(io, a, gid) catch continue;
        if (gi.role == .leader) return i;
    }
    return null;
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
            .wal_sync = .strict,
        });
    }

    const addr_slice: []const []const u8 = addrs[0..3];

    // 2) 选出唯一 leader
    const li_first = try waitLeader(io, addr_slice, null, 200);
    std.debug.print("集成测试：leader id={d}（下标 {d}）\n", .{ li_first + 1, li_first });
    var li = li_first;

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
        const reply = try ctlRetry(io, addrs[li], cmd);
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
        const reply = try ctlRetry(io, addrs[li], "CREATE_VGROUP 1 1,2,3");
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

    // 4b) 数据路径：meta 提交 CREATE_VGROUP 后，3 个副本各自建出数据组 group 1
    for (0..3) |i| {
        const c = struct { io: std.Io, addr: []const u8 }{ .io = io, .addr = addrs[i] };
        try waitUntil(io, 150, c, struct {
            fn p(x: @TypeOf(c)) !bool {
                return groupsCountIs(x.io, x.addr, 2);
            }
        }.p);
    }

    // 等 vgroup 1 选主
    var vg_leader: ?usize = null;
    {
        var k: usize = 0;
        while (k < 200 and vg_leader == null) : (k += 1) {
            vg_leader = try findGroupLeaderIdx(io, addr_slice, 1);
            if (vg_leader == null) sleepMs(io, 50);
        }
    }
    try std.testing.expect(vg_leader != null);
    std.debug.print("集成测试：vgroup 1 leader id={d}\n", .{vg_leader.? + 1});

    // 从「非 vgroup leader」的节点发 INSERT（验证自动转发），共 3 条 1.5/2.5/3.5
    {
        const via = (vg_leader.? + 1) % 3;
        const cmds = [_][]const u8{
            "INSERT sensor_1 100 1.5",
            "INSERT sensor_1 200 2.5",
            "INSERT sensor_1 300 3.5",
        };
        for (cmds) |cmd| {
            const reply = try ctlRetry(io, addrs[via], cmd);
            defer gpa.free(reply);
            if (!std.mem.startsWith(u8, reply, "OK")) {
                std.debug.print("INSERT 回应异常：{s}\n", .{reply});
                return error.UnexpectedReply;
            }
        }
    }

    // 任意节点 AGG（自动转发到 vgroup leader）：3 条、总和 7.5
    for (0..3) |i| {
        const c = struct { io: std.Io, addr: []const u8 }{ .io = io, .addr = addrs[i] };
        try waitUntil(io, 150, c, struct {
            fn p(x: @TypeOf(c)) !bool {
                const reply = ctl(x.io, x.addr, "AGG sensor_1 0 1000") catch return false;
                defer gpa.free(reply);
                const cs = field(reply, "count=") orelse return false;
                const n = std.fmt.parseInt(usize, cs, 10) catch return false;
                return n == 3;
            }
        }.p);
    }
    {
        const reply = try ctlRetry(io, addrs[0], "AGG sensor_1 0 250");
        defer gpa.free(reply);
        try std.testing.expect(std.mem.indexOf(u8, reply, "count=2") != null);
        try std.testing.expect(std.mem.indexOf(u8, reply, "sum=4") != null);
    }
    {
        const reply = try ctlRetry(io, addrs[0], "QUERY sensor_1 0 1000 10");
        defer gpa.free(reply);
        try std.testing.expect(std.mem.indexOf(u8, reply, "OK n=3") != null);
    }
    // 第47轮（INTERVAL）：窗口聚合 —— window=200 → 桶 0（ts=100）与桶 200（ts=200,300）
    {
        const reply = try ctlRetry(io, addrs[0], "AGG sensor_1 0 1000 200");
        defer gpa.free(reply);
        try std.testing.expect(std.mem.indexOf(u8, reply, "buckets=2") != null);
        try std.testing.expect(std.mem.indexOf(u8, reply, "start=0 count=1") != null);
        try std.testing.expect(std.mem.indexOf(u8, reply, "start=200 count=2") != null);
    }
    // 第48轮（时间分区视图）：partition_ms=200 → 分区 [0,200) 1 点、[200,400) 2 点
    {
        const reply = try ctlRetry(io, addrs[0], "SHOW_PARTITIONS sensor_1 200");
        defer gpa.free(reply);
        try std.testing.expect(std.mem.indexOf(u8, reply, "partitions=2") != null);
        try std.testing.expect(std.mem.indexOf(u8, reply, "points=1") != null);
        try std.testing.expect(std.mem.indexOf(u8, reply, "points=2") != null);
    }
    std.debug.print("集成测试：INSERT ×3（经非 leader 转发）+ AGG/QUERY/窗口聚合 3 节点一致\n", .{});

    // 第45轮（TTL / 保留期）：DROP_BEFORE 删掉 ts < cutoff 的点（经 Raft 复制），随后写回保持后续 rows=4 口径
    {
        const reply = try ctlRetry(io, addrs[0], "DROP_BEFORE sensor_1 250");
        defer gpa.free(reply);
        try std.testing.expect(std.mem.startsWith(u8, reply, "OK"));
        const r2 = try ctlRetry(io, addrs[0], "AGG sensor_1 0 1000");
        defer gpa.free(r2);
        try std.testing.expect(std.mem.indexOf(u8, r2, "count=1") != null);
        try std.testing.expect(std.mem.indexOf(u8, r2, "first_ts=300") != null);
        const back = [_][]const u8{ "INSERT sensor_1 100 1.5", "INSERT sensor_1 200 2.5" };
        for (back) |cmd| {
            const rr = try ctlRetry(io, addrs[0], cmd);
            defer gpa.free(rr);
            try std.testing.expect(std.mem.startsWith(u8, rr, "OK"));
        }
    }
    std.debug.print("集成测试：DROP_BEFORE 保留期删除（count 3 → 1 → 写回 3）\n", .{});

    // vgroup leader 宕机 → 数据组重选主 → 继续写 → 重启节点追平
    {
        const killed = vg_leader.?;
        nodes[killed].?.stop();
        nodes[killed] = null;
        var new_vg_leader: ?usize = null;
        var k: usize = 0;
        while (k < 200 and new_vg_leader == null) : (k += 1) {
            new_vg_leader = try findGroupLeaderIdx(io, addr_slice, 1);
            if (new_vg_leader == null) sleepMs(io, 50);
        }
        try std.testing.expect(new_vg_leader != null);
        try std.testing.expect(new_vg_leader.? != killed);

        const survivor = (killed + 1) % 3;
        const reply = try ctlRetry(io, addrs[survivor], "INSERT sensor_1 400 4.5");
        defer gpa.free(reply);
        try std.testing.expect(std.mem.startsWith(u8, reply, "OK"));

        // 重启被停的节点（同一数据目录）：本地 SHOW_TABLES 1 追平 rows=4
        nodes[killed] = try node_mod.Node.start(gpa, io, .{
            .id = @intCast(killed + 1),
            .listen = addrs[killed],
            .peers = &peers,
            .data_dir = dirs[killed],
            .tick_ms = 20,
            .wal_sync = .strict,
        });
        const c = struct { io: std.Io, addr: []const u8 }{ .io = io, .addr = addrs[killed] };
        try waitUntil(io, 250, c, struct {
            fn p(x: @TypeOf(c)) !bool {
                const r = ctl(x.io, x.addr, "SHOW_TABLES 1") catch return false;
                defer gpa.free(r);
                return std.mem.indexOf(u8, r, "rows=4") != null;
            }
        }.p);
        std.debug.print("集成测试：vgroup leader 宕机重选主 + 重启节点日志重放追平（rows=4）\n", .{});
    }

    // 重新确认元数据组 leader（vgroup 测试期间可能换过主）
    li = try waitLeader(io, addr_slice, null, 200);

    // 5) 非 leader 写命令被拒绝，并带 leader 提示
    {
        var follower_addr: []const u8 = "";
        for (0..3) |i| {
            if (i != li) {
                follower_addr = addrs[i];
                break;
            }
        }
        const reply = try ctlRetry(io, follower_addr, "ADD_NODE 9 127.0.0.1:7399");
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
        const reply = try ctlRetry(io, addrs[new_li], "ADD_NODE 4 127.0.0.1:7399");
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
        .wal_sync = .strict,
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

test "数据组快照 + WAL 截断后重启恢复（1 节点）" {
    _ = @import("test_options").rerun_nonce;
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
    const dir = "zig-test-tmp/sx-it-snapshot";
    const snap_path = dir ++ "/group-1/snapshot";
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    const peers = [_]node_mod.PeerAddr{.{ .id = 1, .addr = addr }};
    var node: ?*node_mod.Node = try node_mod.Node.start(gpa, io, .{
        .id = 1,
        .listen = addr,
        .peers = &peers,
        .data_dir = dir,
        .tick_ms = 20,
        .compact_min_entries = 4,
        .wal_sync = .strict,
    });
    defer if (node) |n| n.stop();

    const cc = struct { io: std.Io, addr: []const u8 }{ .io = io, .addr = addr };

    // 1) 元数据组（组 0）选主
    try waitUntil(io, 200, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const r = ctl(x.io, x.addr, "STATUS") catch return false;
            defer gpa.free(r);
            return std.mem.indexOf(u8, r, "role=leader") != null;
        }
    }.p);

    // 2) 建元数据：节点 1 + 数据组 1（副本 [1]）
    {
        const cmd = try std.fmt.allocPrint(gpa, "ADD_NODE 1 {s}", .{addr});
        defer gpa.free(cmd);
        const r = try ctlRetry(io, addr, cmd);
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }
    {
        const r = try ctlRetry(io, addr, "CREATE_VGROUP 1 1");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }

    // 3) 等数据组（组 1）本地建好并选出 leader
    try waitUntil(io, 200, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const gi = groupInfo(x.io, x.addr, 1) catch return false;
            return gi.role == .leader;
        }
    }.p);

    // 4) 写 12 条（ts=100..1200，value=1..12 → count=12 sum=78）
    for (0..12) |k| {
        var buf: [96]u8 = undefined;
        const cmd = try std.fmt.bufPrint(&buf, "INSERT snap_t {d} {d}", .{ (k + 1) * 100, k + 1 });
        const r = try ctlRetry(io, addr, cmd);
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }
    try waitUntil(io, 200, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const r = ctl(x.io, x.addr, "AGG snap_t 0 100000") catch return false;
            defer gpa.free(r);
            return std.mem.indexOf(u8, r, "count=12") != null and std.mem.indexOf(u8, r, "sum=78") != null;
        }
    }.p);

    // 4b) 第49轮（SST 落盘）：FLUSH_SST 命令可用（不足一块时 flushed=0，数据不受影响）
    {
        const r = try ctlRetry(io, addr, "FLUSH_SST snap_t 500");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
        try std.testing.expect(std.mem.indexOf(u8, r, "flushed=0") != null);
        const r2 = try ctlRetry(io, addr, "AGG snap_t 0 100000");
        defer gpa.free(r2);
        try std.testing.expect(std.mem.indexOf(u8, r2, "count=12") != null);
    }

    // 5) 等快照真的落盘（compact_min_entries=4，写 12 条早超阈值）
    const sc = struct { io: std.Io, path: []const u8 }{ .io = io, .path = snap_path };
    try waitUntil(io, 200, sc, struct {
        fn p(x: @TypeOf(sc)) !bool {
            return zzig.fsio.exists(x.io, x.path);
        }
    }.p);
    std.debug.print("集成测试：快照已落盘（{s}），开始重启节点\n", .{snap_path});

    // 6) 停节点 → 同目录重启 → 查询必须还是 count=12 sum=78（不丢、不重复）
    node.?.stop();
    node = null;
    node = try node_mod.Node.start(gpa, io, .{
        .id = 1,
        .listen = addr,
        .peers = &peers,
        .data_dir = dir,
        .tick_ms = 20,
        .compact_min_entries = 4,
        .wal_sync = .strict,
    });
    try waitUntil(io, 300, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const r = ctl(x.io, x.addr, "AGG snap_t 0 100000") catch return false;
            defer gpa.free(r);
            return std.mem.indexOf(u8, r, "count=12") != null and std.mem.indexOf(u8, r, "sum=78") != null;
        }
    }.p);
    std.debug.print("集成测试：快照 + WAL 截断后重启恢复一致（count=12 sum=78）\n", .{});
}

test "自动 TTL：开启 ttl_ms 后 leader 周期提议 drop_before（1 节点）" {
    _ = @import("test_options").rerun_nonce;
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
    const dir = "zig-test-tmp/sx-it-ttl";
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    const peers = [_]node_mod.PeerAddr{.{ .id = 1, .addr = addr }};
    const node: ?*node_mod.Node = try node_mod.Node.start(gpa, io, .{
        .id = 1,
        .listen = addr,
        .peers = &peers,
        .data_dir = dir,
        .tick_ms = 20,
        .wal_sync = .strict,
        .ttl_ms = 200,
        .ttl_check_ms = 100,
    });
    defer if (node) |n| n.stop();

    const cc = struct { io: std.Io, addr: []const u8 }{ .io = io, .addr = addr };
    try waitUntil(io, 200, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const r = ctl(x.io, x.addr, "STATUS") catch return false;
            defer gpa.free(r);
            return std.mem.indexOf(u8, r, "role=leader") != null;
        }
    }.p);
    {
        const cmd = try std.fmt.allocPrint(gpa, "ADD_NODE 1 {s}", .{addr});
        defer gpa.free(cmd);
        const r = try ctlRetry(io, addr, cmd);
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }
    {
        const r = try ctlRetry(io, addr, "CREATE_VGROUP 1 1");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }
    try waitUntil(io, 200, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const gi = groupInfo(x.io, x.addr, 1) catch return false;
            return gi.role == .leader;
        }
    }.p);

    // 3 条老数据（ts 很小，远早于 now - 200ms）→ 自动 TTL 应把它们删掉
    for (0..3) |k| {
        var buf: [96]u8 = undefined;
        const cmd = try std.fmt.bufPrint(&buf, "INSERT ttl_auto {d} {d}", .{ 100 + k * 100, k + 1 });
        const r = try ctlRetry(io, addr, cmd);
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }
    try waitUntil(io, 300, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const r = ctl(x.io, x.addr, "AGG ttl_auto 0 100000") catch return false;
            defer gpa.free(r);
            return std.mem.indexOf(u8, r, "count=0") != null;
        }
    }.p);
    std.debug.print("集成测试：自动 TTL 已删掉过期点（count 3 → 0）\n", .{});

    // 新数据（ts 远在未来）不该被删
    {
        var buf: [96]u8 = undefined;
        const cmd = try std.fmt.bufPrint(&buf, "INSERT ttl_auto 9999999999999 42", .{});
        const r = try ctlRetry(io, addr, cmd);
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }
    try waitUntil(io, 100, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const r = ctl(x.io, x.addr, "AGG ttl_auto 0 99999999999999") catch return false;
            defer gpa.free(r);
            return std.mem.indexOf(u8, r, "count=1") != null;
        }
    }.p);
    sleepMs(io, 400); // 再过两个巡检周期，确认新数据没被误删
    {
        const r = try ctlRetry(io, addr, "AGG ttl_auto 0 99999999999999");
        defer gpa.free(r);
        try std.testing.expect(std.mem.indexOf(u8, r, "count=1") != null);
    }
    std.debug.print("集成测试：自动 TTL 保留未过期数据（count=1）\n", .{});
}

test "自动 SST 落盘：内存点数超阈值后落段（查询不变），DROP_TABLE 清掉段文件（1 节点）" {
    _ = @import("test_options").rerun_nonce;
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
    const dir = "zig-test-tmp/sx-it-autosst";
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    const peers = [_]node_mod.PeerAddr{.{ .id = 1, .addr = addr }};
    const node: ?*node_mod.Node = try node_mod.Node.start(gpa, io, .{
        .id = 1,
        .listen = addr,
        .peers = &peers,
        .data_dir = dir,
        .tick_ms = 20,
        .wal_sync = .strict,
        // 第50轮：内存点数 > 1500 就自动落盘，保留 512 点（1 块），100ms 巡检一次
        .sst_flush_rows = 1500,
        .sst_check_ms = 100,
        .sst_keep_rows = 512,
    });
    defer if (node) |n| n.stop();

    const cc = struct { io: std.Io, addr: []const u8 }{ .io = io, .addr = addr };
    try waitUntil(io, 200, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const r = ctl(x.io, x.addr, "STATUS") catch return false;
            defer gpa.free(r);
            return std.mem.indexOf(u8, r, "role=leader") != null;
        }
    }.p);
    {
        const cmd = try std.fmt.allocPrint(gpa, "ADD_NODE 1 {s}", .{addr});
        defer gpa.free(cmd);
        const r = try ctlRetry(io, addr, cmd);
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }
    {
        const r = try ctlRetry(io, addr, "CREATE_VGROUP 1 1");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }
    try waitUntil(io, 200, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const gi = groupInfo(x.io, x.addr, 1) catch return false;
            return gi.role == .leader;
        }
    }.p);

    // 一次 BATCH 写 3000 点（ts = k*10，value = 1 → count=3000 sum=3000）
    {
        var cmd: std.ArrayList(u8) = .empty;
        defer cmd.deinit(gpa);
        try cmd.appendSlice(gpa, "BATCH sst_auto");
        for (0..3000) |k| {
            var buf: [48]u8 = undefined;
            const part = try std.fmt.bufPrint(&buf, " {d} 1", .{k * 10});
            try cmd.appendSlice(gpa, part);
        }
        const r = try ctlRetry(io, addr, cmd.items);
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }

    // 等自动落盘：SHOW_TABLES 里 segs ≥ 1 且 mem_rows < 3000
    const sc = struct { io: std.Io, addr: []const u8 }{ .io = io, .addr = addr };
    try waitUntil(io, 200, sc, struct {
        fn p(x: @TypeOf(sc)) !bool {
            const r = ctl(x.io, x.addr, "SHOW_TABLES 1") catch return false;
            defer gpa.free(r);
            if (std.mem.indexOf(u8, r, "rows=3000") == null) return false;
            if (std.mem.indexOf(u8, r, "segs=") == null) return false;
            return std.mem.indexOf(u8, r, "segs=0") == null and std.mem.indexOf(u8, r, "mem_rows=3000") == null;
        }
    }.p);
    {
        const r = try ctlRetry(io, addr, "SHOW_TABLES 1");
        defer gpa.free(r);
        std.debug.print("集成测试：自动 SST 落盘 → {s}\n", .{r});
    }
    // 落盘后查询仍一致（段 + 内存）
    {
        const r = try ctlRetry(io, addr, "AGG sst_auto 0 100000");
        defer gpa.free(r);
        try std.testing.expect(std.mem.indexOf(u8, r, "count=3000") != null);
        try std.testing.expect(std.mem.indexOf(u8, r, "sum=3000") != null);
    }

    // DROP_TABLE：段文件也要一起删掉（sst 目录清空）
    {
        const r = try ctlRetry(io, addr, "DROP_TABLE sst_auto");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }
    const sst_dir_path = dir ++ "/group-1/sst";
    var left: usize = 0;
    if (zzig.fsio.openDirIterable(io, sst_dir_path)) |d0| {
        var d = d0;
        defer d.close(io);
        var it = d.iterate();
        while (it.next(io) catch null) |_| left += 1;
    } else |_| {}
    try std.testing.expectEqual(@as(usize, 0), left);
    std.debug.print("集成测试：DROP_TABLE 后 sst 目录无残留（{s}）\n", .{sst_dir_path});
}

test "自动 SST 落盘 + 重启：快照只带段清单，段仍在、内存不回涨、无孤儿段（1 节点）" {
    _ = @import("test_options").rerun_nonce;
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
    const dir = "zig-test-tmp/sx-it-sstrestart";
    const snap_path = dir ++ "/group-1/snapshot";
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    const peers = [_]node_mod.PeerAddr{.{ .id = 1, .addr = addr }};
    const cfg = node_mod.Config{
        .id = 1,
        .listen = addr,
        .peers = &peers,
        .data_dir = dir,
        .tick_ms = 20,
        .compact_min_entries = 4,
        .wal_sync = .strict,
        .sst_flush_rows = 1500,
        .sst_check_ms = 100,
        .sst_keep_rows = 512,
    };
    var node: ?*node_mod.Node = try node_mod.Node.start(gpa, io, cfg);
    defer if (node) |n| n.stop();

    const cc = struct { io: std.Io, addr: []const u8 }{ .io = io, .addr = addr };
    try waitUntil(io, 200, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const r = ctl(x.io, x.addr, "STATUS") catch return false;
            defer gpa.free(r);
            return std.mem.indexOf(u8, r, "role=leader") != null;
        }
    }.p);
    {
        const cmd = try std.fmt.allocPrint(gpa, "ADD_NODE 1 {s}", .{addr});
        defer gpa.free(cmd);
        const r = try ctlRetry(io, addr, cmd);
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }
    {
        const r = try ctlRetry(io, addr, "CREATE_VGROUP 1 1");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }
    try waitUntil(io, 200, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const gi = groupInfo(x.io, x.addr, 1) catch return false;
            return gi.role == .leader;
        }
    }.p);

    // 写 4 批 × 1000 点（ts 连续，value=1）→ 4000 点
    var bi: usize = 0;
    while (bi < 4) : (bi += 1) {
        var cmd: std.ArrayList(u8) = .empty;
        defer cmd.deinit(gpa);
        try cmd.appendSlice(gpa, "BATCH sst_r");
        for (0..1000) |k| {
            var buf: [48]u8 = undefined;
            const part = try std.fmt.bufPrint(&buf, " {d} 1", .{bi * 1000 + k});
            try cmd.appendSlice(gpa, part);
        }
        const r = try ctlRetry(io, addr, cmd.items);
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }
    try waitUntil(io, 200, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const r = ctl(x.io, x.addr, "AGG sst_r 0 1000000") catch return false;
            defer gpa.free(r);
            return std.mem.indexOf(u8, r, "count=4000") != null;
        }
    }.p);

    // 等自动落盘（SHOW_TABLES 里 segs >= 1）
    try waitUntil(io, 200, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const r = ctl(x.io, x.addr, "SHOW_TABLES 1") catch return false;
            defer gpa.free(r);
            return std.mem.indexOf(u8, r, "segs=") != null and std.mem.indexOf(u8, r, "segs=0") == null;
        }
    }.p);

    // 再写 6 批（新 Raft 条目 → 触发下一份快照；此时快照应带段清单）。
    // 第66轮（修这一个用例的偶发性）：触发条件是 `idx - snap_i >= max(compact_min_entries, snap_i)`，
    // 第一份快照落在 idx=5 时阈值变成 5（要再写 5 条），原先只写 4 批 → 时而等不到新快照、
    // waitUntil 超时（§57/§59/§61/§62/§63/§64 都偶发过）。写 6 批（idx 到 11）两种情况都够。
    while (bi < 10) : (bi += 1) {
        var cmd: std.ArrayList(u8) = .empty;
        defer cmd.deinit(gpa);
        try cmd.appendSlice(gpa, "BATCH sst_r");
        for (0..1000) |k| {
            var buf: [48]u8 = undefined;
            const part = try std.fmt.bufPrint(&buf, " {d} 1", .{bi * 1000 + k});
            try cmd.appendSlice(gpa, part);
        }
        const r = try ctlRetry(io, addr, cmd.items);
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }
    // 等快照文件里出现段清单（清单带着 ".sst" 文件名）
    const sc = struct { io: std.Io, path: []const u8 }{ .io = io, .path = snap_path };
    try waitUntil(io, 300, sc, struct {
        fn p(x: @TypeOf(sc)) !bool {
            const data = zzig.fsio.readFileAlloc(x.io, gpa, x.path, 1 << 30) catch return false;
            defer gpa.free(data);
            return std.mem.indexOf(u8, data, ".sst") != null;
        }
    }.p);

    // 重启（同目录、同配置）
    node.?.stop();
    node = null;
    node = try node_mod.Node.start(gpa, io, cfg);

    // 重启后口径：总数仍是 10000（段 + 内存），且内存没有回涨到全量
    try waitUntil(io, 400, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const r = ctl(x.io, x.addr, "AGG sst_r 0 10000000") catch return false;
            defer gpa.free(r);
            return std.mem.indexOf(u8, r, "count=10000") != null;
        }
    }.p);
    {
        const r = try ctlRetry(io, addr, "SHOW_TABLES 1");
        defer gpa.free(r);
        std.debug.print("集成测试：重启后 SHOW_TABLES → {s}\n", .{r});
        try std.testing.expect(std.mem.indexOf(u8, r, "rows=10000") != null);
        try std.testing.expect(std.mem.indexOf(u8, r, "segs=0") == null);
        try std.testing.expect(std.mem.indexOf(u8, r, "mem_rows=10000") == null);
    }
    // 段目录里的 .sst 文件数 == 表引用的段数（没留下孤儿）
    // 第71轮：这两次读不是原子的 —— 自动落盘线程可能正好在「数文件」与「读 segs」之间又落一个段
    // （段文件先写盘、写成功后才登记进 segments，所以中间态必然会出现差 1）→ 重试到一致（断言不放宽）
    const sst_dir_path = dir ++ "/group-1/sst";
    var sst_files: usize = 0;
    var segs_n: usize = 0;
    var tries: usize = 0;
    while (tries < 10) : (tries += 1) {
        sst_files = 0;
        if (zzig.fsio.openDirIterable(io, sst_dir_path)) |d0| {
            var d = d0;
            defer d.close(io);
            var it = d.iterate();
            while (it.next(io) catch null) |e| {
                if (std.mem.endsWith(u8, e.name, ".sst")) sst_files += 1;
            }
        } else |_| {}
        const r = try ctlRetry(io, addr, "SHOW_TABLES 1");
        defer gpa.free(r);
        const at = std.mem.indexOf(u8, r, "segs=") orelse return error.TestUnexpectedResult;
        var end = at + 5;
        while (end < r.len and r[end] >= '0' and r[end] <= '9') end += 1;
        segs_n = try std.fmt.parseInt(usize, r[at + 5 .. end], 10);
        if (segs_n == sst_files and segs_n >= 1) break;
        std.Io.sleep(io, .{ .nanoseconds = 50 * std.time.ns_per_ms }, .awake) catch {};
    }
    try std.testing.expect(sst_files >= 1);
    try std.testing.expectEqual(segs_n, sst_files);
    std.debug.print("集成测试：重启后段仍在（segs={d}，sst 文件 {d} 个，无孤儿）\n", .{ segs_n, sst_files });
}

test "SQL 子集：INSERT INTO / SELECT * / 聚合 / WHERE / INTERVAL 在真实集群可用（1 节点）" {
    _ = @import("test_options").rerun_nonce;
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
    const dir = "zig-test-tmp/sx-it-sql";
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    const peers = [_]node_mod.PeerAddr{.{ .id = 1, .addr = addr }};
    const node: ?*node_mod.Node = try node_mod.Node.start(gpa, io, .{
        .id = 1,
        .listen = addr,
        .peers = &peers,
        .data_dir = dir,
        .tick_ms = 20,
        .wal_sync = .strict,
    });
    defer if (node) |n| n.stop();

    const cc = struct { io: std.Io, addr: []const u8 }{ .io = io, .addr = addr };
    try waitUntil(io, 200, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const r = ctl(x.io, x.addr, "STATUS") catch return false;
            defer gpa.free(r);
            return std.mem.indexOf(u8, r, "role=leader") != null;
        }
    }.p);
    {
        const cmd = try std.fmt.allocPrint(gpa, "ADD_NODE 1 {s}", .{addr});
        defer gpa.free(cmd);
        const r = try ctlRetry(io, addr, cmd);
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }
    {
        const r = try ctlRetry(io, addr, "CREATE_VGROUP 1 1");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }
    try waitUntil(io, 200, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const gi = groupInfo(x.io, x.addr, 1) catch return false;
            return gi.role == .leader;
        }
    }.p);

    // 10 个点：ts = k*100（0..900），value = k（0..9）→ count=10 sum=45 avg=4.5 min=0 max=9
    for (0..10) |k| {
        var buf: [128]u8 = undefined;
        const cmd = try std.fmt.bufPrint(&buf, "INSERT INTO sql_t VALUES ({d}, {d})", .{ k * 100, k });
        const r = try ctlRetry(io, addr, cmd);
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }
    try waitUntil(io, 200, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const r = ctl(x.io, x.addr, "SELECT count(*) FROM sql_t") catch return false;
            defer gpa.free(r);
            return std.mem.indexOf(u8, r, "rows=1") != null and std.mem.indexOf(u8, r, "\n10") != null;
        }
    }.p);

    // 聚合 + WHERE
    {
        const r = try ctlRetry(io, addr, "SELECT count(*), sum(v), avg(v), min(v), max(v) FROM sql_t WHERE ts >= 0 AND ts <= 900");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=count,sum,avg,min,max rows=1\n"));
        try std.testing.expect(std.mem.indexOf(u8, r, "\n10 45 4.5 0 9") != null);
    }
    // SELECT * + BETWEEN + LIMIT
    {
        const r = try ctlRetry(io, addr, "select * from sql_t where ts BETWEEN 100 AND 300 limit 2");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=ts,value rows=2\n100 1\n200 2"));
    }
    // 第68轮：stddev 聚合（values 0..9 → 总体标准差 sqrt(8.25)）
    {
        const r = try ctlRetry(io, addr, "SELECT stddev(v) FROM sql_t");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=stddev rows=1\n"));
        const nl = std.mem.indexOfScalar(u8, r, '\n') orelse return error.TestUnexpectedResult;
        const rest = r[nl + 1 ..];
        var end: usize = 0;
        while (end < rest.len and rest[end] != '\n') end += 1;
        const got = try std.fmt.parseFloat(f64, rest[0..end]);
        try std.testing.expectApproxEqAbs(@sqrt(@as(f64, 8.25)), got, 1e-9);
    }
    // 第66轮：first / last 聚合（最早 / 最晚时间点处的值）
    {
        const r = try ctlRetry(io, addr, "SELECT first(v), last(v) FROM sql_t");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=first,last rows=1\n0 9"));
    }
    {
        const r = try ctlRetry(io, addr, "SELECT first(value), last(value) FROM sql_t WHERE ts >= 200 AND ts <= 600");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=first,last rows=1\n2 6"));
    }
    {
        // 与 INTERVAL 一起：每桶（2 点）first/last 分别是桶内首末点的值
        const r = try ctlRetry(io, addr, "SELECT first(v), last(v) FROM sql_t WHERE ts >= 0 AND ts <= 1000 INTERVAL(200ms)");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=start_ts,first,last rows=5"));
        try std.testing.expect(std.mem.indexOf(u8, r, "\n0 0 1\n") != null);
        try std.testing.expect(std.mem.indexOf(u8, r, "\n800 8 9") != null);
    }
    // 第65轮：ORDER BY ts DESC + OFFSET 分页
    {
        const r = try ctlRetry(io, addr, "SELECT * FROM sql_t ORDER BY ts DESC LIMIT 3");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=ts,value rows=3\n900 9\n800 8\n700 7"));
    }
    {
        const r = try ctlRetry(io, addr, "SELECT * FROM sql_t ORDER BY ts DESC LIMIT 2 OFFSET 3");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=ts,value rows=2\n600 6\n500 5"));
    }
    {
        const r = try ctlRetry(io, addr, "SELECT * FROM sql_t LIMIT 3 OFFSET 8");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=ts,value rows=2\n800 8\n900 9"));
    }
    // 第70轮：ORDER BY ts DESC 也支持 INTERVAL（桶按时间倒序）与单行聚合（无影响）
    {
        const r = try ctlRetry(io, addr, "SELECT count(*), sum(v) FROM sql_t WHERE ts >= 0 AND ts <= 1000 INTERVAL(200ms) ORDER BY ts DESC");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=start_ts,count,sum rows=5"));
        try std.testing.expect(std.mem.indexOf(u8, r, "\n800 2 17") != null); // 最大的桶在最前
        const r2 = try ctlRetry(io, addr, "SELECT count(*) FROM sql_t ORDER BY ts DESC");
        defer gpa.free(r2);
        try std.testing.expect(std.mem.indexOf(u8, r2, "\n10") != null);
    }
    // 第70轮：SELECT LAST_ROW(*) = 最新一行（= SELECT * ORDER BY ts DESC LIMIT 1）
    {
        const r = try ctlRetry(io, addr, "SELECT LAST_ROW(*) FROM sql_t");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=ts,value rows=1\n900 9"));
    }
    // 第71轮：count(distinct v) + SELECT DISTINCT v（去重后按值升序）
    {
        const r = try ctlRetry(io, addr, "SELECT count(distinct v) FROM sql_t");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=count_distinct rows=1\n10"));
        const r2 = try ctlRetry(io, addr, "SELECT DISTINCT v FROM sql_t WHERE ts >= 700");
        defer gpa.free(r2);
        try std.testing.expect(std.mem.startsWith(u8, r2, "OK cols=value rows=3\n7\n8\n9"));
        // count(distinct) 与 DISTINCT 在带区间时都生效；不支持 INTERVAL
        const r3 = try ctlRetry(io, addr, "SELECT count(distinct v) FROM sql_t WHERE ts >= 0 AND ts <= 300 INTERVAL(200ms)");
        defer gpa.free(r3);
        try std.testing.expect(std.mem.startsWith(u8, r3, "ERR count(distinct"));
    }
    // INTERVAL 分桶（200ms → 5 个桶，每桶 2 点；sum = 1,5,9,13,17）
    {
        const r = try ctlRetry(io, addr, "SELECT count(*), sum(value) FROM sql_t WHERE ts >= 0 AND ts <= 1000 INTERVAL(200ms)");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=start_ts,count,sum rows=5"));
        try std.testing.expect(std.mem.indexOf(u8, r, "\n0 2 1\n") != null);
        try std.testing.expect(std.mem.indexOf(u8, r, "\n800 2 17") != null);
    }
    // 第77轮：twa(v) 时间加权平均 —— ts 0..900 步长 100、v 0..9：
    // Σ v_i*100 (i=0..8) / 900 = 100*36/900 = 4
    {
        const r = try ctlRetry(io, addr, "SELECT twa(v) FROM sql_t");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=twa rows=1\n4"));
        // 区间收窄：ts 0..200 → v 0,1,2 → area = 0*100 + 1*100 = 100；span 200 → 0.5
        const r2 = try ctlRetry(io, addr, "SELECT twa(v) FROM sql_t WHERE ts >= 0 AND ts <= 200");
        defer gpa.free(r2);
        try std.testing.expect(std.mem.startsWith(u8, r2, "OK cols=twa rows=1\n0.5"));
        // INTERVAL 分窗不接受 twa
        const r3 = try ctlRetry(io, addr, "SELECT twa(v) FROM sql_t INTERVAL(200ms)");
        defer gpa.free(r3);
        try std.testing.expect(std.mem.startsWith(u8, r3, "ERR twa(…) 不支持 INTERVAL"));
    }
    // 第76轮：SLIDING 滑动窗口 —— WHERE ts BETWEEN 0 AND 400 + INTERVAL(200ms) SLIDING(100ms)
    // 窗口起点 0/100/200/300/400，窗口长度 200ms（闭区间 → 覆盖 [bs, bs+199]）
    {
        const r = try ctlRetry(io, addr, "SELECT count(*) FROM sql_t WHERE ts >= 0 AND ts <= 400 INTERVAL(200ms) SLIDING(100ms)");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=start_ts,count rows=5"));
        try std.testing.expect(std.mem.indexOf(u8, r, "\n0 2\n100 2\n200 2\n300 2\n400 1") != null);
        const r2 = try ctlRetry(io, addr, "SELECT sum(v) FROM sql_t WHERE ts >= 0 AND ts <= 400 INTERVAL(200ms) SLIDING(100ms)");
        defer gpa.free(r2);
        try std.testing.expect(std.mem.indexOf(u8, r2, "\n0 1\n100 3\n200 5\n300 7\n400 4") != null);
        // 不写 WHERE：对齐基准取第一个数据点（ts 0）→ 10 个窗口，最后一个只剩 ts 900
        const r3 = try ctlRetry(io, addr, "SELECT count(*) FROM sql_t INTERVAL(200ms) SLIDING(100ms)");
        defer gpa.free(r3);
        try std.testing.expect(std.mem.startsWith(u8, r3, "OK cols=start_ts,count rows=10"));
        try std.testing.expect(std.mem.indexOf(u8, r3, "\n900 1") != null);
        // SLIDING == INTERVAL 时等于普通分桶（走老路径）
        const r4 = try ctlRetry(io, addr, "SELECT count(*) FROM sql_t WHERE ts >= 0 AND ts <= 400 INTERVAL(200ms) SLIDING(200ms)");
        defer gpa.free(r4);
        try std.testing.expect(std.mem.startsWith(u8, r4, "OK cols=start_ts,count rows=3"));
    }
    // 第75轮：FILL（空桶补齐）—— ts BETWEEN 0 AND 200 + INTERVAL(50ms)：
    // 有数据的桶是 0（ts 0）/ 100（ts 100）/ 200（ts 200），50 与 150 是空桶
    {
        const r = try ctlRetry(io, addr, "SELECT count(*) FROM sql_t WHERE ts BETWEEN 0 AND 200 INTERVAL(50ms) FILL(VALUE, -1)");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=start_ts,count rows=5"));
        try std.testing.expect(std.mem.indexOf(u8, r, "\n0 1\n50 -1\n100 1\n150 -1\n200 1") != null);
        const r2 = try ctlRetry(io, addr, "SELECT count(*) FROM sql_t WHERE ts BETWEEN 0 AND 200 INTERVAL(50ms) FILL(NULL)");
        defer gpa.free(r2);
        try std.testing.expect(std.mem.indexOf(u8, r2, "\n50 NULL\n100 1\n150 NULL") != null);
        const r3 = try ctlRetry(io, addr, "SELECT count(*) FROM sql_t WHERE ts BETWEEN 0 AND 200 INTERVAL(50ms) FILL(PREV)");
        defer gpa.free(r3);
        try std.testing.expect(std.mem.indexOf(u8, r3, "\n0 1\n50 1\n100 1\n150 1\n200 1") != null);
        // LINEAR：sum(v) 在有数据的桶是 0 / 1 / 2 → 中间桶插值 0.5 / 1.5
        const r4 = try ctlRetry(io, addr, "SELECT sum(v) FROM sql_t WHERE ts BETWEEN 0 AND 200 INTERVAL(50ms) FILL(LINEAR)");
        defer gpa.free(r4);
        try std.testing.expect(std.mem.indexOf(u8, r4, "\n0 0\n50 0.5\n100 1\n150 1.5\n200 2") != null);
        // FILL(NONE) = 老行为（只输出非空桶）
        const r5 = try ctlRetry(io, addr, "SELECT count(*) FROM sql_t WHERE ts BETWEEN 0 AND 200 INTERVAL(50ms) FILL(NONE)");
        defer gpa.free(r5);
        try std.testing.expect(std.mem.startsWith(u8, r5, "OK cols=start_ts,count rows=3"));
    }
    // 严格不等号：ts > 100 AND ts < 900 → ts 200..800 共 7 点
    {
        const r = try ctlRetry(io, addr, "SELECT count(*) FROM sql_t WHERE ts > 100 AND ts < 900");
        defer gpa.free(r);
        try std.testing.expect(std.mem.indexOf(u8, r, "\n7") != null);
    }
    // 语法错误 → 明确中文报错（不是崩/不是静默）
    {
        const r = try ctlRetry(io, addr, "SELECT count(*) FROM sql_t WHERE ts >");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "ERR SQL 解析失败："));
    }
    // 第74轮：值列过滤（v > 1 → 值 2..9 共 8 点；`>= AND <=` 收窄；SELECT * 也能过滤）
    {
        const r = try ctlRetry(io, addr, "SELECT count(*) FROM sql_t WHERE v > 1");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=count rows=1\n8"));
        const r2 = try ctlRetry(io, addr, "SELECT count(*), sum(v) FROM sql_t WHERE v >= 2 AND v <= 4");
        defer gpa.free(r2);
        try std.testing.expect(std.mem.startsWith(u8, r2, "OK cols=count,sum rows=1\n3 9"));
        const r3 = try ctlRetry(io, addr, "SELECT * FROM sql_t WHERE v > 7 LIMIT 1");
        defer gpa.free(r3);
        try std.testing.expect(std.mem.startsWith(u8, r3, "OK cols=ts,value rows=1"));
        try std.testing.expect(std.mem.indexOf(u8, r3, "\n800 8") != null);
    }
    // SQL 写入后旧接口也查得到
    {
        const r = try ctlRetry(io, addr, "AGG sql_t 0 1000");
        defer gpa.free(r);
        try std.testing.expect(std.mem.indexOf(u8, r, "count=10") != null);
    }
    std.debug.print("集成测试：SQL 子集（INSERT INTO / SELECT / WHERE / INTERVAL / 报错）全部符合预期\n", .{});
}

test "第56轮 多列 schema：CREATE TABLE / 多值 INSERT / SELECT 按列 / SELECT * 在真实集群可用（1 节点）" {
    _ = @import("test_options").rerun_nonce;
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
    const dir = "zig-test-tmp/sx-it-multicol";
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    const peers = [_]node_mod.PeerAddr{.{ .id = 1, .addr = addr }};
    const node: ?*node_mod.Node = try node_mod.Node.start(gpa, io, .{
        .id = 1,
        .listen = addr,
        .peers = &peers,
        .data_dir = dir,
        .tick_ms = 20,
        .wal_sync = .strict,
    });
    defer if (node) |n| n.stop();

    const cc = struct { io: std.Io, addr: []const u8 }{ .io = io, .addr = addr };
    try waitUntil(io, 200, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const r = ctl(x.io, x.addr, "STATUS") catch return false;
            defer gpa.free(r);
            return std.mem.indexOf(u8, r, "role=leader") != null;
        }
    }.p);
    {
        const cmd = try std.fmt.allocPrint(gpa, "ADD_NODE 1 {s}", .{addr});
        defer gpa.free(cmd);
        const r = try ctlRetry(io, addr, cmd);
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }
    {
        const r = try ctlRetry(io, addr, "CREATE_VGROUP 1 1");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }
    try waitUntil(io, 200, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const gi = groupInfo(x.io, x.addr, 1) catch return false;
            return gi.role == .leader;
        }
    }.p);

    // 建表（3 列）+ 重复建表幂等
    {
        const r = try ctlRetry(io, addr, "CREATE TABLE mc (cpu, mem, disk)");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }
    {
        const r = try ctlRetry(io, addr, "CREATE TABLE mc (cpu, mem, disk)");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }

    // 20 行：ts=k*100，cpu=k，mem=k*10，disk=100+k（k=0..19）
    for (0..20) |k| {
        var buf: [160]u8 = undefined;
        const cmd = try std.fmt.bufPrint(&buf, "INSERT INTO mc VALUES ({d}, {d}, {d}, {d})", .{ k * 100, k, k * 10, 100 + k });
        const r = try ctlRetry(io, addr, cmd);
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }
    try waitUntil(io, 200, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const r = ctl(x.io, x.addr, "SELECT count(*) FROM mc") catch return false;
            defer gpa.free(r);
            return std.mem.indexOf(u8, r, "rows=1") != null and std.mem.indexOf(u8, r, "\n20") != null;
        }
    }.p);

    // 按列聚合：cpu 的 sum = 0+..+19 = 190
    {
        const r = try ctlRetry(io, addr, "SELECT sum(cpu), max(cpu) FROM mc WHERE ts >= 0 AND ts <= 1900");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=sum,max rows=1\n"));
        try std.testing.expect(std.mem.indexOf(u8, r, "\n190 19") != null);
    }
    // 第 3 列：disk 在 ts<=900 内的 max = 109（k=0..9）
    {
        const r = try ctlRetry(io, addr, "SELECT max(disk) FROM mc WHERE ts >= 0 AND ts <= 900");
        defer gpa.free(r);
        try std.testing.expect(std.mem.indexOf(u8, r, "\n109") != null);
    }
    // SELECT *：列名取 schema，行里带全部列值
    {
        const r = try ctlRetry(io, addr, "SELECT * FROM mc WHERE ts = 300");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=ts,cpu,mem,disk rows=1\n"));
        try std.testing.expect(std.mem.indexOf(u8, r, "\n300 3 30 103") != null);
    }
    // 窗口聚合按列（mem 每 500ms 一桶）：0..1900 → 4 桶
    {
        const r = try ctlRetry(io, addr, "SELECT count(*), sum(mem) FROM mc WHERE ts >= 0 AND ts <= 1900 INTERVAL(500)");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=start_ts,count,sum rows=4"));
        // 第 1 桶 = k 0..4 → mem = 0+10+20+30+40 = 100
        try std.testing.expect(std.mem.indexOf(u8, r, "\n0 5 100") != null);
    }
    // 未知列 → 明确报错
    {
        const r = try ctlRetry(io, addr, "SELECT avg(foo) FROM mc");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "ERR unknown_column"));
    }
    // 同一查询里混两列 → 明确报错
    {
        const r = try ctlRetry(io, addr, "SELECT avg(cpu), max(disk) FROM mc");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "ERR 一次查询里的聚合只能针对同一列"));
    }
    std.debug.print("集成测试：多列 schema（CREATE TABLE / 多值 INSERT / 按列聚合 / SELECT * / 报错）全部符合预期\n", .{});
}

test "第57轮 超级表：CREATE STABLE / INSERT TAGS / WHERE tag / GROUP BY tag（1 节点）" {
    _ = @import("test_options").rerun_nonce;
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
    const dir = "zig-test-tmp/sx-it-stable";
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    const peers = [_]node_mod.PeerAddr{.{ .id = 1, .addr = addr }};
    const node: ?*node_mod.Node = try node_mod.Node.start(gpa, io, .{
        .id = 1,
        .listen = addr,
        .peers = &peers,
        .data_dir = dir,
        .tick_ms = 20,
        .wal_sync = .strict,
    });
    defer if (node) |n| n.stop();

    const cc = struct { io: std.Io, addr: []const u8 }{ .io = io, .addr = addr };
    try waitUntil(io, 200, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const r = ctl(x.io, x.addr, "STATUS") catch return false;
            defer gpa.free(r);
            return std.mem.indexOf(u8, r, "role=leader") != null;
        }
    }.p);
    {
        const cmd = try std.fmt.allocPrint(gpa, "ADD_NODE 1 {s}", .{addr});
        defer gpa.free(cmd);
        const r = try ctlRetry(io, addr, cmd);
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }
    {
        const r = try ctlRetry(io, addr, "CREATE_VGROUP 1 1");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }
    try waitUntil(io, 200, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const gi = groupInfo(x.io, x.addr, 1) catch return false;
            return gi.role == .leader;
        }
    }.p);

    // 建超级表（2 值列 + 2 tag）+ 幂等
    {
        const r = try ctlRetry(io, addr, "CREATE STABLE st (cpu, mem) TAGS (host, idc)");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }
    {
        const r = try ctlRetry(io, addr, "CREATE STABLE st (cpu, mem) TAGS (host, idc)");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }

    // 3 个子表：h1/i1（2 行）、h2/i1（1 行）、h3/i2（1 行）
    const rows = [_]struct { tags: []const u8, ts: i64, cpu: i64, mem: i64 }{
        .{ .tags = "'h1', 'i1'", .ts = 0, .cpu = 1, .mem = 10 },
        .{ .tags = "'h1', 'i1'", .ts = 100, .cpu = 2, .mem = 20 },
        .{ .tags = "'h2', 'i1'", .ts = 0, .cpu = 5, .mem = 50 },
        .{ .tags = "'h3', 'i2'", .ts = 0, .cpu = 7, .mem = 70 },
    };
    for (rows) |r0| {
        var buf: [200]u8 = undefined;
        const cmd = try std.fmt.bufPrint(&buf, "INSERT INTO st TAGS ({s}) VALUES ({d}, {d}, {d})", .{ r0.tags, r0.ts, r0.cpu, r0.mem });
        const r = try ctlRetry(io, addr, cmd);
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }
    try waitUntil(io, 200, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const r = ctl(x.io, x.addr, "SELECT count(*) FROM st") catch return false;
            defer gpa.free(r);
            return std.mem.indexOf(u8, r, "rows=1") != null and std.mem.indexOf(u8, r, "\n4") != null;
        }
    }.p);

    // 全部子表合计：cpu = 1+2+5+7 = 15
    {
        const r = try ctlRetry(io, addr, "SELECT sum(cpu) FROM st");
        defer gpa.free(r);
        try std.testing.expect(std.mem.indexOf(u8, r, "\n15") != null);
    }
    // tag 过滤：host = 'h1' → cpu = 3
    {
        const r = try ctlRetry(io, addr, "SELECT sum(cpu) FROM st WHERE host = 'h1'");
        defer gpa.free(r);
        try std.testing.expect(std.mem.indexOf(u8, r, "\n3") != null);
    }
    // tag 过滤 + 时间范围：idc = 'i1' 且 ts <= 100 → mem = 10+20+50 = 80
    {
        const r = try ctlRetry(io, addr, "SELECT sum(mem) FROM st WHERE idc = 'i1' AND ts >= 0 AND ts <= 1000");
        defer gpa.free(r);
        try std.testing.expect(std.mem.indexOf(u8, r, "\n80") != null);
    }
    // GROUP BY host：3 组
    {
        const r = try ctlRetry(io, addr, "SELECT count(*), sum(mem) FROM st GROUP BY host");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=host,count,sum rows=3"));
        try std.testing.expect(std.mem.indexOf(u8, r, "\nh1 2 30\n") != null);
        try std.testing.expect(std.mem.indexOf(u8, r, "\nh2 1 50\n") != null);
        try std.testing.expect(std.mem.indexOf(u8, r, "\nh3 1 70") != null);
    }
    // GROUP BY + WHERE tag
    {
        const r = try ctlRetry(io, addr, "SELECT sum(cpu) FROM st WHERE idc = 'i1' GROUP BY host");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=host,sum rows=2"));
        try std.testing.expect(std.mem.indexOf(u8, r, "\nh1 3\n") != null);
        try std.testing.expect(std.mem.indexOf(u8, r, "\nh2 5") != null);
    }
    // 没命中的 tag → rows=0
    {
        const r = try ctlRetry(io, addr, "SELECT count(*) FROM st WHERE host = 'nope'");
        defer gpa.free(r);
        try std.testing.expect(std.mem.indexOf(u8, r, "rows=0") != null);
    }
    // 报错要明确
    {
        const r = try ctlRetry(io, addr, "SELECT avg(foo) FROM st");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "ERR unknown_column"));
    }
    {
        const r = try ctlRetry(io, addr, "SELECT avg(cpu) FROM st WHERE nope = 'x'");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "ERR unknown_tag"));
    }
    {
        // 第59轮：SELECT * FROM <stable> 现在可用（合并输出 + 前置 tag 列）
        const r = try ctlRetry(io, addr, "SELECT * FROM st");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=host,idc,ts,cpu,mem rows=4"));
    }
    // SHOW_TABLES：超级表一行（stable cols=2 tags=2 subtables=3），子表不单独列出
    {
        const r = try ctlRetry(io, addr, "SHOW_TABLES 1");
        defer gpa.free(r);
        try std.testing.expect(std.mem.indexOf(u8, r, "st stable cols=2 tags=2 subtables=3") != null);
        try std.testing.expect(std.mem.indexOf(u8, r, "#") == null);
    }
    std.debug.print("集成测试：超级表（CREATE STABLE / INSERT TAGS / WHERE tag / GROUP BY / 报错）全部符合预期\n", .{});
}

test "第59轮 超级表查询补全：多 tag GROUP BY + SELECT * FROM stable 合并输出 + 全 tag 过滤 O(1)（1 节点）" {
    _ = @import("test_options").rerun_nonce;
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
    const dir = "zig-test-tmp/sx-it-st59";
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    const peers = [_]node_mod.PeerAddr{.{ .id = 1, .addr = addr }};
    const node: ?*node_mod.Node = try node_mod.Node.start(gpa, io, .{
        .id = 1,
        .listen = addr,
        .peers = &peers,
        .data_dir = dir,
        .tick_ms = 20,
        .wal_sync = .strict,
    });
    defer if (node) |n| n.stop();

    const cc = struct { io: std.Io, addr: []const u8 }{ .io = io, .addr = addr };
    try waitUntil(io, 200, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const r = ctl(x.io, x.addr, "STATUS") catch return false;
            defer gpa.free(r);
            return std.mem.indexOf(u8, r, "role=leader") != null;
        }
    }.p);
    {
        const cmd = try std.fmt.allocPrint(gpa, "ADD_NODE 1 {s}", .{addr});
        defer gpa.free(cmd);
        const r = try ctlRetry(io, addr, cmd);
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }
    {
        const r = try ctlRetry(io, addr, "CREATE_VGROUP 1 1");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }
    try waitUntil(io, 200, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const gi = groupInfo(x.io, x.addr, 1) catch return false;
            return gi.role == .leader;
        }
    }.p);

    {
        const r = try ctlRetry(io, addr, "CREATE STABLE st (cpu, mem) TAGS (host, idc)");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }

    // 3 个子表：h1/i1（ts 0、100）、h2/i1（ts 0）、h3/i2（ts 0）
    const rows = [_]struct { tags: []const u8, ts: i64, cpu: i64, mem: i64 }{
        .{ .tags = "'h1', 'i1'", .ts = 0, .cpu = 1, .mem = 10 },
        .{ .tags = "'h1', 'i1'", .ts = 100, .cpu = 2, .mem = 20 },
        .{ .tags = "'h2', 'i1'", .ts = 0, .cpu = 5, .mem = 50 },
        .{ .tags = "'h3', 'i2'", .ts = 0, .cpu = 7, .mem = 70 },
    };
    for (rows) |r0| {
        var buf: [200]u8 = undefined;
        const cmd = try std.fmt.bufPrint(&buf, "INSERT INTO st TAGS ({s}) VALUES ({d}, {d}, {d})", .{ r0.tags, r0.ts, r0.cpu, r0.mem });
        const r = try ctlRetry(io, addr, cmd);
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }
    try waitUntil(io, 200, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const r = ctl(x.io, x.addr, "SELECT count(*) FROM st") catch return false;
            defer gpa.free(r);
            return std.mem.indexOf(u8, r, "rows=1") != null and std.mem.indexOf(u8, r, "\n4") != null;
        }
    }.p);

    // --- 多 tag GROUP BY：3 组（h1/i1、h2/i1、h3/i2）---
    {
        const r = try ctlRetry(io, addr, "SELECT count(*), sum(mem) FROM st GROUP BY host, idc");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=host,idc,count,sum rows=3"));
        try std.testing.expect(std.mem.indexOf(u8, r, "\nh1 i1 2 30\n") != null);
        try std.testing.expect(std.mem.indexOf(u8, r, "\nh2 i1 1 50\n") != null);
        try std.testing.expect(std.mem.indexOf(u8, r, "\nh3 i2 1 70") != null);
    }
    // 多 tag GROUP BY + WHERE tag（收窄到一个 tag 的两个值 → 2 组）
    {
        const r = try ctlRetry(io, addr, "SELECT sum(cpu) FROM st WHERE idc = 'i1' GROUP BY host, idc");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=host,idc,sum rows=2"));
        try std.testing.expect(std.mem.indexOf(u8, r, "\nh1 i1 3\n") != null);
        try std.testing.expect(std.mem.indexOf(u8, r, "\nh2 i1 5") != null);
    }
    // 多 tag GROUP BY + 时间窗（INTERVAL）：h1/i1 两行分属 2 个桶
    {
        const r = try ctlRetry(io, addr, "SELECT count(*) FROM st WHERE host = 'h1' GROUP BY host, idc INTERVAL(50)");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=host,idc,start_ts,count rows=2"));
        try std.testing.expect(std.mem.indexOf(u8, r, "\nh1 i1 0 1\n") != null);
        try std.testing.expect(std.mem.indexOf(u8, r, "\nh1 i1 100 1") != null);
    }
    // GROUP BY 写未知 tag → 明确报错
    {
        const r = try ctlRetry(io, addr, "SELECT count(*) FROM st GROUP BY host, nope");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "ERR unknown_tag"));
    }

    // --- SELECT * FROM <stable>：各子表行合并 + 前置 tag 列，按 ts 升序 ---
    {
        const r = try ctlRetry(io, addr, "SELECT * FROM st");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=host,idc,ts,cpu,mem rows=4\n" ++
            "h1 i1 0 1 10\n" ++
            "h2 i1 0 5 50\n" ++
            "h3 i2 0 7 70\n" ++
            "h1 i1 100 2 20"));
    }
    // LIMIT 跨子表生效（取最前面的 2 行）
    {
        const r = try ctlRetry(io, addr, "SELECT * FROM st LIMIT 2");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=host,idc,ts,cpu,mem rows=2\n" ++
            "h1 i1 0 1 10\n" ++
            "h2 i1 0 5 50"));
    }
    // tag 过滤 + SELECT *
    {
        const r = try ctlRetry(io, addr, "SELECT * FROM st WHERE host = 'h1'");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=host,idc,ts,cpu,mem rows=2\n"));
        try std.testing.expect(std.mem.indexOf(u8, r, "\nh1 i1 0 1 10") != null);
        try std.testing.expect(std.mem.indexOf(u8, r, "\nh1 i1 100 2 20") != null);
    }
    // 时间范围 + SELECT *（只要 ts >= 100 那行）
    {
        const r = try ctlRetry(io, addr, "SELECT * FROM st WHERE ts >= 50");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=host,idc,ts,cpu,mem rows=1\n"));
        try std.testing.expect(std.mem.indexOf(u8, r, "\nh1 i1 100 2 20") != null);
    }
    // 没命中的 tag → 0 行
    {
        const r = try ctlRetry(io, addr, "SELECT * FROM st WHERE host = 'nope'");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=host,idc,ts,cpu,mem rows=0"));
    }
    // SELECT * + GROUP BY → 明确报错
    {
        const r = try ctlRetry(io, addr, "SELECT * FROM st GROUP BY host");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "ERR 超级表 st 的 SELECT * 不能和 GROUP BY 一起用"));
    }

    // --- 全 tag 等值过滤：走子表哈希索引 O(1)（结果与线性扫一致）---
    {
        const r = try ctlRetry(io, addr, "SELECT sum(cpu), count(*) FROM st WHERE host = 'h1' AND idc = 'i1'");
        defer gpa.free(r);
        try std.testing.expect(std.mem.indexOf(u8, r, "\n3 2") != null);
    }
    {
        const r = try ctlRetry(io, addr, "SELECT count(*) FROM st WHERE host = 'h9' AND idc = 'i1'");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=count rows=0"));
    }
    {
        // tag 顺序写反也要命中（按 tag 定义顺序建键）
        const r = try ctlRetry(io, addr, "SELECT sum(mem) FROM st WHERE idc = 'i2' AND host = 'h3'");
        defer gpa.free(r);
        try std.testing.expect(std.mem.indexOf(u8, r, "\n70") != null);
    }
    std.debug.print("集成测试：超级表查询补全（多 tag GROUP BY / SELECT * 合并 / 全 tag 过滤 O(1)）全部符合预期\n", .{});
}

test "第60轮 超级表 tag 过滤增强：!= / LIKE / IN（1 节点）" {
    _ = @import("test_options").rerun_nonce;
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
    const dir = "zig-test-tmp/sx-it-st60";
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    const peers = [_]node_mod.PeerAddr{.{ .id = 1, .addr = addr }};
    const node: ?*node_mod.Node = try node_mod.Node.start(gpa, io, .{
        .id = 1,
        .listen = addr,
        .peers = &peers,
        .data_dir = dir,
        .tick_ms = 20,
        .wal_sync = .strict,
    });
    defer if (node) |n| n.stop();

    const cc = struct { io: std.Io, addr: []const u8 }{ .io = io, .addr = addr };
    try waitUntil(io, 200, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const r = ctl(x.io, x.addr, "STATUS") catch return false;
            defer gpa.free(r);
            return std.mem.indexOf(u8, r, "role=leader") != null;
        }
    }.p);
    {
        const cmd = try std.fmt.allocPrint(gpa, "ADD_NODE 1 {s}", .{addr});
        defer gpa.free(cmd);
        const r = try ctlRetry(io, addr, cmd);
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }
    {
        const r = try ctlRetry(io, addr, "CREATE_VGROUP 1 1");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }
    try waitUntil(io, 200, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const gi = groupInfo(x.io, x.addr, 1) catch return false;
            return gi.role == .leader;
        }
    }.p);
    {
        const r = try ctlRetry(io, addr, "CREATE STABLE st (cpu, mem) TAGS (host, idc)");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }

    // h1/i1（ts 0、100，cpu 1+2）、h2/i1（cpu 5）、h3/i2（cpu 7）
    const rows = [_]struct { tags: []const u8, ts: i64, cpu: i64, mem: i64 }{
        .{ .tags = "'h1', 'i1'", .ts = 0, .cpu = 1, .mem = 10 },
        .{ .tags = "'h1', 'i1'", .ts = 100, .cpu = 2, .mem = 20 },
        .{ .tags = "'h2', 'i1'", .ts = 0, .cpu = 5, .mem = 50 },
        .{ .tags = "'h3', 'i2'", .ts = 0, .cpu = 7, .mem = 70 },
    };
    for (rows) |r0| {
        var buf: [200]u8 = undefined;
        const cmd = try std.fmt.bufPrint(&buf, "INSERT INTO st TAGS ({s}) VALUES ({d}, {d}, {d})", .{ r0.tags, r0.ts, r0.cpu, r0.mem });
        const r = try ctlRetry(io, addr, cmd);
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
    }
    try waitUntil(io, 200, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const r = ctl(x.io, x.addr, "SELECT count(*) FROM st") catch return false;
            defer gpa.free(r);
            return std.mem.indexOf(u8, r, "rows=1") != null and std.mem.indexOf(u8, r, "\n4") != null;
        }
    }.p);

    // `!=`：host != 'h1' → h2/i1 + h3/i2（2 行，cpu = 5+7 = 12）
    {
        const r = try ctlRetry(io, addr, "SELECT count(*), sum(cpu) FROM st WHERE host != 'h1'");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=count,sum rows=1\n"));
        try std.testing.expect(std.mem.indexOf(u8, r, "\n2 12") != null);
    }
    // `!=` + 等值混合：host != 'h1' AND idc = 'i1' → 只剩 h2/i1（cpu 5）
    {
        const r = try ctlRetry(io, addr, "SELECT sum(cpu) FROM st WHERE host != 'h1' AND idc = 'i1'");
        defer gpa.free(r);
        try std.testing.expect(std.mem.indexOf(u8, r, "\n5") != null);
    }
    // LIKE 前缀：'h%' → 全部 4 行；'h_' → 也都是（host 都是 2 字符）
    {
        const r = try ctlRetry(io, addr, "SELECT count(*) FROM st WHERE host LIKE 'h%'");
        defer gpa.free(r);
        try std.testing.expect(std.mem.indexOf(u8, r, "\n4") != null);
    }
    {
        const r = try ctlRetry(io, addr, "SELECT count(*) FROM st WHERE host LIKE 'h_'");
        defer gpa.free(r);
        try std.testing.expect(std.mem.indexOf(u8, r, "\n4") != null);
    }
    // LIKE 不匹配：'h_' 遇到 3 字符 host 就不过（用 idc 试：'i%' 命中、'x%' 不命中）
    {
        const r = try ctlRetry(io, addr, "SELECT count(*) FROM st WHERE idc LIKE 'i%'");
        defer gpa.free(r);
        try std.testing.expect(std.mem.indexOf(u8, r, "\n4") != null);
    }
    {
        const r = try ctlRetry(io, addr, "SELECT count(*) FROM st WHERE idc LIKE 'x%'");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=count rows=0"));
    }
    // LIKE + 等值：host LIKE 'h_' AND idc = 'i2' → h3/i2（mem 70）
    {
        const r = try ctlRetry(io, addr, "SELECT sum(mem) FROM st WHERE host LIKE 'h_' AND idc = 'i2'");
        defer gpa.free(r);
        try std.testing.expect(std.mem.indexOf(u8, r, "\n70") != null);
    }
    // IN：('h1','h3') → 3 行（h1 两行 + h3 一行）；单值 ('h3') → mem 70
    {
        const r = try ctlRetry(io, addr, "SELECT count(*), sum(cpu) FROM st WHERE host IN ('h1','h3')");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=count,sum rows=1\n"));
        try std.testing.expect(std.mem.indexOf(u8, r, "\n3 10") != null);
    }
    {
        const r = try ctlRetry(io, addr, "SELECT sum(mem) FROM st WHERE host IN ('h3')");
        defer gpa.free(r);
        try std.testing.expect(std.mem.indexOf(u8, r, "\n70") != null);
    }
    // IN 不存在的值 → 0 行
    {
        const r = try ctlRetry(io, addr, "SELECT count(*) FROM st WHERE host IN ('h9','h8')");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=count rows=0"));
    }
    // tag 过滤 + GROUP BY：host IN ('h1','h3') GROUP BY host → h1 2 行 / h3 1 行
    {
        const r = try ctlRetry(io, addr, "SELECT count(*) FROM st WHERE host IN ('h1','h3') GROUP BY host");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=host,count rows=2"));
        try std.testing.expect(std.mem.indexOf(u8, r, "\nh1 2\n") != null);
        try std.testing.expect(std.mem.indexOf(u8, r, "\nh3 1") != null);
    }
    // SELECT * + `!=`：只剩 h2/i1 与 h3/i2 两行
    {
        const r = try ctlRetry(io, addr, "SELECT * FROM st WHERE host != 'h1'");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "OK cols=host,idc,ts,cpu,mem rows=2\n"));
        try std.testing.expect(std.mem.indexOf(u8, r, "\nh2 i1 0 5 50") != null);
        try std.testing.expect(std.mem.indexOf(u8, r, "\nh3 i2 0 7 70") != null);
    }
    // 全 tag 等值过滤仍走哈希索引 O(1)（回归确认）
    {
        const r = try ctlRetry(io, addr, "SELECT sum(cpu) FROM st WHERE host = 'h1' AND idc = 'i1'");
        defer gpa.free(r);
        try std.testing.expect(std.mem.indexOf(u8, r, "\n3") != null);
    }
    // 语法错误要明确：IN 缺右括号 / LIKE 缺字符串字面量
    {
        const r = try ctlRetry(io, addr, "SELECT count(*) FROM st WHERE host IN ('h1'");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "ERR SQL 解析失败"));
    }
    {
        const r = try ctlRetry(io, addr, "SELECT count(*) FROM st WHERE host LIKE h1");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "ERR SQL 解析失败"));
    }
    std.debug.print("集成测试：tag 过滤增强（!= / LIKE / IN + 混合条件）全部符合预期\n", .{});
}

/// 带重试的 ctl（Windows 回环偶发 CONNECTION_ABORTED，测试里容几次重试）
fn ctlRetry(io: std.Io, addr: []const u8, cmd: []const u8) ![]u8 {
    var last_err: anyerror = error.ConnectionClosed;
    var k: usize = 0;
    while (k < 5) : (k += 1) {
        return node_mod.clientCall(gpa, io, addr, cmd) catch |e| {
            last_err = e;
            sleepMs(io, 50);
            continue;
        };
    }
    return last_err;
}

/// 第54轮：搭一个 3 节点 3 副本集群（指定 follower_read 模式），返回节点/地址/目录
const FrCluster = struct {
    addrs: [3][]const u8 = .{ "", "", "" },
    dirs: [3][]const u8 = .{ "", "", "" },
    nodes: [3]?*node_mod.Node = .{ null, null, null },
    io: std.Io,
    g1_leader: usize = 0,

    fn up(self: *FrCluster, tag: []const u8, fr: node_mod.FollowerRead) !void {
        const io = self.io;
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
        for (0..3) |i| {
            self.addrs[i] = try std.fmt.allocPrint(gpa, "127.0.0.1:{d}", .{ports[i]});
            const dir = try std.fmt.allocPrint(gpa, "zig-test-tmp/sx-it-fr-{s}-{d}", .{ tag, i + 1 });
            std.Io.Dir.cwd().deleteTree(io, dir) catch {};
            self.dirs[i] = dir;
        }
        var peers: [3]node_mod.PeerAddr = undefined;
        for (0..3) |i| peers[i] = .{ .id = @intCast(i + 1), .addr = self.addrs[i] };
        for (0..3) |i| {
            self.nodes[i] = try node_mod.Node.start(gpa, io, .{
                .id = @intCast(i + 1),
                .listen = self.addrs[i],
                .peers = &peers,
                .data_dir = self.dirs[i],
                .tick_ms = 20,
                .wal_sync = .strict,
                .follower_read = fr,
            });
        }
        const addr_slice: []const []const u8 = self.addrs[0..3];
        const meta_leader = try waitLeader(io, addr_slice, null, 200);
        for (0..3) |i| {
            var buf: [128]u8 = undefined;
            const cmd = try std.fmt.bufPrint(&buf, "ADD_NODE {d} {s}", .{ i + 1, self.addrs[i] });
            const r = try ctlRetry(io, self.addrs[meta_leader], cmd);
            defer gpa.free(r);
            try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
        }
        {
            const r = try ctlRetry(io, self.addrs[meta_leader], "CREATE_VGROUP 1 1,2,3");
            defer gpa.free(r);
            try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
        }
        // 等数据组 1 选出 leader
        var k: usize = 0;
        while (k < 300) : (k += 1) {
            if (try findGroupLeaderIdx(io, addr_slice, 1)) |l| {
                self.g1_leader = l;
                break;
            }
            sleepMs(io, 50);
        } else return error.TimeoutWaitingLeader;
    }

    fn down(self: *FrCluster) void {
        for (&self.nodes) |*mn| {
            if (mn.*) |n| n.stop();
            mn.* = null;
        }
        for (0..3) |i| {
            if (self.addrs[i].len > 0) {
                gpa.free(self.addrs[i]);
                self.addrs[i] = "";
            }
            if (self.dirs[i].len > 0) {
                std.Io.Dir.cwd().deleteTree(self.io, self.dirs[i]) catch {};
                gpa.free(self.dirs[i]);
                self.dirs[i] = "";
            }
        }
    }

    /// 找组 1 的一个 follower 下标（排除 except）
    fn pickFollower(self: *FrCluster, except: usize) ?usize {
        for (0..3) |i| {
            if (i == except or self.nodes[i] == null) continue;
            const gi = groupInfo(self.io, self.addrs[i], 1) catch continue;
            if (gi.role == .follower) return i;
        }
        return null;
    }

    fn writeN(self: *FrCluster, table: []const u8, from: usize, n: usize) !void {
        for (from..from + n) |k| {
            var buf: [128]u8 = undefined;
            const cmd = try std.fmt.bufPrint(&buf, "INSERT {s} {d} {d}", .{ table, k * 10, k });
            const r = try ctlRetry(self.io, self.addrs[self.g1_leader], cmd);
            defer gpa.free(r);
            try std.testing.expect(std.mem.startsWith(u8, r, "OK"));
        }
    }

    /// 在指定节点上轮询读取，直到回包同时包含 want（如 "count=8"）与 served=follower（最多 6s）
    fn readFollower(self: *FrCluster, idx: usize, cmd: []const u8, want: []const u8) !void {
        var ok = false;
        var k: usize = 0;
        while (k < 120) : (k += 1) {
            const r = ctlRetry(self.io, self.addrs[idx], cmd) catch {
                sleepMs(self.io, 50);
                continue;
            };
            defer gpa.free(r);
            if (std.mem.indexOf(u8, r, want) != null and std.mem.indexOf(u8, r, "served=follower") != null) {
                ok = true;
                break;
            }
            sleepMs(self.io, 50);
        }
        if (!ok) {
            std.debug.print("follower read 未如期在节点{d} 本地读到 [{s}]（cmd={s}）\n", .{ idx + 1, want, cmd });
            return error.TestUnexpectedResult;
        }
    }
};

test "follower read（local）：follower 本地读（served=follower），无 leader 仍可读旧值" {
    _ = @import("test_options").rerun_nonce;
    var threaded = std.Io.Threaded.init(gpa, .{});
    defer threaded.deinit();
    const io = threaded.io();

    var c = FrCluster{ .io = io };
    defer c.down();
    try c.up("local", .local);

    try c.writeN("frl_t", 0, 8);
    const cc = struct { io: std.Io, addr: []const u8 }{ .io = io, .addr = c.addrs[c.g1_leader] };
    try waitUntil(io, 200, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const r = ctl(x.io, x.addr, "AGG frl_t 0 1000") catch return false;
            defer gpa.free(r);
            return std.mem.indexOf(u8, r, "count=8") != null;
        }
    }.p);

    // 1) follower 本地读（弱一致：写入刚完成时 follower 可能还没 apply 完 → 轮询到追平）：有 served=follower 标记
    const fi = c.pickFollower(c.g1_leader) orelse return error.NoFollowerFound;
    try c.readFollower(fi, "AGG frl_t 0 1000", "count=8");
    {
        const r = try ctlRetry(io, c.addrs[fi], "AGG frl_t 0 1000");
        defer gpa.free(r);
        std.debug.print("集成测试：follower(节点{d}) 本地读 → {s}\n", .{ fi + 1, r });
    }

    // 2) 停掉组 1 的 leader → 剩下的两个重选出一个 leader，另一个 follower 仍可本地读
    const old_leader = c.g1_leader;
    c.nodes[old_leader].?.stop();
    c.nodes[old_leader] = null;
    var new_leader: ?usize = null;
    var tries: usize = 0;
    while (tries < 300) : (tries += 1) {
        if (try findGroupLeaderIdx(io, c.addrs[0..3], 1)) |l| {
            if (l != old_leader and c.nodes[l] != null) {
                new_leader = l;
                break;
            }
        }
        sleepMs(io, 50);
    }
    try std.testing.expect(new_leader != null);
    const other: usize = blk: {
        for (0..3) |i| {
            if (i != old_leader and i != new_leader.?) break :blk i;
        }
        unreachable;
    };
    {
        try c.readFollower(other, "AGG frl_t 0 1000", "count=8");
    }

    // 3) 再停掉新 leader → 只剩 1 个节点（无 quorum、无 leader），local 档仍能读本地旧值
    c.nodes[new_leader.?].?.stop();
    c.nodes[new_leader.?] = null;
    try c.readFollower(other, "AGG frl_t 0 1000", "count=8");
    std.debug.print("集成测试：follower read（local）—— 本节点、换主后、无 leader 三种情况都能本地读\n", .{});
}

test "follower read（lease）：follower 等本地追平再本地读（读到最新已提交数据）" {
    _ = @import("test_options").rerun_nonce;
    var threaded = std.Io.Threaded.init(gpa, .{});
    defer threaded.deinit();
    const io = threaded.io();

    var c = FrCluster{ .io = io };
    defer c.down();
    try c.up("lease", .lease);

    try c.writeN("frl_t", 0, 8);
    const cc = struct { io: std.Io, addr: []const u8 }{ .io = io, .addr = c.addrs[c.g1_leader] };
    try waitUntil(io, 200, cc, struct {
        fn p(x: @TypeOf(cc)) !bool {
            const r = ctl(x.io, x.addr, "AGG frl_t 0 1000") catch return false;
            defer gpa.free(r);
            return std.mem.indexOf(u8, r, "count=8") != null;
        }
    }.p);

    // 写第 9 个点，紧接着在 follower 上读：lease 模式必须等本地 apply 追平后本地读，且看到 count=9
    const fi = c.pickFollower(c.g1_leader) orelse return error.NoFollowerFound;
    // 第55轮：非 leader 对 READ_INDEX 明确拒答（不能随便给 commit 下标）
    {
        const r = try ctlRetry(io, c.addrs[fi], "READ_INDEX 1");
        defer gpa.free(r);
        try std.testing.expect(std.mem.startsWith(u8, r, "ERR not_leader"));
    }
    try c.writeN("frl_t", 8, 1);
    {
        var ok = false;
        var k: usize = 0;
        while (k < 200) : (k += 1) {
            const r = ctl(io, c.addrs[fi], "AGG frl_t 0 1000") catch {
                sleepMs(io, 50);
                continue;
            };
            defer gpa.free(r);
            if (std.mem.indexOf(u8, r, "served=follower") != null and std.mem.indexOf(u8, r, "count=9") != null) {
                ok = true;
                std.debug.print("集成测试：follower(节点{d}) lease 本地读 → {s}\n", .{ fi + 1, r });
                break;
            }
            sleepMs(io, 50);
        }
        try std.testing.expect(ok);
    }
    // SELECT 也走 follower read（同一条路由）
    {
        var ok = false;
        var k: usize = 0;
        while (k < 200) : (k += 1) {
            const r = ctl(io, c.addrs[fi], "SELECT count(*) FROM frl_t") catch {
                sleepMs(io, 50);
                continue;
            };
            defer gpa.free(r);
            if (std.mem.indexOf(u8, r, "served=follower") != null and std.mem.indexOf(u8, r, "\n9") != null) {
                ok = true;
                break;
            }
            sleepMs(io, 50);
        }
        try std.testing.expect(ok);
    }
    std.debug.print("集成测试：follower read（lease）—— 等本地追平后本地读（含 SELECT）\n", .{});
}
