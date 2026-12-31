//! sxbench：集群写入吞吐基准（点数/秒）。
//!
//! 用法（建议 ReleaseFast）：
//!   zig build -Doptimize=ReleaseFast
//!   zig-out\bin\sxbench.exe --rows=10000000 --batch=5000 --replicas=1
//!   zig-out\bin\sxbench.exe --rows=10000000 --batch=5000 --replicas=3
//!
//! 说明：
//! - `--replicas=1`：单节点 + 单副本 vgroup（引擎 + WAL + 本地提交路径）
//! - `--replicas=3`：3 节点 + 3 副本 vgroup（Raft 同步复制路径）
//! - 客户端用长连接，一条 `BATCH` 文本命令写一批点；一批 = 一条 Raft 日志 + 一次 WAL 落盘

const std = @import("std");
const zzig = @import("zzig");
const sxengine = @import("sxengine");
const node_mod = sxengine.cluster.node;
const client_mod = sxengine.net.client;

const gpa = std.heap.smp_allocator;

fn sleepMs(io: std.Io, ms: u64) void {
    std.Io.sleep(io, .{ .nanoseconds = ms * std.time.ns_per_ms }, .awake) catch {};
}

fn optValue(arg: []const u8, comptime key: []const u8) ?[]const u8 {
    return zzig.cli_args.flagValue(arg, key);
}

fn field(reply: []const u8, comptime key: []const u8) ?[]const u8 {
    const idx = std.mem.indexOf(u8, reply, key) orelse return null;
    const start = idx + key.len;
    var end = start;
    while (end < reply.len and reply[end] != ' ' and reply[end] != '\n' and reply[end] != '\r') : (end += 1) {}
    return reply[start..end];
}

pub fn main(init: std.process.Init) !void {
    const io = init.io;

    var rows: u64 = 10_000_000;
    var batch: usize = 5_000;
    var replicas: u32 = 1;
    var nodes_count: u32 = 0;
    var data_dir: []const u8 = "zig-bench-tmp";
    var table: []const u8 = "bench_1";

    var args = try std.process.Args.Iterator.initAllocator(init.minimal.args, gpa);
    defer args.deinit();
    _ = args.next();
    while (args.next()) |arg| {
        if (optValue(arg, "rows")) |v| {
            rows = std.fmt.parseInt(u64, v, 10) catch return fail("--rows 不是整数：{s}", .{v});
        } else if (optValue(arg, "batch")) |v| {
            batch = std.fmt.parseInt(usize, v, 10) catch return fail("--batch 不是整数：{s}", .{v});
        } else if (optValue(arg, "replicas")) |v| {
            replicas = std.fmt.parseInt(u32, v, 10) catch return fail("--replicas 不是整数：{s}", .{v});
        } else if (optValue(arg, "nodes")) |v| {
            nodes_count = std.fmt.parseInt(u32, v, 10) catch return fail("--nodes 不是整数：{s}", .{v});
        } else if (optValue(arg, "data-dir")) |v| {
            data_dir = v;
        } else if (optValue(arg, "table")) |v| {
            table = v;
        } else {
            return fail("未知参数：{s}（可用 --rows --batch --replicas --nodes --data-dir --table）", .{arg});
        }
    }

    if (nodes_count == 0) nodes_count = if (replicas >= 3) 3 else 1;
    if (nodes_count > 8) return fail("--nodes 最多 8", .{});
    if (replicas == 0 or replicas > nodes_count) return fail("--replicas 必须在 1..nodes 之间", .{});

    // 1) 取空闲端口（同时占住再放掉）
    var ports: [8]u16 = undefined;
    {
        var servers: [8]std.Io.net.Server = undefined;
        var opened: usize = 0;
        defer for (servers[0..opened]) |*s| s.deinit(io);
        for (0..nodes_count) |i| {
            const any = try std.Io.net.IpAddress.parse("127.0.0.1", 0);
            servers[i] = try any.listen(io, .{ .reuse_address = true });
            opened = i + 1;
            ports[i] = servers[i].socket.address.getPort();
        }
    }

    var addrs: [8][]const u8 = @splat("");
    var dirs: [8][]const u8 = @splat("");
    defer for (0..nodes_count) |i| {
        if (addrs[i].len > 0) gpa.free(addrs[i]);
        if (dirs[i].len > 0) gpa.free(dirs[i]);
    };
    for (0..nodes_count) |i| {
        addrs[i] = try std.fmt.allocPrint(gpa, "127.0.0.1:{d}", .{ports[i]});
        dirs[i] = try std.fmt.allocPrint(gpa, "{s}/node-{d}", .{ data_dir, i + 1 });
        std.Io.Dir.cwd().deleteTree(io, dirs[i]) catch {};
    }
    defer for (0..nodes_count) |i| std.Io.Dir.cwd().deleteTree(io, dirs[i]) catch {};

    // 2) 启动节点
    var peers_buf: [8]node_mod.PeerAddr = undefined;
    for (0..nodes_count) |i| peers_buf[i] = .{ .id = @intCast(i + 1), .addr = addrs[i] };
    const peers = peers_buf[0..nodes_count];

    var nodes: [8]?*node_mod.Node = @splat(null);
    defer for (nodes[0..nodes_count]) |maybe_n| {
        if (maybe_n) |n| n.stop();
    };

    for (0..nodes_count) |i| {
        nodes[i] = try node_mod.Node.start(gpa, io, .{
            .id = @intCast(i + 1),
            .listen = addrs[i],
            .peers = peers,
            .data_dir = dirs[i],
            .tick_ms = 20,
        });
    }

    const addr_slice: []const []const u8 = addrs[0..nodes_count];

    // 3) 等元数据组选出 leader
    var leader_idx: ?usize = null;
    {
        var k: usize = 0;
        while (k < 400 and leader_idx == null) : (k += 1) {
            for (addr_slice, 0..) |a, i| {
                const reply = node_mod.clientCall(gpa, io, a, "STATUS") catch continue;
                defer gpa.free(reply);
                if (field(reply, "role=")) |r| {
                    if (std.mem.eql(u8, r, "leader")) leader_idx = i;
                }
            }
            if (leader_idx == null) sleepMs(io, 25);
        }
    }
    const li = leader_idx orelse return fail("基准失败：等不到集群 leader", .{});

    // 4) 先把节点登记进元数据节点表（ADD_NODE），再建 vgroup（replicas=1 → "1"；replicas=3 → "1,2,3"）
    for (0..nodes_count) |i| {
        var nb: [128]u8 = undefined;
        const cmd2 = try std.fmt.bufPrint(&nb, "ADD_NODE {d} {s}", .{ i + 1, addrs[i] });
        const reply = try node_mod.clientCall(gpa, io, addrs[li], cmd2);
        defer gpa.free(reply);
        if (!std.mem.startsWith(u8, reply, "OK")) return fail("ADD_NODE {d} 失败：{s}", .{ i + 1, reply });
    }
    {
        var cmd_buf: [128]u8 = undefined;
        var w = std.Io.Writer.fixed(&cmd_buf);
        try w.print("CREATE_VGROUP 1 ", .{});
        for (0..replicas) |i| {
            if (i > 0) try w.writeAll(",");
            try w.print("{d}", .{i + 1});
        }
        const reply = try node_mod.clientCall(gpa, io, addrs[li], w.buffered());
        defer gpa.free(reply);
        if (!std.mem.startsWith(u8, reply, "OK")) return fail("CREATE_VGROUP 失败：{s}", .{reply});
    }

    // 5) 等所有节点都建出数据组（groups=2）且 group 1 选出 leader
    var vg_leader: ?usize = null;
    {
        var k: usize = 0;
        while (k < 400 and vg_leader == null) : (k += 1) {
            for (addr_slice, 0..) |a, i| {
                const reply = node_mod.clientCall(gpa, io, a, "GROUPS") catch continue;
                defer gpa.free(reply);
                var lines = std.mem.splitScalar(u8, reply, '\n');
                while (lines.next()) |ln| {
                    if (!std.mem.startsWith(u8, ln, "group=1 ")) continue;
                    if (field(ln, "role=")) |r| {
                        if (std.mem.eql(u8, r, "leader")) vg_leader = i;
                    }
                }
            }
            if (vg_leader == null) sleepMs(io, 25);
        }
    }
    const vli = vg_leader orelse return fail("基准失败：等不到 vgroup 1 的 leader", .{});
    std.debug.print("sxbench：nodes={d} replicas={d} vgroup leader=node {d}（{s}）\n", .{
        nodes_count, replicas, vli + 1, addrs[vli],
    });

    // 6) 构造 ingest 二进制批量帧（直接就是引擎命令字节，服务端零解析）：
    //    op=2(insert_batch) + u16 表长 + 表名 + u32 行数 + 行（ts i64 + value f64）
    var cmd: std.ArrayList(u8) = .empty;
    defer cmd.deinit(gpa);
    try cmd.append(gpa, 2);
    {
        var b2: [2]u8 = undefined;
        std.mem.writeInt(u16, &b2, @intCast(table.len), .little);
        try cmd.appendSlice(gpa, &b2);
        try cmd.appendSlice(gpa, table);
        var b4: [4]u8 = undefined;
        std.mem.writeInt(u32, &b4, @intCast(batch), .little);
        try cmd.appendSlice(gpa, &b4);
    }
    const rows_off = cmd.items.len;
    try cmd.resize(gpa, rows_off + batch * 16);

    // 7) 长连接到 vgroup leader，按递增时间戳填行并发送
    const addr_text = addrs[vli];
    const hp = try zzig.hostport.parse(addr_text);
    const cli = try client_mod.Client.connect(gpa, io, hp.host, hp.port);
    defer cli.close();

    const t0 = std.Io.Clock.real.now(io).nanoseconds;
    var sent: u64 = 0;
    var batches_done: u64 = 0;
    var seq: i64 = 1;
    var fill_ns: i96 = 0;
    var call_ns: i96 = 0;
    while (sent < rows) {
        const tf0 = std.Io.Clock.real.now(io).nanoseconds;
        {
            var p = rows_off;
            var ts = seq;
            for (0..batch) |i| {
                std.mem.writeInt(i64, cmd.items[p..][0..8], ts, .little);
                const val: f64 = @floatFromInt(i % 100);
                std.mem.writeInt(u64, cmd.items[p + 8 ..][0..8], @bitCast(val), .little);
                p += 16;
                ts += 1;
            }
            seq += @intCast(batch);
        }
        const tf1 = std.Io.Clock.real.now(io).nanoseconds;
        fill_ns += tf1 - tf0;

        const reply = try cli.callKind(.ingest, cmd.items);
        call_ns += std.Io.Clock.real.now(io).nanoseconds - tf1;
        defer gpa.free(reply);
        if (!std.mem.startsWith(u8, reply, "OK")) {
            return fail("批量写入失败（已写 {d} 点）：{s}", .{ sent, reply });
        }
        sent += batch;
        batches_done += 1;
    }
    const t1 = std.Io.Clock.real.now(io).nanoseconds;
    const elapsed_ns: i96 = t1 - t0;
    const elapsed_s: f64 = @as(f64, @floatFromInt(elapsed_ns)) / 1e9;
    const pps: f64 = @as(f64, @floatFromInt(sent)) / elapsed_s;

    std.debug.print(
        "sxbench 结果：rows={d} batch={d} batches={d} 耗时={d:.3}s 吞吐={d:.0} 点/秒（每批 {d:.3} ms；客户端填行 {d:.3} ms/批，发送+等回包 {d:.3} ms/批）\n",
        .{
            sent,                                                                           batch,                                                                          batches_done, elapsed_s, pps, elapsed_s * 1000.0 / @as(f64, @floatFromInt(batches_done)),
            @as(f64, @floatFromInt(fill_ns)) / 1e6 / @as(f64, @floatFromInt(batches_done)), @as(f64, @floatFromInt(call_ns)) / 1e6 / @as(f64, @floatFromInt(batches_done)),
        },
    );
}

fn fail(comptime fmt: []const u8, args: anytype) error{BenchFailed} {
    std.debug.print("错误：" ++ fmt ++ "\n", args);
    return error.BenchFailed;
}
