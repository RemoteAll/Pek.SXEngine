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

const parent_gpa = std.heap.smp_allocator;

/// 写入热路径的 800KB 级缓冲走大块缓存复用（实测：新分配 810KB 要 203µs，复用只 18µs）。
/// 注：`BigCache.init` 会预分配桶容量，不能放到容器级 comptime 初始化，改在 main 里赋值。
var big_cache: sxengine.big_alloc.BigCache = undefined;
var gpa: std.mem.Allocator = parent_gpa;

/// 遇到 `ERR no_leader`（选主抖动的短暂无主）时同一批最多重试多少次（每次隔 10ms）
const no_leader_retries: usize = 250;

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
    big_cache = sxengine.big_alloc.BigCache.init(parent_gpa);
    gpa = big_cache.allocator();
    // 打开日志器：不然 log.warn/err（选主诊断、载荷已回收拒绝重发等）在 sxbench 里全被吞掉，
    // 出问题时会变成「没看到日志」当作「没发生」（§14 踩过）
    zzig.Logger.init(io, gpa, null) catch {};
    defer zzig.Logger.shutdown();

    var rows: u64 = 10_000_000;
    var batch: usize = 5_000;
    var replicas: u32 = 1;
    var nodes_count: u32 = 0;
    var conns: usize = 1;
    var table_per_conn: bool = false;
    var wal_sync: node_mod.WalSync = .strict;
    var window_ms: u64 = 5;
    var vgroups: u32 = 1;
    var keep_data = false;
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
        } else if (optValue(arg, "conns")) |v| {
            conns = std.fmt.parseInt(usize, v, 10) catch return fail("--conns 不是整数：{s}", .{v});
        } else if (optValue(arg, "table-per-conn")) |v| {
            table_per_conn = !std.mem.eql(u8, v, "0");
        } else if (optValue(arg, "wal-sync")) |v| {
            if (std.mem.eql(u8, v, "strict")) {
                wal_sync = .strict;
            } else if (std.mem.eql(u8, v, "window")) {
                wal_sync = .window;
            } else return fail("--wal-sync 只能是 strict 或 window：{s}", .{v});
        } else if (optValue(arg, "window-ms")) |v| {
            window_ms = std.fmt.parseInt(u64, v, 10) catch return fail("--window-ms 不是整数：{s}", .{v});
        } else if (optValue(arg, "vgroups")) |v| {
            vgroups = std.fmt.parseInt(u32, v, 10) catch return fail("--vgroups 不是整数：{s}", .{v});
        } else if (optValue(arg, "keep-data")) |_| {
            keep_data = true;
        } else if (optValue(arg, "data-dir")) |v| {
            data_dir = v;
        } else if (optValue(arg, "table")) |v| {
            table = v;
        } else {
            return fail("未知参数：{s}（可用 --rows --batch --replicas --nodes --conns --table-per-conn --wal-sync --window-ms --data-dir --table）", .{arg});
        }
    }

    if (conns == 0 or conns > 16) return fail("--conns 必须在 1..16 之间", .{});
    if (vgroups == 0 or vgroups > 8) return fail("--vgroups 必须在 1..8 之间", .{});
    if (batch == 0) return fail("--batch 必须 > 0", .{});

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
        if (!keep_data) std.Io.Dir.cwd().deleteTree(io, dirs[i]) catch {};
    }
    defer if (!keep_data) for (0..nodes_count) |i| std.Io.Dir.cwd().deleteTree(io, dirs[i]) catch {};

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
            .wal_sync = wal_sync,
            .wal_window_ms = window_ms,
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
        var vg: u32 = 1;
        while (vg <= vgroups) : (vg += 1) {
            var cmd_buf: [128]u8 = undefined;
            var w = std.Io.Writer.fixed(&cmd_buf);
            try w.print("CREATE_VGROUP {d} ", .{vg});
            for (0..replicas) |j| {
                if (j > 0) try w.writeAll(",");
                const node_no: usize = (@as(usize, vg - 1) + j) % nodes_count;
                try w.print("{d}", .{node_no + 1});
            }
            const reply = try node_mod.clientCall(gpa, io, addrs[li], w.buffered());
            defer gpa.free(reply);
            if (!std.mem.startsWith(u8, reply, "OK")) return fail("CREATE_VGROUP {d} 失败：{s}", .{ vg, reply });
        }
    }

    // 5) 等每个数据组都选出 leader（组号 1..vgroups 对应 meta.vgroups 的 0..vgroups-1 下标）
    var vg_leaders: [8]?usize = @splat(null);
    {
        var k: usize = 0;
        var ready: usize = 0;
        while (k < 600) : (k += 1) {
            ready = 0;
            for (addr_slice, 0..) |a, i| {
                const reply = node_mod.clientCall(gpa, io, a, "GROUPS") catch continue;
                defer gpa.free(reply);
                var lines = std.mem.splitScalar(u8, reply, '\n');
                while (lines.next()) |ln| {
                    if (!std.mem.startsWith(u8, ln, "group=")) continue;
                    const rest = ln["group=".len..];
                    const sp = std.mem.indexOfScalar(u8, rest, ' ') orelse continue;
                    const gid = std.fmt.parseInt(u32, rest[0..sp], 10) catch continue;
                    if (gid == 0 or gid > vgroups) continue;
                    if (field(ln, "role=")) |r| {
                        if (std.mem.eql(u8, r, "leader")) vg_leaders[gid - 1] = i;
                    }
                }
            }
            for (vg_leaders[0..@as(usize, vgroups)]) |x| {
                if (x != null) ready += 1;
            }
            if (ready >= vgroups) break;
            sleepMs(io, 25);
        }
        if (ready < vgroups) return fail("基准失败：等不到 vgroup leader（{d}/{d} 就绪）", .{ ready, vgroups });
    }
    std.debug.print("sxbench：nodes={d} replicas={d} vgroups={d} wal-sync={s}({d}ms) leaders=", .{
        nodes_count, replicas, vgroups, @tagName(wal_sync), window_ms,
    });
    for (vg_leaders[0..@as(usize, vgroups)], 0..) |x, j| {
        std.debug.print("{s}g{d}->node{d}", .{ if (j > 0) "," else "", j + 1, (x orelse 0) + 1 });
    }
    std.debug.print("\n", .{});

    // 6) 每个连接一个线程：长连接到 vgroup leader；每线程自己拼头部（表名可每连接独立）
    const eff_batches: u64 = @max(1, rows / batch);
    const eff_conns: usize = @intCast(@min(@as(u64, conns), eff_batches));

    var workers: [16]Worker = undefined;
    var err_bufs: [16][512]u8 = undefined;
    var sent_slots: [16]u64 = @splat(0);
    var fill_slots: [16]i96 = @splat(0);
    var call_slots: [16]i96 = @splat(0);
    var err_lens: [16]usize = @splat(0);
    var q25_slots: [16]i96 = @splat(0);
    var q75_slots: [16]i96 = @splat(0);
    var table_names: [16][]const u8 = undefined;
    var cursor: u64 = 0;

    const per_conn_table = table_per_conn or vgroups > 1;
    for (0..eff_conns) |i| {
        // 默认（同表）：批号按 i, i+conns, i+2*conns 交错分配；
        // --table-per-conn：每连接一张表，批号连续分配（ts 递增，尾插不劳表内移动）
        var start: u64 = 0;
        var count: u64 = 0;
        var stride: u64 = 1;
        if (per_conn_table) {
            const left = eff_batches - cursor;
            count = (left + (eff_conns - i) - 1) / (eff_conns - i);
            start = cursor;
            cursor += count;
            // 表名必须落在本连接负责的 vgroup（路由 = fnv1a32(table) % vgroups）
            const target_vg: u32 = @intCast(i % @as(usize, vgroups));
            var pick: u32 = 0;
            var chosen: ?[]const u8 = null;
            while (pick < 256) : (pick += 1) {
                const cand = try std.fmt.allocPrint(gpa, "{s}_{d}_{d}", .{ table, i + 1, pick });
                if (sxengine.cluster.shard.vgroupForTable(cand, vgroups) == target_vg) {
                    chosen = cand;
                    break;
                }
                gpa.free(cand);
            }
            table_names[i] = chosen orelse return fail("找不到落在 vgroup {d} 的表名（试了 256 个）", .{target_vg});
        } else {
            const left = eff_batches - i;
            count = (left + eff_conns - 1) / eff_conns;
            start = @intCast(i);
            stride = @intCast(eff_conns);
            table_names[i] = table;
        }
        const my_vg: usize = if (vgroups > 1) i % @as(usize, vgroups) else 0;
        const my_leader = vg_leaders[my_vg] orelse 0;
        const hp_i = try zzig.hostport.parse(addrs[my_leader]);
        workers[i] = .{
            .gpa = gpa,
            .io = io,
            .host = hp_i.host,
            .port = hp_i.port,
            .batch = batch,
            .table = table_names[i],
            .batches = count,
            .stride = stride,
            .start_batch = start,
            .err_buf = &err_bufs[i],
            .err_len = &err_lens[i],
            .sent_out = &sent_slots[i],
            .fill_ns_out = &fill_slots[i],
            .call_ns_out = &call_slots[i],
            .q25_ns = &q25_slots[i],
            .q75_ns = &q75_slots[i],
        };
    }
    defer if (per_conn_table) for (0..eff_conns) |i| gpa.free(table_names[i]);

    const t0 = std.Io.Clock.real.now(io).nanoseconds;
    var threads: [16]std.Thread = undefined;
    var spawned: usize = 0;
    if (eff_conns == 1) {
        workerMain(&workers[0]);
    } else {
        for (0..eff_conns) |i| {
            threads[i] = std.Thread.spawn(.{}, workerMain, .{&workers[i]}) catch |e| {
                for (threads[0..spawned]) |t| t.join();
                return fail("起写入线程失败（conns={d}）：{s}", .{ i + 1, @errorName(e) });
            };
            spawned = i + 1;
        }
        for (threads[0..spawned]) |t| t.join();
    }
    const t1 = std.Io.Clock.real.now(io).nanoseconds;

    var sent: u64 = 0;
    var fill_ns: i96 = 0;
    var call_ns: i96 = 0;
    for (0..eff_conns) |i| {
        if (err_lens[i] > 0) {
            return fail("conns={d} 写入失败（已成功 {d} 点）：{s}", .{ i + 1, sent, err_bufs[i][0..err_lens[i]] });
        }
        sent += sent_slots[i];
        fill_ns += fill_slots[i];
        call_ns += call_slots[i];
    }
    const batches_done: u64 = sent / @as(u64, batch);
    if (batches_done == 0) return fail("基准失败：一点也没写进去", .{});

    const elapsed_ns: i96 = t1 - t0;
    const elapsed_s: f64 = @as(f64, @floatFromInt(elapsed_ns)) / 1e9;
    const pps: f64 = @as(f64, @floatFromInt(sent)) / elapsed_s;

    // 吞吐稳定性：前 1/4 与 后 1/4 分别算吞吐（看数据量增大后是否减速）
    var q25_max: i96 = 0;
    var q75_max: i96 = 0;
    for (0..eff_conns) |i| {
        if (q25_slots[i] > q25_max) q25_max = q25_slots[i];
        if (q75_slots[i] > q75_max) q75_max = q75_slots[i];
    }
    var q1_pps: f64 = 0;
    var q4_pps: f64 = 0;
    if (q25_max > 0 and q75_max > 0 and elapsed_ns > q75_max) {
        const quarter: f64 = @as(f64, @floatFromInt(sent)) / 4.0;
        q1_pps = quarter / (@as(f64, @floatFromInt(q25_max)) / 1e9);
        q4_pps = quarter / (@as(f64, @floatFromInt(elapsed_ns - q75_max)) / 1e9);
    }

    std.debug.print(
        "sxbench 结果：vgroups={d} conns={d} rows={d} batch={d} batches={d} 耗时={d:.3}s 吞吐={d:.0} 点/秒（每批 {d:.3} ms；客户端填行 {d:.3} ms/批，发送+等回包 {d:.3} ms/批）前1/4={d:.0} 后1/4={d:.0} 点/秒（稳定比={d:.2}）\n",
        .{
            vgroups, eff_conns, sent, batch, batches_done, elapsed_s, pps, elapsed_s * 1000.0 / @as(f64, @floatFromInt(batches_done)), @as(f64, @floatFromInt(fill_ns)) / 1e6 / @as(f64, @floatFromInt(batches_done)), @as(f64, @floatFromInt(call_ns)) / 1e6 / @as(f64, @floatFromInt(batches_done)), q1_pps, q4_pps, if (q1_pps > 0) q4_pps / q1_pps else 1.0,
        },
    );
}

/// 单个写入连接的工作线程上下文（每个连接自己一条长连接 + 自己的命令缓冲区）
const Worker = struct {
    gpa: std.mem.Allocator,
    io: std.Io,
    host: []const u8,
    port: u16,
    batch: usize,
    table: []const u8,
    batches: u64,
    /// 批号步长（= 连接数）：同一张表不同连接写互不重叠的 ts 区间
    stride: u64,
    start_batch: u64,
    err_buf: *[512]u8,
    err_len: *usize,
    sent_out: *u64,
    fill_ns_out: *i96,
    call_ns_out: *i96,
    /// 进度记录：完成 25% / 75% 批次时的累计耗时（ns，从该线程开始算）
    /// 用于看「数据量越来越大时吞吐会不会掉」
    q25_ns: *i96,
    q75_ns: *i96,
};

fn workerMain(w: *Worker) void {
    runWorker(w) catch |e| {
        if (w.err_len.* == 0) {
            const msg = std.fmt.bufPrint(w.err_buf, "worker 异常：{s}", .{@errorName(e)}) catch "worker 异常";
            w.err_len.* = msg.len;
        }
    };
}

fn runWorker(w: *Worker) !void {
    const cli = try client_mod.Client.connect(w.gpa, w.io, w.host, w.port);
    defer cli.close();

    var cmd: std.ArrayList(u8) = .empty;
    defer cmd.deinit(w.gpa);
    // 头部：op=2(批量写入) + u16 表长 + 表名 + u32 行数
    try cmd.append(w.gpa, 2);
    {
        var b2: [2]u8 = undefined;
        std.mem.writeInt(u16, &b2, @intCast(w.table.len), .little);
        try cmd.appendSlice(w.gpa, &b2);
        try cmd.appendSlice(w.gpa, w.table);
        var b4: [4]u8 = undefined;
        std.mem.writeInt(u32, &b4, @intCast(w.batch), .little);
        try cmd.appendSlice(w.gpa, &b4);
    }
    const rows_off = cmd.items.len;
    try cmd.resize(w.gpa, rows_off + w.batch * 16);

    const w_start_ns = std.Io.Clock.real.now(w.io).nanoseconds;
    const q25_at: u64 = if (w.batches >= 4) w.batches / 4 else 0;
    const q75_at: u64 = if (w.batches >= 4) (w.batches * 3) / 4 else 0;

    var b: u64 = 0;
    while (b < w.batches) : (b += 1) {
        const gbatch = w.start_batch + b * w.stride;
        const tf0 = std.Io.Clock.real.now(w.io).nanoseconds;
        {
            var p = rows_off;
            var ts: i64 = @intCast(gbatch * @as(u64, w.batch) + 1);
            for (0..w.batch) |i| {
                std.mem.writeInt(i64, cmd.items[p..][0..8], ts, .little);
                const val: f64 = @floatFromInt(i % 100);
                std.mem.writeInt(u64, cmd.items[p + 8 ..][0..8], @bitCast(val), .little);
                p += 16;
                ts += 1;
            }
        }
        const tf1 = std.Io.Clock.real.now(w.io).nanoseconds;
        w.fill_ns_out.* += tf1 - tf0;
        const reply = blk: {
            var tries: usize = 0;
            while (true) {
                const r = cli.callKind(.ingest, cmd.items) catch |e| {
                    const msg = std.fmt.bufPrint(w.err_buf, "批量写入传输失败（已写 {d} 点）：{s}", .{ w.sent_out.*, @errorName(e) }) catch "批量写入传输失败";
                    w.err_len.* = msg.len;
                    return;
                };
                if (std.mem.startsWith(u8, r, "OK")) break :blk r;
                // 选主抖动期的短暂无主（ERR no_leader … 稍后重试）：等一下重放同一批，
                // 不要一次抖动就让整个基准失败（真实客户端也该这么做）。
                if (std.mem.indexOf(u8, r, "no_leader") != null and tries < no_leader_retries) {
                    w.gpa.free(r);
                    tries += 1;
                    std.Io.sleep(w.io, .{ .nanoseconds = 10 * std.time.ns_per_ms }, .awake) catch {};
                    continue;
                }
                const msg = std.fmt.bufPrint(w.err_buf, "批量写入失败（已写 {d} 点）：{s}", .{ w.sent_out.*, r[0..@min(r.len, 200)] }) catch "批量写入失败";
                w.gpa.free(r);
                w.err_len.* = msg.len;
                return;
            }
        };
        defer w.gpa.free(reply);
        w.call_ns_out.* += std.Io.Clock.real.now(w.io).nanoseconds - tf1;
        w.sent_out.* += w.batch;
        const done = b + 1;
        if (done == q25_at or done == q75_at) {
            const mark = std.Io.Clock.real.now(w.io).nanoseconds - w_start_ns;
            if (done == q25_at) w.q25_ns.* = mark;
            if (done == q75_at) w.q75_ns.* = mark;
        }
    }
}

fn fail(comptime fmt: []const u8, args: anytype) error{BenchFailed} {
    std.debug.print("错误：" ++ fmt ++ "\n", args);
    return error.BenchFailed;
}
