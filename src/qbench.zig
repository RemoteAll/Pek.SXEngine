//! sxq：查询性能基准（聚合 / 范围 / 窗口 / SQL），单节点单副本。
//!
//! 用法：
//!   zig-out\bin\sxq.exe --rows=10000000 --batch=5000 \
//!       [--sst-pct=0] [--reps=5] [--data-dir=zig-qbench-tmp] [--table=qb] [--ts-step=10]
//!       [--value-pattern=cycle|ramp|sine|rand|const]（第67轮：压缩率对比用的值分布）
//!
//! 流程：起 1 节点 → 建 vgroup → 单连接按批写入 rows 点（ts = i*ts_step，value = i%1000）
//!       → --sst-pct>0 时把前 pct% 的点 FLUSH_SST 落盘（并打印 SST 段文件总字节 = 字节/点）
//!       → 跑查询场景（各 warmup 1 次 + reps 次取中位）
//!
//! 场景（每行输出 `Q <name> median_ms=… min_ms=… max_ms=… points=… Mp/s=…`）：
//!   agg_full  全表 count/sum/avg/min/max（AGG）
//!   agg_1pct  最后 1% 时间区间聚合
//!   agg_win   INTERVAL 窗口聚合（窗口 = --win-ms，默认 60000）
//!   query_100 范围取 100 行（QUERY）
//!   sql_cnt   SQL `SELECT count(*)`
//!   sql_sum   SQL `SELECT sum(v) WHERE ts 区间`
//!   sql_distinct SQL `SELECT count(distinct v)`（第71轮：哈希去重，逐点 O(n)）
const std = @import("std");
const zzig = @import("zzig");
const sxengine = @import("sxengine");
const node_mod = sxengine.cluster.node;
const client_mod = sxengine.net.client;

const parent_gpa = std.heap.smp_allocator;
var big_cache: sxengine.big_alloc.BigCache = undefined;
var gpa: std.mem.Allocator = parent_gpa;

/// 第67轮（存储占用 / 压缩率对比）：写入值分布
const VPat = enum { cycle, ramp, sine, rand, const_, sensor };

/// 生成第 gi 个点的值（`rand` 用 xorshift64* —— 最不利压缩，对齐 taosBenchmark 的随机浮点）
fn genValue(vpat: VPat, gi: u64, rnd: *u64) f64 {
    return switch (vpat) {
        .cycle => @floatFromInt(gi % 1000),
        .ramp => @floatFromInt(gi),
        .const_ => 42.5,
        .sine => @sin(@as(f64, @floatFromInt(gi % 1000)) * (std.math.pi / 500.0)) * 100.0,
        .rand => blk: {
            rnd.* ^= rnd.* >> 12;
            rnd.* ^= rnd.* << 25;
            rnd.* ^= rnd.* >> 27;
            const x = rnd.* *% 0x2545F4914F6CDD1D;
            break :blk @as(f64, @floatFromInt(x >> 11)) / 9007199254740992.0; // [0,1)
        },
        // 第67轮：真实传感器数据的样子 —— 平滑曲线 + 小噪声，两位小数（20.35 这种）
        .sensor => blk: {
            rnd.* ^= rnd.* >> 12;
            rnd.* ^= rnd.* << 25;
            rnd.* ^= rnd.* >> 27;
            const x = rnd.* *% 0x2545F4914F6CDD1D;
            const u = @as(f64, @floatFromInt(x >> 11)) / 9007199254740992.0;
            const base = 20.0 + 5.0 * @sin(@as(f64, @floatFromInt(gi % 1000)) / 50.0);
            break :blk @round((base + (u - 0.5) * 0.1) * 100.0) / 100.0;
        },
    };
}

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
    zzig.Logger.init(io, gpa, null) catch {};
    defer zzig.Logger.shutdown();

    var rows: u64 = 10_000_000;
    var batch: usize = 5_000;
    var sst_pct: u32 = 0;
    var reps: usize = 5;
    var win_ms: i64 = 60_000;
    var ts_step: i64 = 10;
    var data_dir: []const u8 = "zig-qbench-tmp";
    var table: []const u8 = "qb";
    var vpat: VPat = .cycle;

    var args = try std.process.Args.Iterator.initAllocator(init.minimal.args, gpa);
    defer args.deinit();
    _ = args.next();
    while (args.next()) |arg| {
        if (optValue(arg, "rows")) |v| {
            rows = std.fmt.parseInt(u64, v, 10) catch return fail("--rows 不是整数：{s}", .{v});
        } else if (optValue(arg, "batch")) |v| {
            batch = std.fmt.parseInt(usize, v, 10) catch return fail("--batch 不是整数：{s}", .{v});
        } else if (optValue(arg, "sst-pct")) |v| {
            sst_pct = std.fmt.parseInt(u32, v, 10) catch return fail("--sst-pct 不是整数：{s}", .{v});
        } else if (optValue(arg, "reps")) |v| {
            reps = std.fmt.parseInt(usize, v, 10) catch return fail("--reps 不是整数：{s}", .{v});
        } else if (optValue(arg, "win-ms")) |v| {
            win_ms = std.fmt.parseInt(i64, v, 10) catch return fail("--win-ms 不是整数：{s}", .{v});
        } else if (optValue(arg, "ts-step")) |v| {
            ts_step = std.fmt.parseInt(i64, v, 10) catch return fail("--ts-step 不是整数：{s}", .{v});
        } else if (optValue(arg, "data-dir")) |v| {
            data_dir = v;
        } else if (optValue(arg, "table")) |v| {
            table = v;
        } else if (optValue(arg, "value-pattern")) |v| {
            if (std.mem.eql(u8, v, "cycle")) {
                vpat = .cycle;
            } else if (std.mem.eql(u8, v, "ramp")) {
                vpat = .ramp;
            } else if (std.mem.eql(u8, v, "sine")) {
                vpat = .sine;
            } else if (std.mem.eql(u8, v, "rand")) {
                vpat = .rand;
            } else if (std.mem.eql(u8, v, "const")) {
                vpat = .const_;
            } else if (std.mem.eql(u8, v, "sensor")) {
                vpat = .sensor;
            } else {
                return fail("--value-pattern 只能是 cycle / ramp / sine / rand / const / sensor（实际：{s}）", .{v});
            }
        } else {
            return fail("未知参数：{s}（可用 --rows --batch --sst-pct --reps --win-ms --ts-step --data-dir --table --value-pattern）", .{arg});
        }
    }
    if (batch == 0) return fail("--batch 必须 > 0", .{});
    if (reps == 0) return fail("--reps 必须 > 0", .{});
    if (ts_step <= 0) return fail("--ts-step 必须 > 0", .{});
    if (sst_pct > 99) return fail("--sst-pct 必须在 0..99", .{});

    // 1) 取空闲端口
    var port: u16 = 0;
    {
        const any = try std.Io.net.IpAddress.parse("127.0.0.1", 0);
        var srv = try any.listen(io, .{ .reuse_address = true });
        port = srv.socket.address.getPort();
        srv.deinit(io);
    }
    const addr = try std.fmt.allocPrint(gpa, "127.0.0.1:{d}", .{port});
    defer gpa.free(addr);
    const dir = try std.fmt.allocPrint(gpa, "{s}/node-1", .{data_dir});
    defer gpa.free(dir);
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    std.Io.Dir.cwd().deleteTree(io, data_dir) catch {};

    // 2) 起 1 节点（单副本 window 模式，与 §40 默认档一致）
    const peers = [_]node_mod.PeerAddr{.{ .id = 1, .addr = addr }};
    const node = try node_mod.Node.start(gpa, io, .{
        .id = 1,
        .listen = addr,
        .peers = &peers,
        .data_dir = dir,
        .tick_ms = 20,
        .wal_sync = .window,
    });
    defer node.stop();

    // 3) 等 leader → ADD_NODE → CREATE_VGROUP
    {
        var k: usize = 0;
        var ok = false;
        while (k < 400 and !ok) : (k += 1) {
            const reply = node_mod.clientCall(gpa, io, addr, "STATUS") catch {
                sleepMs(io, 25);
                continue;
            };
            defer gpa.free(reply);
            if (field(reply, "role=")) |r| ok = std.mem.eql(u8, r, "leader");
            if (!ok) sleepMs(io, 25);
        }
        if (!ok) return fail("等不到 leader", .{});
    }
    {
        const cmd = try std.fmt.allocPrint(gpa, "ADD_NODE 1 {s}", .{addr});
        defer gpa.free(cmd);
        const r = try node_mod.clientCall(gpa, io, addr, cmd);
        defer gpa.free(r);
        if (!std.mem.startsWith(u8, r, "OK")) return fail("ADD_NODE 失败：{s}", .{r});
    }
    {
        const r = try node_mod.clientCall(gpa, io, addr, "CREATE_VGROUP 1 1");
        defer gpa.free(r);
        if (!std.mem.startsWith(u8, r, "OK")) return fail("CREATE_VGROUP 失败：{s}", .{r});
    }
    {
        var k: usize = 0;
        var ok = false;
        while (k < 600 and !ok) : (k += 1) {
            const reply = node_mod.clientCall(gpa, io, addr, "GROUPS") catch {
                sleepMs(io, 25);
                continue;
            };
            defer gpa.free(reply);
            var lines = std.mem.splitScalar(u8, reply, '\n');
            while (lines.next()) |ln| {
                if (!std.mem.startsWith(u8, ln, "group=1 ")) continue;
                if (field(ln, "role=")) |r| ok = std.mem.eql(u8, r, "leader");
            }
            if (!ok) sleepMs(io, 25);
        }
        if (!ok) return fail("等不到 vgroup 1 的 leader", .{});
    }

    // 4) 写入（单连接、批写、ts 递增）
    const batches: u64 = (rows + batch - 1) / batch;
    const cli = try client_mod.Client.connect(gpa, io, "127.0.0.1", port);
    defer cli.close();
    var cmd: std.ArrayList(u8) = .empty;
    defer cmd.deinit(gpa);
    var rnd_state: u64 = 0x9E3779B97F4A7C15;
    {
        const t0 = std.Io.Clock.real.now(io).nanoseconds;
        var bno: u64 = 0;
        var written: u64 = 0;
        while (bno < batches) : (bno += 1) {
            const from = bno * @as(u64, batch);
            const n: usize = @intCast(@min(@as(u64, batch), rows - from));
            cmd.clearRetainingCapacity();
            try cmd.append(gpa, 2); // op=2 批量写入
            var b2: [2]u8 = undefined;
            std.mem.writeInt(u16, &b2, @intCast(table.len), .little);
            try cmd.appendSlice(gpa, &b2);
            try cmd.appendSlice(gpa, table);
            var b4: [4]u8 = undefined;
            std.mem.writeInt(u32, &b4, @intCast(n), .little);
            try cmd.appendSlice(gpa, &b4);
            try cmd.resize(gpa, cmd.items.len + n * 16);
            var p = cmd.items.len - n * 16;
            for (0..n) |i| {
                const gi = from + i;
                const ts: i64 = @as(i64, @intCast(gi)) * ts_step;
                const val: f64 = genValue(vpat, gi, &rnd_state); // 第67轮：可切换值分布
                std.mem.writeInt(i64, cmd.items[p..][0..8], ts, .little);
                std.mem.writeInt(u64, cmd.items[p + 8 ..][0..8], @bitCast(val), .little);
                p += 16;
            }
            const reply = cli.callKind(.ingest, cmd.items) catch |e| return fail("写入失败（已写 {d} 点）：{s}", .{ written, @errorName(e) });
            defer gpa.free(reply);
            if (!std.mem.startsWith(u8, reply, "OK")) return fail("写入失败（已写 {d} 点）：{s}", .{ written, reply[0..@min(reply.len, 200)] });
            written += n;
        }
        const t1 = std.Io.Clock.real.now(io).nanoseconds;
        const secs = @as(f64, @floatFromInt(t1 - t0)) / 1e9;
        std.debug.print("sxq：写入 {d} 点（batch={d}, ts-step={d}ms）耗时 {d:.3}s（{d:.0} 点/秒）\n", .{
            written, batch, ts_step, secs, @as(f64, @floatFromInt(written)) / secs,
        });
    }

    const max_ts: i64 = @as(i64, @intCast(rows - 1)) * ts_step;

    // 5) 可选：前 sst_pct% 的点落盘（走 SST 段读路径）
    if (sst_pct > 0) {
        const cutoff: i64 = @as(i64, @intCast(rows * sst_pct / 100)) * ts_step;
        const cmd2 = try std.fmt.allocPrint(gpa, "FLUSH_SST {s} {d}", .{ table, cutoff });
        defer gpa.free(cmd2);
        const r = node_mod.clientCall(gpa, io, addr, cmd2) catch |e| return fail("FLUSH_SST 失败：{s}", .{@errorName(e)});
        defer gpa.free(r);
        if (!std.mem.startsWith(u8, r, "OK")) return fail("FLUSH_SST 失败：{s}", .{r[0..@min(r.len, 200)]});
        std.debug.print("sxq：已落盘 ts < {d}（{d}%）的数据\n", .{ cutoff, sst_pct });
        // 第67轮：打印落盘后的实际存储占用（SST 段文件总字节 → 字节/点），值分布 = vpat
        const sst_dir_p = try std.fmt.allocPrint(gpa, "{s}/group-1/sst", .{dir});
        defer gpa.free(sst_dir_p);
        var nfiles: usize = 0;
        var bytes: u64 = 0;
        if (zzig.fsio.openDirIterable(io, sst_dir_p)) |d0| {
            var d = d0;
            defer d.close(io);
            var it = d.iterate();
            while (it.next(io) catch null) |e| {
                if (!std.mem.endsWith(u8, e.name, ".sst")) continue;
                const fp = try std.fmt.allocPrint(gpa, "{s}/{s}", .{ sst_dir_p, e.name });
                defer gpa.free(fp);
                const st = zzig.fsio.statFile(io, fp) catch continue;
                bytes += st.size;
                nfiles += 1;
            }
        } else |_| {}
        const flushed: u64 = rows * sst_pct / 100;
        if (flushed > 0) {
            std.debug.print("sxq 存储：SST {d} 个段文件共 {d} 字节 = {d:.2} 字节/点（落盘 {d} 点，值模式 {s}）\n", .{
                nfiles, bytes, @as(f64, @floatFromInt(bytes)) / @as(f64, @floatFromInt(flushed)), flushed, @tagName(vpat),
            });
        }
    }

    // 6) 查询场景
    var arena = std.heap.ArenaAllocator.init(gpa);
    defer arena.deinit();
    const a = arena.allocator();
    const one_pct: i64 = @max(@as(i64, 1), @divTrunc(max_ts, 100));
    const scenarios = [_]struct { name: []const u8, cmd: []const u8, points: u64 }{
        .{
            .name = "agg_full",
            .cmd = try std.fmt.allocPrint(a, "AGG {s} 0 {d}", .{ table, max_ts }),
            .points = rows,
        },
        .{
            .name = "agg_1pct",
            .cmd = try std.fmt.allocPrint(a, "AGG {s} {d} {d}", .{ table, max_ts - one_pct, max_ts }),
            .points = rows / 100,
        },
        .{
            .name = "agg_win",
            .cmd = try std.fmt.allocPrint(a, "AGG {s} 0 {d} {d}", .{ table, max_ts, win_ms }),
            .points = rows,
        },
        .{
            .name = "query_100",
            .cmd = try std.fmt.allocPrint(a, "QUERY {s} {d} {d} 100", .{ table, max_ts - one_pct, max_ts }),
            .points = 100,
        },
        .{
            .name = "sql_cnt",
            .cmd = try std.fmt.allocPrint(a, "SELECT count(*) FROM {s}", .{table}),
            .points = rows,
        },
        .{
            .name = "sql_sum",
            .cmd = try std.fmt.allocPrint(a, "SELECT sum(v) FROM {s} WHERE ts >= 0 AND ts <= {d}", .{ table, max_ts }),
            .points = rows,
        },
        .{
            // 第71轮：count(distinct v) —— cycle 模式下只有 1000 个不同值（去重集合很小）
            .name = "sql_distinct",
            .cmd = try std.fmt.allocPrint(a, "SELECT count(distinct v) FROM {s}", .{table}),
            .points = rows,
        },
    };

    var medians: [scenarios.len]f64 = @splat(0);
    for (scenarios, 0..) |sc, si| {
        // warmup 1 次 + reps 次计时
        var times: []f64 = try a.alloc(f64, reps);
        var warm_ms: f64 = 0; // 第 0 次 = 冷启动首查（SST 段摘要落盘时这里不解码整段）
        var k: usize = 0;
        while (k <= reps) : (k += 1) {
            const t0 = std.Io.Clock.real.now(io).nanoseconds;
            // 复用已建好的长连接（短连接 clientCall 每次要 TCP 握手，会把固定开销算进查询延迟）
            const reply = cli.call(sc.cmd) catch |e| return fail("场景 {s} 查询失败：{s}", .{ sc.name, @errorName(e) });
            const t1 = std.Io.Clock.real.now(io).nanoseconds;
            const ok = std.mem.startsWith(u8, reply, "OK");
            const head = reply[0..@min(reply.len, 160)];
            gpa.free(reply);
            if (!ok) return fail("场景 {s} 返回失败：{s}", .{ sc.name, head });
            if (k == 0) { // warmup（含冷启动首查：段摘要/块摘要首次构建）
                warm_ms = @as(f64, @floatFromInt(t1 - t0)) / 1e6;
                continue;
            }
            times[k - 1] = @as(f64, @floatFromInt(t1 - t0)) / 1e6;
        }
        std.mem.sort(f64, times, {}, std.sort.asc(f64));
        const med = times[reps / 2];
        medians[si] = med;
        const mps = @as(f64, @floatFromInt(sc.points)) / (med / 1e3) / 1e6;
        std.debug.print("Q {s:<10} median_ms={d:>9.3} min_ms={d:>9.3} max_ms={d:>9.3} cold_ms={d:>9.3} points={d} Mp/s={d:>8.2}\n", .{
            sc.name, med, times[0], times[reps - 1], warm_ms, sc.points, mps,
        });
    }
    std.debug.print("sxq 结果：rows={d} sst_pct={d} reps={d} win_ms={d} | agg_full={d:.3}ms agg_1pct={d:.3}ms agg_win={d:.3}ms query_100={d:.3}ms sql_cnt={d:.3}ms sql_sum={d:.3}ms sql_distinct={d:.3}ms\n", .{
        rows, sst_pct, reps, win_ms, medians[0], medians[1], medians[2], medians[3], medians[4], medians[5], medians[6],
    });
}

fn fail(comptime fmt: []const u8, args: anytype) error{QueryBenchFailed} {
    std.debug.print("错误：" ++ fmt ++ "\n", args);
    return error.QueryBenchFailed;
}
