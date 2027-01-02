//! sxnode：Pek.SXEngine 节点与管理客户端（单二进制，无外部依赖）
//!
//! 用法：
//!   sxnode version
//!   sxnode start --id=1 --listen=127.0.0.1:7301 \
//!                --peers=1@127.0.0.1:7301,2@127.0.0.1:7302,3@127.0.0.1:7303 \
//!                --data-dir=data/node1
//!   sxnode ctl 127.0.0.1:7301 STATUS
//!   sxnode ctl 127.0.0.1:7301 ADD_NODE 2 127.0.0.1:7302
//!   sxnode ctl 127.0.0.1:7301 CREATE_VGROUP 1 1,2,3
//!   sxnode ctl 127.0.0.1:7301 SHOW_NODES
//!   sxnode ctl 127.0.0.1:7301 SHOW_VGROUPS

const std = @import("std");
const sxengine = @import("sxengine");
const zzig = @import("zzig");

const log = sxengine.log_tag;
const node_mod = sxengine.cluster.node;
const net = sxengine.net.frame;

const version = "0.1.0";

pub fn main(init: std.process.Init) !void {
    // 写入热路径的 800KB 级缓冲走大块缓存复用（实测：新分配 810KB 要 203µs，复用只 18µs）
    var big_cache = sxengine.big_alloc.BigCache.init(init.gpa);
    defer big_cache.deinit();
    const gpa = big_cache.allocator();
    const io = init.io;

    var args = try std.process.Args.Iterator.initAllocator(init.minimal.args, gpa);
    defer args.deinit();
    _ = args.next(); // 可执行文件名

    const cmd = args.next() orelse return printUsage();

    if (std.mem.eql(u8, cmd, "version") or std.mem.eql(u8, cmd, "--version")) {
        std.debug.print("sxnode {s} (Pek.SXEngine)\n", .{version});
        return;
    }
    if (std.mem.eql(u8, cmd, "help") or std.mem.eql(u8, cmd, "--help") or std.mem.eql(u8, cmd, "-h")) {
        return printUsage();
    }
    if (std.mem.eql(u8, cmd, "ctl")) {
        return runCtl(gpa, io, &args);
    }
    if (std.mem.eql(u8, cmd, "start")) {
        return runStart(gpa, io, &args);
    }

    std.debug.print("未知子命令：{s}\n", .{cmd});
    return printUsage();
}

fn printUsage() !void {
    std.debug.print(
        \\sxnode {s} —— Pek.SXEngine 集群节点 / 管理客户端
        \\
        \\用法：
        \\  sxnode version
        \\  sxnode start --id=<n> --listen=<host:port> --peers=<id@host:port,...> --data-dir=<dir> [--tick-ms=<n>]
        \\               [--wal-sync=strict|window] [--window-ms=<n>] [--ttl-ms=<n>] [--ttl-check-ms=<n>] [--ttl-partition-ms=<n>]
        \\               [--sst-flush-rows=<n>] [--sst-check-ms=<n>] [--sst-keep-rows=<n>] [--follower-read=off|local|lease]
        \\  sxnode ctl <host:port> <命令> [参数...]
        \\
        \\ctl 命令（元数据）：
        \\  PING / STATUS / GROUPS
        \\  SHOW_NODES / SHOW_VGROUPS
        \\  ADD_NODE <id> <addr>
        \\  SET_NODE_STATUS <id> <active|offline>
        \\  CREATE_VGROUP <id> <r1,r2,...>
        \\
        \\ctl 命令（数据，自动路由到 vgroup leader，任意节点都可发）：
        \\  INSERT <table> <ts_ms> <value>
        \\  AGG <table> <since_ts> <until_ts> [window_ms]   （给 window_ms 就是按窗口分桶的 INTERVAL 聚合）
        \\  QUERY <table> <since_ts> <until_ts> [limit]
        \\  SHOW_TABLES <group_id>
        \\  DROP_BEFORE <table> <cutoff_ts>      （TTL / 保留期：删 ts < cutoff，经 Raft 复制）
        \\  DROP_TABLE <table>                   （删表，经 Raft 复制）
        \\  SHOW_PARTITIONS <table> <partition_ms>       （时间分区视图：逐分区点数/时间范围）
        \\  DROP_PART_BEFORE <table> <partition_ms> <cutoff_ts>  （分区级 TTL：只删整分区）
        \\  FLUSH_SST <table> <cutoff_ts>                （SST 落盘：把 ts < cutoff 的整块写段文件并从内存移除）
        \\  （或启动时传 --sst-flush-rows=<n> 开启自动落盘：内存点数超阀就将最旧整块落成段）
        \\
        \\SQL 子集（第53轮，自动路由到 vgroup leader）：
        \\  SELECT * FROM <table> [WHERE ts >= A AND ts <= B] [LIMIT n]
        \\  SELECT count(*), sum(v), avg(v), min(v), max(v) FROM <table> [WHERE ts BETWEEN A AND B] [INTERVAL(10s)] [LIMIT n]
        \\  INSERT INTO <table> VALUES (<ts_ms>, <value>)
        \\
        \\示例（3 节点集群，本机起 3 个进程）：
        \\  sxnode start --id=1 --listen=127.0.0.1:7301 --peers=1@127.0.0.1:7301,2@127.0.0.1:7302,3@127.0.0.1:7303 --data-dir=data/node1
        \\  sxnode ctl 127.0.0.1:7301 STATUS
        \\
    , .{version});
}

// ------------------------- start -------------------------

fn runStart(gpa: std.mem.Allocator, io: std.Io, args: anytype) !void {
    var id: ?u32 = null;
    var listen: ?[]const u8 = null;
    var peers_text: ?[]const u8 = null;
    var data_dir: ?[]const u8 = null;
    var tick_ms: u64 = 20;
    // WAL 落盘模式默认 window（§40：对齐 TDengine 默认口径）；要「回包即落盘」显式传 --wal-sync=strict
    var wal_sync: node_mod.WalSync = .window;
    var window_ms: u64 = 5;
    // 第46轮：自动 TTL（0 = 关）；> 0 时 vgroup leader 周期提议 drop_before(now - ttl)
    var ttl_ms: u64 = 0;
    var ttl_check_ms: u64 = 1000;
    var ttl_partition_ms: u64 = 0; // 第48轮：> 0 时自动 TTL 按分区对齐（只删整分区）
    // 第50轮：自动 SST 落盘（0 = 关）；内存点数超过 sst_flush_rows 就把最旧整块落成段
    var sst_flush_rows: u64 = 0;
    var sst_check_ms: u64 = 1000;
    var sst_keep_rows: u64 = 4096;
    // 第54轮（读写分离 / follower read）：默认 off（读也只走 leader）
    var follower_read: node_mod.FollowerRead = .off;

    while (args.next()) |arg| {
        if (zzig.cli_args.flagValue(arg, "id")) |v| {
            id = std.fmt.parseInt(u32, v, 10) catch {
                std.debug.print("参数 --id 不是整数：{s}\n", .{v});
                return error.BadArgs;
            };
        } else if (zzig.cli_args.flagValue(arg, "listen")) |v| {
            listen = v;
        } else if (zzig.cli_args.flagValue(arg, "peers")) |v| {
            peers_text = v;
        } else if (zzig.cli_args.flagValue(arg, "data-dir")) |v| {
            data_dir = v;
        } else if (zzig.cli_args.flagValue(arg, "tick-ms")) |v| {
            tick_ms = std.fmt.parseInt(u64, v, 10) catch {
                std.debug.print("参数 --tick-ms 不是整数：{s}\n", .{v});
                return error.BadArgs;
            };
        } else if (zzig.cli_args.flagValue(arg, "wal-sync")) |v| {
            if (std.mem.eql(u8, v, "strict")) {
                wal_sync = .strict;
            } else if (std.mem.eql(u8, v, "window")) {
                wal_sync = .window;
            } else {
                std.debug.print("参数 --wal-sync 只能是 strict 或 window：{s}\n", .{v});
                return error.BadArgs;
            }
        } else if (zzig.cli_args.flagValue(arg, "window-ms")) |v| {
            window_ms = std.fmt.parseInt(u64, v, 10) catch {
                std.debug.print("参数 --window-ms 不是整数：{s}\n", .{v});
                return error.BadArgs;
            };
        } else if (zzig.cli_args.flagValue(arg, "ttl-ms")) |v| {
            ttl_ms = std.fmt.parseInt(u64, v, 10) catch {
                std.debug.print("参数 --ttl-ms 不是整数：{s}\n", .{v});
                return error.BadArgs;
            };
        } else if (zzig.cli_args.flagValue(arg, "ttl-check-ms")) |v| {
            ttl_check_ms = std.fmt.parseInt(u64, v, 10) catch {
                std.debug.print("参数 --ttl-check-ms 不是整数：{s}\n", .{v});
                return error.BadArgs;
            };
        } else if (zzig.cli_args.flagValue(arg, "ttl-partition-ms")) |v| {
            ttl_partition_ms = std.fmt.parseInt(u64, v, 10) catch {
                std.debug.print("参数 --ttl-partition-ms 不是整数：{s}\n", .{v});
                return error.BadArgs;
            };
        } else if (zzig.cli_args.flagValue(arg, "sst-flush-rows")) |v| {
            sst_flush_rows = std.fmt.parseInt(u64, v, 10) catch {
                std.debug.print("参数 --sst-flush-rows 不是整数：{s}\n", .{v});
                return error.BadArgs;
            };
        } else if (zzig.cli_args.flagValue(arg, "sst-check-ms")) |v| {
            sst_check_ms = std.fmt.parseInt(u64, v, 10) catch {
                std.debug.print("参数 --sst-check-ms 不是整数：{s}\n", .{v});
                return error.BadArgs;
            };
        } else if (zzig.cli_args.flagValue(arg, "sst-keep-rows")) |v| {
            sst_keep_rows = std.fmt.parseInt(u64, v, 10) catch {
                std.debug.print("参数 --sst-keep-rows 不是整数：{s}\n", .{v});
                return error.BadArgs;
            };
        } else if (zzig.cli_args.flagValue(arg, "follower-read")) |v| {
            if (std.mem.eql(u8, v, "off")) {
                follower_read = .off;
            } else if (std.mem.eql(u8, v, "local")) {
                follower_read = .local;
            } else if (std.mem.eql(u8, v, "lease")) {
                follower_read = .lease;
            } else {
                std.debug.print("参数 --follower-read 只能是 off / local / lease：{s}\n", .{v});
                return error.BadArgs;
            }
        } else {
            std.debug.print("未知参数：{s}\n", .{arg});
            return error.BadArgs;
        }
    }

    const node_id = id orelse {
        std.debug.print("缺少 --id\n", .{});
        return error.BadArgs;
    };
    const listen_text = listen orelse {
        std.debug.print("缺少 --listen\n", .{});
        return error.BadArgs;
    };
    const peers_raw = peers_text orelse {
        std.debug.print("缺少 --peers（格式：1@127.0.0.1:7301,2@127.0.0.1:7302）\n", .{});
        return error.BadArgs;
    };
    const dir = data_dir orelse "data";

    // 解析 peers：id@host:port,...
    var peers: std.ArrayList(node_mod.PeerAddr) = .empty;
    defer peers.deinit(gpa);
    var it = std.mem.tokenizeScalar(u8, peers_raw, ',');
    while (it.next()) |part| {
        const at = std.mem.indexOfScalar(u8, part, '@') orelse {
            std.debug.print("--peers 项格式错误（应为 id@host:port）：{s}\n", .{part});
            return error.BadArgs;
        };
        const pid = std.fmt.parseInt(u32, part[0..at], 10) catch {
            std.debug.print("--peers 项节点 id 错误：{s}\n", .{part});
            return error.BadArgs;
        };
        try peers.append(gpa, .{ .id = pid, .addr = part[at + 1 ..] });
    }

    const node = node_mod.Node.start(gpa, io, .{
        .id = node_id,
        .listen = listen_text,
        .peers = peers.items,
        .data_dir = dir,
        .tick_ms = tick_ms,
        .wal_sync = wal_sync,
        .wal_window_ms = window_ms,
        .ttl_ms = ttl_ms,
        .ttl_check_ms = ttl_check_ms,
        .ttl_partition_ms = ttl_partition_ms,
        .sst_flush_rows = sst_flush_rows,
        .sst_check_ms = sst_check_ms,
        .sst_keep_rows = sst_keep_rows,
        .follower_read = follower_read,
    }) catch |e| {
        std.debug.print("节点启动失败：{s}\n", .{@errorName(e)});
        return e;
    };

    log.info("节点运行中（Ctrl+C 退出）", .{});
    // 主线程常驻
    while (true) {
        std.Io.sleep(io, .{ .nanoseconds = 1 * std.time.ns_per_s }, .awake) catch {};
    }
    _ = node;
}

// ------------------------- ctl -------------------------

fn runCtl(gpa: std.mem.Allocator, io: std.Io, args: anytype) !void {
    const addr_text = args.next() orelse {
        std.debug.print("用法：sxnode ctl <host:port> <命令> [参数...]\n", .{});
        return error.BadArgs;
    };
    var cmd_buf: std.ArrayList(u8) = .empty;
    defer cmd_buf.deinit(gpa);
    while (args.next()) |a| {
        if (cmd_buf.items.len > 0) try cmd_buf.append(gpa, ' ');
        try cmd_buf.appendSlice(gpa, a);
    }
    if (cmd_buf.items.len == 0) {
        std.debug.print("缺少命令（如 STATUS / SHOW_NODES / ADD_NODE 2 127.0.0.1:7302）\n", .{});
        return error.BadArgs;
    }

    const reply = sendClientCommand(gpa, io, addr_text, cmd_buf.items) catch |e| {
        std.debug.print("连接 {s} 失败：{s}\n", .{ addr_text, @errorName(e) });
        return e;
    };
    defer gpa.free(reply);
    std.debug.print("{s}\n", .{reply});
}

/// 发一条客户端命令并读回包（集成测试也直接调用它）
pub fn sendClientCommand(gpa: std.mem.Allocator, io: std.Io, addr_text: []const u8, cmd: []const u8) ![]u8 {
    return node_mod.clientCall(gpa, io, addr_text, cmd);
}

// `--key=value` 参数解析已下沉到公共库 `zzig.cli_args.flagValue`（单测也随之搬到 zzig）
test "参数解析走 zzig.cli_args（防回退成自写）" {
    try std.testing.expectEqualStrings("3", zzig.cli_args.flagValue("--id=3", "id").?);
}
