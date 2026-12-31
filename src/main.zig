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
    const gpa = init.gpa;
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
        \\  sxnode ctl <host:port> <命令> [参数...]
        \\
        \\ctl 命令：
        \\  PING
        \\  STATUS
        \\  SHOW_NODES
        \\  SHOW_VGROUPS
        \\  ADD_NODE <id> <addr>
        \\  SET_NODE_STATUS <id> <active|offline>
        \\  CREATE_VGROUP <id> <r1,r2,...>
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

    while (args.next()) |arg| {
        if (optValue(arg, "id")) |v| {
            id = std.fmt.parseInt(u32, v, 10) catch {
                std.debug.print("参数 --id 不是整数：{s}\n", .{v});
                return error.BadArgs;
            };
        } else if (optValue(arg, "listen")) |v| {
            listen = v;
        } else if (optValue(arg, "peers")) |v| {
            peers_text = v;
        } else if (optValue(arg, "data-dir")) |v| {
            data_dir = v;
        } else if (optValue(arg, "tick-ms")) |v| {
            tick_ms = std.fmt.parseInt(u64, v, 10) catch {
                std.debug.print("参数 --tick-ms 不是整数：{s}\n", .{v});
                return error.BadArgs;
            };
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
    const addr = try node_mod.parseListenAddr(addr_text);
    const stream = try addr.connect(io, .{ .mode = .stream });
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

/// 取 `--key=value` 的 value
fn optValue(arg: []const u8, comptime key: []const u8) ?[]const u8 {
    if (arg.len > key.len + 2 and std.mem.startsWith(u8, arg, "--") and
        std.mem.startsWith(u8, arg[2..], key) and arg[2 + key.len] == '=')
    {
        return arg[2 + key.len + 1 ..];
    }
    return null;
}

test "optValue 解析 --key=value" {
    try std.testing.expectEqualStrings("3", optValue("--id=3", "id").?);
    try std.testing.expectEqualStrings("127.0.0.1:7301", optValue("--listen=127.0.0.1:7301", "listen").?);
    try std.testing.expect(optValue("--id", "id") == null);
    try std.testing.expect(optValue("--idx=3", "id") == null);
}
