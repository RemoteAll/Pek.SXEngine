//! 集群统一帧协议：`[u32 长度][u8 类型][负载]`，小端。
//!
//! 长度前缀帧的读写（读缓冲 / 写缓冲 / 粘包 / 长度上限）已下沉到公共库
//! `zzig.framing.Conn`；本文件只保留**本协议的语义**：首字节是 `Kind`
//! （raft / client_request / client_reply），并做类型校验与文案化的失败日志。

const std = @import("std");
const zzig = @import("zzig");
const log = @import("../log_tag.zig");

pub const Kind = enum(u8) {
    raft = 1,
    client_request = 2,
    client_reply = 3,
    /// 二进制批量写入：payload 直接是引擎命令字节（op_insert / op_insert_batch），服务端零解析直接进 Raft/WAL
    ingest = 4,
};

pub const max_payload_len: usize = 64 * 1024 * 1024;

pub const Frame = struct {
    gpa: std.mem.Allocator,
    kind: Kind,
    /// 整帧负载（首字节 = Kind），由 `deinit` 释放
    raw: []const u8,

    /// 业务负载（去掉首字节的类型）
    pub fn payload(self: *const Frame) []const u8 {
        return self.raw[1..];
    }

    pub fn deinit(self: *Frame) void {
        if (self.raw.len > 0) self.gpa.free(self.raw);
        self.raw = &.{};
    }
};

/// 一条 TCP 连接（底层复用 `zzig.framing.Conn` 的读写缓冲）
pub const Conn = struct {
    inner: zzig.framing.Conn,

    /// 初始化（`Conn` 必须已稳定落在最终地址上，例如堆分配，不能栈上拷贝）
    pub fn init(self: *Conn, gpa: std.mem.Allocator, io: std.Io, stream: std.Io.net.Stream) void {
        self.inner.init(gpa, io, stream, max_payload_len);
    }

    /// 读一帧；对端正常关闭返回 null
    pub fn readFrame(self: *Conn) !?Frame {
        const raw = (try self.inner.readFrame()) orelse return null;
        if (raw.len == 0) {
            log.warn("读到空帧：缺少类型字节（期望 1..3）", .{});
            self.inner.gpa.free(raw);
            return error.InvalidFrameKind;
        }
        const kind = std.enums.fromInt(Kind, raw[0]) orelse {
            log.warn("读到非法帧类型：kind={d}（期望 1..3）", .{raw[0]});
            self.inner.gpa.free(raw);
            return error.InvalidFrameKind;
        };
        return .{ .gpa = self.inner.gpa, .kind = kind, .raw = raw };
    }

    /// 写一帧：`[u32 长度][kind][payload]`
    pub fn writeFrame(self: *Conn, kind: Kind, payload: []const u8) !void {
        if (payload.len + 1 > max_payload_len) return error.FrameTooLarge;
        const k: [1]u8 = .{@backingInt(kind)};
        try self.inner.writeFrame(&.{ &k, payload });
    }
};

/// 一次性写一帧（短连接场景：发完即关，不需要持有 Conn）
pub fn writeFrameOnce(io: std.Io, stream: std.Io.net.Stream, kind: Kind, payload: []const u8) !void {
    if (payload.len + 1 > max_payload_len) return error.FrameTooLarge;
    var wbuf: [8 * 1024]u8 = undefined;
    var w = stream.writer(io, &wbuf);
    var hdr: [5]u8 = undefined;
    std.mem.writeInt(u32, hdr[0..4], @intCast(payload.len + 1), .little);
    hdr[4] = @backingInt(kind);
    try w.interface.writeAll(&hdr);
    if (payload.len > 0) try w.interface.writeAll(payload);
    try w.interface.flush();
}

test "帧收发往返（本地回环连接）" {
    const gpa = std.testing.allocator;
    var threaded = std.Io.Threaded.init(gpa, .{});
    defer threaded.deinit();
    const io = threaded.io();

    const addr = try std.Io.net.IpAddress.parse("127.0.0.1", 0);
    var server = try addr.listen(io, .{ .reuse_address = true });
    defer server.deinit(io);
    const port = server.socket.address.getPort();

    const Ctx = struct {
        srv: *std.Io.net.Server,
        io: std.Io,
        gpa: std.mem.Allocator,

        fn run(ctx: *@This()) void {
            const s = ctx.srv.accept(ctx.io) catch return;
            defer s.close(ctx.io);
            const c = ctx.gpa.create(Conn) catch return;
            defer ctx.gpa.destroy(c);
            c.init(ctx.gpa, ctx.io, s);
            var f = (c.readFrame() catch return) orelse return;
            defer f.deinit();
            c.writeFrame(.client_reply, f.payload()) catch return;
        }
    };
    var ctx = Ctx{ .srv = &server, .io = io, .gpa = gpa };
    const t = try std.Thread.spawn(.{}, Ctx.run, .{&ctx});
    defer t.join();

    const caddr = try std.Io.net.IpAddress.parse("127.0.0.1", port);
    const stream = try caddr.connect(io, .{ .mode = .stream });
    defer stream.close(io);
    var conn: *Conn = try gpa.create(Conn);
    defer gpa.destroy(conn);
    conn.init(gpa, io, stream);
    try conn.writeFrame(.client_request, "PING");
    var reply = (try conn.readFrame()) orelse return error.NoReply;
    defer reply.deinit();
    try std.testing.expectEqual(Kind.client_reply, reply.kind);
    try std.testing.expectEqualStrings("PING", reply.payload());
}
