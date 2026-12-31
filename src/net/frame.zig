//! 集群统一帧协议：[u32 长度][u8 类型][负载]，小端。
//!
//! - 同一 TCP 连接上可连续收发多帧（`Conn` 持有读 / 写缓冲，不丢粘包数据）
//! - 类型：`raft`（Raft RPC）、`client_request`（管理/接入命令）、`client_reply`

const std = @import("std");
const log = @import("../log_tag.zig");

pub const Kind = enum(u8) {
    raft = 1,
    client_request = 2,
    client_reply = 3,
};

pub const max_payload_len: usize = 64 * 1024 * 1024;
const header_len: usize = 5;

pub const Frame = struct {
    gpa: std.mem.Allocator,
    kind: Kind,
    payload: []const u8,

    pub fn deinit(self: *Frame) void {
        if (self.payload.len > 0) self.gpa.free(self.payload);
        self.payload = &.{};
    }
};

/// 一条 TCP 连接（持有读写缓冲，保证同一连接多帧不丢数据）
pub const Conn = struct {
    gpa: std.mem.Allocator,
    io: std.Io,
    reader: std.Io.net.Stream.Reader,
    writer: std.Io.net.Stream.Writer,
    rbuf: [16 * 1024]u8,
    wbuf: [16 * 1024]u8,

    /// 初始化（`Conn` 必须已稳定落在最终地址上，例如堆分配，不能栈上拷贝）
    pub fn init(self: *Conn, gpa: std.mem.Allocator, io: std.Io, stream: std.Io.net.Stream) void {
        self.gpa = gpa;
        self.io = io;
        self.reader = stream.reader(io, &self.rbuf);
        self.writer = stream.writer(io, &self.wbuf);
    }

    /// 读一帧；对端正常关闭返回 null
    pub fn readFrame(self: *Conn) !?Frame {
        var hdr: [header_len]u8 = undefined;
        const n = try self.reader.interface.readSliceShort(&hdr);
        if (n == 0) return null; // 对端关闭
        if (n < hdr.len) try self.reader.interface.readSliceAll(hdr[n..]);

        const payload_len = std.mem.readInt(u32, hdr[0..4], .little);
        const kind = std.enums.fromInt(Kind, hdr[4]) orelse {
            log.warn("读到非法帧类型：kind={d}（期望 1..3）", .{hdr[4]});
            return error.InvalidFrameKind;
        };
        if (payload_len > max_payload_len) {
            log.err("拒绝超大帧：声明 {d} 字节，超过上限 {d}", .{ payload_len, max_payload_len });
            return error.FrameTooLarge;
        }

        const payload = try self.gpa.alloc(u8, payload_len);
        errdefer self.gpa.free(payload);
        if (payload_len > 0) try self.reader.interface.readSliceAll(payload);
        return .{ .gpa = self.gpa, .kind = kind, .payload = payload };
    }

    pub fn writeFrame(self: *Conn, kind: Kind, payload: []const u8) !void {
        if (payload.len > max_payload_len) return error.FrameTooLarge;
        var hdr: [header_len]u8 = undefined;
        std.mem.writeInt(u32, hdr[0..4], @intCast(payload.len), .little);
        hdr[4] = @backingInt(kind);
        try self.writer.interface.writeAll(&hdr);
        if (payload.len > 0) try self.writer.interface.writeAll(payload);
        try self.writer.interface.flush();
    }
};

/// 一次性写一帧（短连接场景：发完即关，不需要持有 Conn）
pub fn writeFrameOnce(io: std.Io, stream: std.Io.net.Stream, kind: Kind, payload: []const u8) !void {
    if (payload.len > max_payload_len) return error.FrameTooLarge;
    var wbuf: [8 * 1024]u8 = undefined;
    var w = stream.writer(io, &wbuf);
    var hdr: [header_len]u8 = undefined;
    std.mem.writeInt(u32, hdr[0..4], @intCast(payload.len), .little);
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

    var accept_thread = try std.Thread.spawn(.{}, struct {
        fn run(srv: *std.Io.net.Server, io2: std.Io, gpa2: std.mem.Allocator, p: u16, a: *const std.Io.net.IpAddress) !void {
            _ = p;
            _ = a;
            const s = try srv.accept(io2);
            defer s.close(io2);
            var c: *Conn = try gpa2.create(Conn);
            defer gpa2.destroy(c);
            c.init(gpa2, io2, s);
            var f = (try c.readFrame()) orelse return error.NoFrame;
            defer f.deinit();
            try c.writeFrame(.client_reply, f.payload);
        }
        fn threadEntry(srv: *std.Io.net.Server, io2: std.Io, gpa2: std.mem.Allocator, p: u16, a: *const std.Io.net.IpAddress) void {
            run(srv, io2, gpa2, p, a) catch |e| log.err("测试服务端出错：{s}", .{@errorName(e)});
        }
    }.threadEntry, .{ &server, io, gpa, port, &addr });
    defer accept_thread.join();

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
    try std.testing.expectEqualStrings("PING", reply.payload);
}
