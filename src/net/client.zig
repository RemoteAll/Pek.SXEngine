//! 长连接客户端（一次连接多次请求 / 响应），基准与后续 CLI 复用。
//!
//! 短连接（`node.clientCall`）适合一次性命令；批量写入 / 压测用本模块复用连接，
//! 避免每条命令一次 TCP 握手。

const std = @import("std");
const zzig = @import("zzig");
const frame_mod = @import("frame.zig");
const log = @import("../log_tag.zig");

const Conn = frame_mod.Conn;
const Frame = frame_mod.Frame;

/// 建立长连接的 connect 超时（ms）与轮询间隔（ms）
const connect_timeout_ms: u32 = 3000;
const connect_poll_ms: u64 = 5;

pub const Client = struct {
    gpa: std.mem.Allocator,
    io: std.Io,
    stream: std.Io.net.Stream,
    conn: *Conn,

    /// 解析 "host:port" 并建立长连接
    /// （注：Zig 0.17 Windows 的 `netConnectIpWindows` 没实现 timeout，传 `ConnectOptions.timeout` 会直接 panic；
    ///  所以改走 `zzig.connect.tcpWithTimeout`，用并发 connect + 轮询实现超时）
    pub fn connect(gpa: std.mem.Allocator, io: std.Io, host: []const u8, port: u16) !*Client {
        const stream = try zzig.connect.tcpWithTimeout(io, gpa, host, port, connect_timeout_ms, connect_poll_ms);

        const conn = gpa.create(Conn) catch |e| {
            stream.close(io);
            return e;
        };
        errdefer gpa.destroy(conn);

        const self = try gpa.create(Client);
        errdefer gpa.destroy(self);

        conn.init(gpa, io, stream);
        self.* = .{
            .gpa = gpa,
            .io = io,
            .stream = stream,
            .conn = conn,
        };
        return self;
    }

    pub fn close(self: *Client) void {
        self.stream.close(self.io);
        self.gpa.destroy(self.conn);
        self.gpa.destroy(self);
    }

    /// 发一条客户端文本命令（client_request 帧），读回 client_reply 负载（调用方 free）
    pub fn call(self: *Client, cmd: []const u8) ![]u8 {
        return self.callKind(.client_request, cmd);
    }

    /// 发任意类型的请求帧（如 `.ingest` 二进制批量写入），读回 client_reply 负载（调用方 free）
    pub fn callKind(self: *Client, kind: frame_mod.Kind, payload: []const u8) ![]u8 {
        try self.conn.writeFrame(kind, payload);
        var frame = (try self.conn.readFrame()) orelse return error.ConnectionClosed;
        defer frame.deinit();
        if (frame.kind != .client_reply) {
            log.warn("长连接客户端收到意外帧类型：{s}（期望 client_reply）", .{@tagName(frame.kind)});
            return error.UnexpectedFrame;
        }
        return self.gpa.dupe(u8, frame.payload());
    }
};
