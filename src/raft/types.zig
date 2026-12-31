//! Raft 基础类型与消息线格式（长度前缀帧的 payload 部分，小端编码）。

const std = @import("std");

pub const NodeId = u32;
pub const Term = u64;
pub const Index = u64;

pub const EntryKind = enum(u8) {
    noop = 0,
    command = 1,
};

/// 日志条目。`data` 归 Entry 所有（堆上切片，空切片为 `&.{}`）。
pub const Entry = struct {
    index: Index,
    term: Term,
    kind: EntryKind = .command,
    data: []const u8 = &.{},

    pub fn deinit(self: *Entry, gpa: std.mem.Allocator) void {
        if (self.data.len > 0) gpa.free(self.data);
        self.data = &.{};
    }

    pub fn clone(self: Entry, gpa: std.mem.Allocator) !Entry {
        const data: []const u8 = if (self.data.len == 0) &.{} else try gpa.dupe(u8, self.data);
        return .{ .index = self.index, .term = self.term, .kind = self.kind, .data = data };
    }
};

pub const VoteRequest = struct {
    last_log_index: Index,
    last_log_term: Term,
};

pub const VoteReply = struct {
    granted: bool,
};

pub const AppendRequest = struct {
    prev_log_index: Index,
    prev_log_term: Term,
    leader_commit: Index,
    entries: []Entry,
};

pub const AppendReply = struct {
    success: bool,
    match_index: Index = 0,
    conflict_index: Index = 0,
    conflict_term: Term = 0,
};

pub const Payload = union(enum) {
    request_vote: VoteRequest,
    request_vote_reply: VoteReply,
    append_entries: AppendRequest,
    append_entries_reply: AppendReply,
};

pub const Kind = enum(u8) {
    request_vote = 1,
    request_vote_reply = 2,
    append_entries = 3,
    append_entries_reply = 4,
};

pub const Message = struct {
    from: NodeId,
    to: NodeId,
    term: Term,
    payload: Payload,

    pub fn deinit(self: *Message, gpa: std.mem.Allocator) void {
        switch (self.payload) {
            .append_entries => |*ae| {
                for (ae.entries) |*e| e.deinit(gpa);
                if (ae.entries.len > 0) gpa.free(ae.entries);
                ae.entries = &.{};
            },
            else => {},
        }
    }

    pub fn clone(self: Message, gpa: std.mem.Allocator) !Message {
        var copy = self;
        switch (self.payload) {
            .append_entries => |ae| {
                const entries = try gpa.alloc(Entry, ae.entries.len);
                errdefer gpa.free(entries);
                var built: usize = 0;
                errdefer for (entries[0..built]) |*e| e.deinit(gpa);
                for (ae.entries, 0..) |e, i| {
                    entries[i] = try e.clone(gpa);
                    built = i + 1;
                }
                copy.payload = .{ .append_entries = .{
                    .prev_log_index = ae.prev_log_index,
                    .prev_log_term = ae.prev_log_term,
                    .leader_commit = ae.leader_commit,
                    .entries = entries,
                } };
            },
            else => {},
        }
        return copy;
    }
};

// ------------------------- 编解码 -------------------------

comptime {
    std.debug.assert(@sizeOf(Index) == 8);
    std.debug.assert(@sizeOf(Term) == 8);
}

fn writeU32(list: *std.ArrayList(u8), gpa: std.mem.Allocator, v: u32) !void {
    var buf: [4]u8 = undefined;
    std.mem.writeInt(u32, &buf, v, .little);
    try list.appendSlice(gpa, &buf);
}

fn writeU64(list: *std.ArrayList(u8), gpa: std.mem.Allocator, v: u64) !void {
    var buf: [8]u8 = undefined;
    std.mem.writeInt(u64, &buf, v, .little);
    try list.appendSlice(gpa, &buf);
}

fn writeU8(list: *std.ArrayList(u8), gpa: std.mem.Allocator, v: u8) !void {
    try list.append(gpa, v);
}

pub fn encodeMessage(msg: Message, out: *std.ArrayList(u8), gpa: std.mem.Allocator) !void {
    const kind: Kind = switch (msg.payload) {
        .request_vote => .request_vote,
        .request_vote_reply => .request_vote_reply,
        .append_entries => .append_entries,
        .append_entries_reply => .append_entries_reply,
    };
    try writeU8(out, gpa, @backingInt(kind));
    try writeU32(out, gpa, msg.from);
    try writeU32(out, gpa, msg.to);
    try writeU64(out, gpa, msg.term);
    switch (msg.payload) {
        .request_vote => |rv| {
            try writeU64(out, gpa, rv.last_log_index);
            try writeU64(out, gpa, rv.last_log_term);
        },
        .request_vote_reply => |rr| {
            try writeU8(out, gpa, if (rr.granted) 1 else 0);
        },
        .append_entries => |ae| {
            try writeU64(out, gpa, ae.prev_log_index);
            try writeU64(out, gpa, ae.prev_log_term);
            try writeU64(out, gpa, ae.leader_commit);
            try writeU32(out, gpa, @intCast(ae.entries.len));
            for (ae.entries) |e| {
                try writeU64(out, gpa, e.index);
                try writeU64(out, gpa, e.term);
                try writeU8(out, gpa, @backingInt(e.kind));
                try writeU32(out, gpa, @intCast(e.data.len));
                try out.appendSlice(gpa, e.data);
            }
        },
        .append_entries_reply => |ar| {
            try writeU8(out, gpa, if (ar.success) 1 else 0);
            try writeU64(out, gpa, ar.match_index);
            try writeU64(out, gpa, ar.conflict_index);
            try writeU64(out, gpa, ar.conflict_term);
        },
    }
}

pub const DecodeError = error{
    Truncated,
    BadKind,
    OutOfMemory,
};

const Cursor = struct {
    bytes: []const u8,
    pos: usize = 0,

    fn u8v(self: *Cursor) DecodeError!u8 {
        if (self.pos + 1 > self.bytes.len) return error.Truncated;
        const v = self.bytes[self.pos];
        self.pos += 1;
        return v;
    }
    fn u32v(self: *Cursor) DecodeError!u32 {
        if (self.pos + 4 > self.bytes.len) return error.Truncated;
        const v = std.mem.readInt(u32, self.bytes[self.pos..][0..4], .little);
        self.pos += 4;
        return v;
    }
    fn u64v(self: *Cursor) DecodeError!u64 {
        if (self.pos + 8 > self.bytes.len) return error.Truncated;
        const v = std.mem.readInt(u64, self.bytes[self.pos..][0..8], .little);
        self.pos += 8;
        return v;
    }
    fn slice(self: *Cursor, n: usize) DecodeError![]const u8 {
        if (self.pos + n > self.bytes.len) return error.Truncated;
        const v = self.bytes[self.pos .. self.pos + n];
        self.pos += n;
        return v;
    }
};

/// 解码消息：`entries` 的 data 会被复制到新分配的 slice（由调用方通过 `Message.deinit` 释放）。
pub fn decodeMessage(gpa: std.mem.Allocator, bytes: []const u8) DecodeError!Message {
    var cur: Cursor = .{ .bytes = bytes };
    const kind_raw = try cur.u8v();
    const kind: Kind = std.enums.fromInt(Kind, kind_raw) orelse return error.BadKind;
    const from = try cur.u32v();
    const to = try cur.u32v();
    const term = try cur.u64v();

    switch (kind) {
        .request_vote => {
            const last_log_index = try cur.u64v();
            const last_log_term = try cur.u64v();
            return .{ .from = from, .to = to, .term = term, .payload = .{ .request_vote = .{
                .last_log_index = last_log_index,
                .last_log_term = last_log_term,
            } } };
        },
        .request_vote_reply => {
            const granted = (try cur.u8v()) != 0;
            return .{ .from = from, .to = to, .term = term, .payload = .{ .request_vote_reply = .{ .granted = granted } } };
        },
        .append_entries => {
            const prev_log_index = try cur.u64v();
            const prev_log_term = try cur.u64v();
            const leader_commit = try cur.u64v();
            const count = try cur.u32v();
            if (count > 1_000_000) return error.Truncated;
            const entries = try gpa.alloc(Entry, count);
            var built: usize = 0;
            errdefer {
                for (entries[0..built]) |*e| e.deinit(gpa);
                gpa.free(entries);
            }
            while (built < count) : (built += 1) {
                const idx = try cur.u64v();
                const et = try cur.u64v();
                const ek_raw = try cur.u8v();
                const ek: EntryKind = std.enums.fromInt(EntryKind, ek_raw) orelse return error.BadKind;
                const dlen = try cur.u32v();
                const d = try cur.slice(dlen);
                const data: []const u8 = if (d.len == 0) &.{} else try gpa.dupe(u8, d);
                entries[built] = .{ .index = idx, .term = et, .kind = ek, .data = data };
            }
            return .{ .from = from, .to = to, .term = term, .payload = .{ .append_entries = .{
                .prev_log_index = prev_log_index,
                .prev_log_term = prev_log_term,
                .leader_commit = leader_commit,
                .entries = entries,
            } } };
        },
        .append_entries_reply => {
            const success = (try cur.u8v()) != 0;
            const match_index = try cur.u64v();
            const conflict_index = try cur.u64v();
            const conflict_term = try cur.u64v();
            return .{ .from = from, .to = to, .term = term, .payload = .{ .append_entries_reply = .{
                .success = success,
                .match_index = match_index,
                .conflict_index = conflict_index,
                .conflict_term = conflict_term,
            } } };
        },
    }
}

// ------------------------- 测试 -------------------------

test "消息编解码往返：append_entries 带条目" {
    const gpa = std.testing.allocator;
    const entries = try gpa.alloc(Entry, 2);
    entries[0] = .{ .index = 1, .term = 2, .kind = .noop };
    entries[1] = .{ .index = 2, .term = 2, .kind = .command, .data = try gpa.dupe(u8, "hello") };
    var msg: Message = .{ .from = 1, .to = 2, .term = 2, .payload = .{ .append_entries = .{
        .prev_log_index = 0,
        .prev_log_term = 0,
        .leader_commit = 1,
        .entries = entries,
    } } };
    defer msg.deinit(gpa);

    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);
    try encodeMessage(msg, &buf, gpa);

    var decoded = try decodeMessage(gpa, buf.items);
    defer decoded.deinit(gpa);

    try std.testing.expectEqual(msg.from, decoded.from);
    try std.testing.expectEqual(msg.to, decoded.to);
    try std.testing.expectEqual(msg.term, decoded.term);
    const ae = decoded.payload.append_entries;
    try std.testing.expectEqual(@as(usize, 2), ae.entries.len);
    try std.testing.expectEqualStrings("hello", ae.entries[1].data);
    try std.testing.expectEqual(EntryKind.noop, ae.entries[0].kind);
}

test "消息编解码：截断数据返回 Truncated" {
    const gpa = std.testing.allocator;
    const bytes = [_]u8{ 3, 1, 0, 0, 0, 2, 0, 0, 0 }; // 只有 kind/from/to，缺 term
    try std.testing.expectError(error.Truncated, decodeMessage(gpa, &bytes));
}

test "消息深拷贝独立释放" {
    const gpa = std.testing.allocator;
    const entries = try gpa.alloc(Entry, 1);
    entries[0] = .{ .index = 1, .term = 1, .data = try gpa.dupe(u8, "x") };
    var msg: Message = .{ .from = 1, .to = 2, .term = 1, .payload = .{ .append_entries = .{
        .prev_log_index = 0,
        .prev_log_term = 0,
        .leader_commit = 0,
        .entries = entries,
    } } };
    defer msg.deinit(gpa);
    var copy = try msg.clone(gpa);
    defer copy.deinit(gpa);
    try std.testing.expectEqualStrings("x", copy.payload.append_entries.entries[0].data);
}
