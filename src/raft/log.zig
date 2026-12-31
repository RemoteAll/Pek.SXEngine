//! Raft 日志：内存镜像 + 快照索引/任期（压缩后保留元信息）。

const std = @import("std");
const types = @import("types.zig");
const Entry = types.Entry;
const Index = types.Index;
const Term = types.Term;

pub const Log = struct {
    gpa: std.mem.Allocator,
    entries: std.ArrayList(Entry) = .empty,
    /// 已被快照覆盖的最后索引（其任期记录在 snapshot_term）
    snapshot_index: Index = 0,
    snapshot_term: Term = 0,

    pub fn init(gpa: std.mem.Allocator) Log {
        return .{ .gpa = gpa };
    }

    pub fn deinit(self: *Log) void {
        for (self.entries.items) |*e| e.deinit(self.gpa);
        self.entries.deinit(self.gpa);
        self.entries = .empty;
    }

    /// 内存中第一条条目的索引
    pub fn firstIndex(self: *const Log) Index {
        return self.snapshot_index + 1;
    }

    pub fn lastIndex(self: *const Log) Index {
        return self.snapshot_index + @as(Index, @intCast(self.entries.items.len));
    }

    pub fn lastTerm(self: *const Log) Term {
        if (self.entries.items.len == 0) return self.snapshot_term;
        return self.entries.items[self.entries.items.len - 1].term;
    }

    /// 查询 index 处任期；index 被压缩或越界返回 null
    pub fn termAt(self: *const Log, index: Index) ?Term {
        if (index == 0) return 0;
        if (index == self.snapshot_index) return self.snapshot_term;
        if (index < self.snapshot_index or index > self.lastIndex()) return null;
        const off = index - self.firstIndex();
        return self.entries.items[@intCast(off)].term;
    }

    pub fn at(self: *Log, index: Index) ?*Entry {
        if (index < self.firstIndex() or index > self.lastIndex()) return null;
        return &self.entries.items[@intCast(index - self.firstIndex())];
    }

    /// 追加条目：index 必须紧接 `lastIndex() + 1`
    pub fn append(self: *Log, entry: Entry) !void {
        std.debug.assert(entry.index == self.lastIndex() + 1);
        try self.entries.append(self.gpa, entry);
    }

    /// 删除 index 及之后的全部条目（冲突回退）
    pub fn truncateFrom(self: *Log, index: Index) void {
        if (index > self.lastIndex()) return;
        if (index <= self.snapshot_index) {
            // 不应回退到快照之前；调用方保证不会发生
            std.debug.assert(index > self.snapshot_index);
            return;
        }
        const off: usize = @intCast(index - self.firstIndex());
        for (self.entries.items[off..]) |*e| e.deinit(self.gpa);
        self.entries.shrinkRetainingCapacity(off);
    }

    /// 快照压缩：丢弃 <= index 的条目（index 必须在 [snapshot_index, lastIndex] 内）
    pub fn compactTo(self: *Log, index: Index, term: Term) void {
        if (index <= self.snapshot_index) return;
        std.debug.assert(index <= self.lastIndex());
        const drop: usize = @intCast(index - self.snapshot_index);
        for (self.entries.items[0..drop]) |*e| e.deinit(self.gpa);
        const remain = self.entries.items.len - drop;
        // 前移剩余条目
        std.mem.copyForwards(Entry, self.entries.items[0..remain], self.entries.items[drop..]);
        self.entries.shrinkRetainingCapacity(remain);
        self.snapshot_index = index;
        self.snapshot_term = term;
    }

    /// 释放 ≤ index 的条目的**命令数据**（保留 index/term 壳，供一致性校验用）。
    /// 一份数据不应该同时占「引擎块 + 日志条目」两份内存；
    /// 调用方（Raft）保证这些条目已应用且不会再被重发。返回释放字节数。
    pub fn trimDataBelow(self: *Log, index: Index) usize {
        if (self.entries.items.len == 0) return 0;
        var freed: usize = 0;
        for (self.entries.items) |*e| {
            if (e.index > index) break;
            if (e.data.len > 0) {
                freed += e.data.len;
                self.gpa.free(e.data);
                e.data = &.{};
            }
        }
        return freed;
    }

    /// 返回 [index, lastIndex] 范围内最多 max 条（不复制，借用）
    pub fn sliceFrom(self: *const Log, index: Index, max: usize) []const Entry {
        if (index < self.firstIndex() or index > self.lastIndex()) return &.{};
        const off: usize = @intCast(index - self.firstIndex());
        const end = @min(self.entries.items.len, off + max);
        return self.entries.items[off..end];
    }

    /// 清空全部条目（保留快照元信息）
    pub fn clear(self: *Log) void {
        for (self.entries.items) |*e| e.deinit(self.gpa);
        self.entries.clearRetainingCapacity();
    }
};

test "日志基础：追加/任期/截断/压缩" {
    const gpa = std.testing.allocator;
    var log = Log.init(gpa);
    defer log.deinit();

    try std.testing.expectEqual(@as(Index, 0), log.lastIndex());

    try log.append(.{ .index = 1, .term = 1 });
    try log.append(.{ .index = 2, .term = 1 });
    try log.append(.{ .index = 3, .term = 2 });

    try std.testing.expectEqual(@as(Index, 3), log.lastIndex());
    try std.testing.expectEqual(@as(Term, 2), log.lastTerm());
    try std.testing.expectEqual(@as(?Term, 1), log.termAt(2));
    try std.testing.expectEqual(@as(?Term, null), log.termAt(9));

    // 从 2 截断（冲突回退）
    log.truncateFrom(2);
    try std.testing.expectEqual(@as(Index, 1), log.lastIndex());
    try log.append(.{ .index = 2, .term = 3 });
    try std.testing.expectEqual(@as(Term, 3), log.lastTerm());

    // 压缩到 1（term=1）
    log.compactTo(1, 1);
    try std.testing.expectEqual(@as(Index, 1), log.snapshot_index);
    try std.testing.expectEqual(@as(Index, 2), log.firstIndex());
    try std.testing.expectEqual(@as(Index, 2), log.lastIndex());
    try std.testing.expectEqual(@as(?Term, 1), log.termAt(1));
    try std.testing.expectEqual(@as(?Term, 3), log.termAt(2));
    try std.testing.expectEqual(@as(usize, 1), log.sliceFrom(2, 10).len);
}

test "sliceFrom 范围" {
    const gpa = std.testing.allocator;
    var log = Log.init(gpa);
    defer log.deinit();
    for (1..6) |i| try log.append(.{ .index = @intCast(i), .term = 1 });
    try std.testing.expectEqual(@as(usize, 5), log.sliceFrom(1, 100).len);
    try std.testing.expectEqual(@as(usize, 2), log.sliceFrom(4, 100).len);
    try std.testing.expectEqual(@as(usize, 0), log.sliceFrom(6, 10).len);
    try std.testing.expectEqual(@as(u64, 3), log.sliceFrom(3, 100)[0].index);
}

test "日志：载荷回收（trimDataBelow 释放已应用条目的命令数据，保留 index/term）" {
    const gpa = std.testing.allocator;
    var log = Log.init(gpa);
    defer log.deinit();

    // 3 条带 1KB 载荷的命令
    var i: usize = 0;
    while (i < 3) : (i += 1) {
        const data = try gpa.alloc(u8, 1024);
        @memset(data, @intCast(i));
        try log.append(.{ .index = @intCast(i + 1), .term = 1, .data = data });
    }

    // 回收 ≤ 2：1、2 的 data 被释放，3 不动
    const freed = log.trimDataBelow(2);
    try std.testing.expectEqual(@as(usize, 2048), freed);
    try std.testing.expectEqual(@as(usize, 0), log.at(1).?.data.len);
    try std.testing.expectEqual(@as(usize, 0), log.at(2).?.data.len);
    try std.testing.expectEqual(@as(usize, 1024), log.at(3).?.data.len);

    // index/term 壳还在：一致性校验不受影响
    try std.testing.expectEqual(@as(?Term, 1), log.termAt(1));
    try std.testing.expectEqual(@as(?Term, 1), log.termAt(2));
    try std.testing.expectEqual(@as(Index, 3), log.lastIndex());

    // 重复回收是幂等的
    try std.testing.expectEqual(@as(usize, 0), log.trimDataBelow(2));
}
