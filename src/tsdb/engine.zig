//! vgroup 数据状态机（时序存储引擎最小版）。
//!
//! 当前版本：
//! - 表模型：measurement = 表名 + (ts: i64, value: f64)
//! - 行按 `ts` 升序维护（顺序写入 O(1) 尾插，乱序二分插入）
//! - 区间聚合（count / min / max / sum / avg / first_ts / last_ts）与区间取行
//! - 所有写入都通过 Raft 日志命令（`encodeInsert` / `encodeInsertBatch`），
//!   状态机应用是确定性的（无时钟、无随机），重放可完整重建。
//!
//! 后续：多列 schema、列式块存储（SST）+ 压缩、时间分区 + TTL、降采样。

const std = @import("std");
const log = @import("../log_tag.zig");

pub const Point = struct {
    ts: i64,
    value: f64,
};

const op_insert: u8 = 1;
const op_insert_batch: u8 = 2;

pub const max_table_name = 256;
pub const max_batch_rows = 65_536;

// ------------------------- 命令编解码 -------------------------

fn appendU16(list: *std.ArrayList(u8), gpa: std.mem.Allocator, v: u16) !void {
    var buf: [2]u8 = undefined;
    std.mem.writeInt(u16, &buf, v, .little);
    try list.appendSlice(gpa, &buf);
}

fn appendU32(list: *std.ArrayList(u8), gpa: std.mem.Allocator, v: u32) !void {
    var buf: [4]u8 = undefined;
    std.mem.writeInt(u32, &buf, v, .little);
    try list.appendSlice(gpa, &buf);
}

fn appendI64(list: *std.ArrayList(u8), gpa: std.mem.Allocator, v: i64) !void {
    var buf: [8]u8 = undefined;
    std.mem.writeInt(i64, &buf, v, .little);
    try list.appendSlice(gpa, &buf);
}

fn appendF64(list: *std.ArrayList(u8), gpa: std.mem.Allocator, v: f64) !void {
    var buf: [8]u8 = undefined;
    std.mem.writeInt(u64, &buf, @bitCast(v), .little);
    try list.appendSlice(gpa, &buf);
}

pub fn encodeInsert(
    gpa: std.mem.Allocator,
    out: *std.ArrayList(u8),
    table: []const u8,
    ts: i64,
    value: f64,
) !void {
    if (table.len == 0 or table.len > max_table_name) return error.BadTableName;
    if (!std.math.isFinite(value)) return error.BadValue;
    try out.append(gpa, op_insert);
    try appendU16(out, gpa, @intCast(table.len));
    try out.appendSlice(gpa, table);
    try appendI64(out, gpa, ts);
    try appendF64(out, gpa, value);
}

pub fn encodeInsertBatch(
    gpa: std.mem.Allocator,
    out: *std.ArrayList(u8),
    table: []const u8,
    points: []const Point,
) !void {
    if (table.len == 0 or table.len > max_table_name) return error.BadTableName;
    if (points.len == 0 or points.len > max_batch_rows) return error.BadBatchSize;
    for (points) |p| {
        if (!std.math.isFinite(p.value)) return error.BadValue;
    }
    try out.append(gpa, op_insert_batch);
    try appendU16(out, gpa, @intCast(table.len));
    try out.appendSlice(gpa, table);
    try appendU32(out, gpa, @intCast(points.len));
    for (points) |p| {
        try appendI64(out, gpa, p.ts);
        try appendF64(out, gpa, p.value);
    }
}

// ------------------------- 表与引擎 -------------------------

pub const Table = struct {
    name: []u8,
    rows: std.ArrayList(Point) = .empty,
};

pub const Aggregate = struct {
    count: usize = 0,
    min: f64 = 0,
    max: f64 = 0,
    sum: f64 = 0,
    avg: f64 = 0,
    first_ts: i64 = 0,
    last_ts: i64 = 0,
};

fn lowerBound(rows: []const Point, ts: i64) usize {
    var lo: usize = 0;
    var hi: usize = rows.len;
    while (lo < hi) {
        const mid = lo + (hi - lo) / 2;
        if (rows[mid].ts < ts) lo = mid + 1 else hi = mid;
    }
    return lo;
}

fn upperBound(rows: []const Point, ts: i64) usize {
    var lo: usize = 0;
    var hi: usize = rows.len;
    while (lo < hi) {
        const mid = lo + (hi - lo) / 2;
        if (rows[mid].ts <= ts) lo = mid + 1 else hi = mid;
    }
    return lo;
}

pub const Engine = struct {
    gpa: std.mem.Allocator,
    tables: std.StringHashMapUnmanaged(*Table) = .{},
    /// 按首次出现顺序保存表指针（SHOW_TABLES 输出稳定）
    order: std.ArrayList(*Table) = .empty,

    pub fn init(gpa: std.mem.Allocator) Engine {
        return .{ .gpa = gpa };
    }

    pub fn deinit(self: *Engine) void {
        for (self.order.items) |t| {
            self.gpa.free(t.name);
            t.rows.deinit(self.gpa);
            self.gpa.destroy(t);
        }
        self.order.deinit(self.gpa);
        self.tables.deinit(self.gpa);
    }

    pub fn tableCount(self: *const Engine) usize {
        return self.order.items.len;
    }

    pub fn getTable(self: *const Engine, name: []const u8) ?*Table {
        return self.tables.get(name);
    }

    fn findOrCreateTable(self: *Engine, name: []const u8) !*Table {
        if (self.tables.get(name)) |t| return t;
        if (name.len == 0 or name.len > max_table_name) return error.BadTableName;
        const t = try self.gpa.create(Table);
        errdefer self.gpa.destroy(t);
        const owned = try self.gpa.dupe(u8, name);
        errdefer self.gpa.free(owned);
        t.* = .{ .name = owned };
        try self.tables.put(self.gpa, owned, t);
        errdefer _ = self.tables.remove(owned);
        try self.order.append(self.gpa, t);
        log.info("引擎：新表 {s}（当前 {d} 张表）", .{ owned, self.order.items.len });
        return t;
    }

    fn insertPoint(t: *Table, gpa: std.mem.Allocator, p: Point) !void {
        const rows = t.rows.items;
        if (rows.len == 0 or p.ts >= rows[rows.len - 1].ts) {
            try t.rows.append(gpa, p); // 常见情形：按时间顺序写入
        } else {
            const idx = upperBound(rows, p.ts);
            try t.rows.insert(gpa, idx, p);
        }
    }

    /// 应用一条已提交的写入命令（Raft 状态机回调）
    pub fn applyCommand(self: *Engine, data: []const u8) !void {
        if (data.len < 1) return error.BadCommand;
        const op = data[0];
        switch (op) {
            op_insert => {
                if (data.len < 3) return error.Truncated;
                const nl = std.mem.readInt(u16, data[1..3], .little);
                const need = 3 + nl + 16;
                if (nl == 0 or data.len != need) return error.BadCommand;
                const name = data[3 .. 3 + nl];
                const ts = std.mem.readInt(i64, data[3 + nl ..][0..8], .little);
                const value: f64 = @bitCast(std.mem.readInt(u64, data[3 + nl + 8 ..][0..8], .little));
                if (!std.math.isFinite(value)) return error.BadValue;
                const t = try self.findOrCreateTable(name);
                try insertPoint(t, self.gpa, .{ .ts = ts, .value = value });
            },
            op_insert_batch => {
                if (data.len < 7) return error.Truncated;
                const nl = std.mem.readInt(u16, data[1..3], .little);
                if (nl == 0) return error.BadCommand;
                const hdr = 3 + @as(usize, nl) + 4;
                if (data.len < hdr) return error.Truncated;
                const name = data[3 .. 3 + nl];
                const count = std.mem.readInt(u32, data[3 + nl ..][0..4], .little);
                const need = hdr + @as(usize, count) * 16;
                if (count == 0 or count > max_batch_rows or data.len != need) return error.BadCommand;
                const cur = hdr;
                const t = try self.findOrCreateTable(name);
                // 先整体校验再写入，避免半批成功
                var i: u32 = 0;
                while (i < count) : (i += 1) {
                    const value: f64 = @bitCast(std.mem.readInt(u64, data[cur + i * 16 + 8 ..][0..8], .little));
                    if (!std.math.isFinite(value)) return error.BadValue;
                }
                i = 0;
                while (i < count) : (i += 1) {
                    const ts = std.mem.readInt(i64, data[cur + i * 16 ..][0..8], .little);
                    const value: f64 = @bitCast(std.mem.readInt(u64, data[cur + i * 16 + 8 ..][0..8], .little));
                    try insertPoint(t, self.gpa, .{ .ts = ts, .value = value });
                }
            },
            else => return error.BadCommand,
        }
    }

    /// 时间区间 [since, until] 的聚合；表不存在返回 null
    pub fn aggregate(self: *const Engine, table: []const u8, since: i64, until: i64) ?Aggregate {
        const t = self.tables.get(table) orelse return null;
        const rows = t.rows.items;
        const start = lowerBound(rows, since);
        const end = upperBound(rows, until);
        if (start >= end) return .{ .count = 0 };

        var agg: Aggregate = .{
            .count = end - start,
            .min = rows[start].value,
            .max = rows[start].value,
            .sum = 0,
            .first_ts = rows[start].ts,
            .last_ts = rows[end - 1].ts,
        };
        for (rows[start..end]) |p| {
            if (p.value < agg.min) agg.min = p.value;
            if (p.value > agg.max) agg.max = p.value;
            agg.sum += p.value;
        }
        agg.avg = agg.sum / @as(f64, @floatFromInt(agg.count));
        return agg;
    }

    /// 时间区间内的行（借用，指向内部存储；只读查询用）
    pub fn rowsInRange(self: *const Engine, table: []const u8, since: i64, until: i64) ?[]const Point {
        const t = self.tables.get(table) orelse return null;
        const rows = t.rows.items;
        return rows[lowerBound(rows, since)..upperBound(rows, until)];
    }
};

// ------------------------- 测试 -------------------------

test "引擎：单条/批量写入后按时间有序、区间聚合正确" {
    const gpa = std.testing.allocator;
    var eng = Engine.init(gpa);
    defer eng.deinit();

    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);

    // 乱序写入：ts = 300, 100, 200
    try encodeInsert(gpa, &buf, "sensor_1", 300, 3.0);
    try eng.applyCommand(buf.items);
    buf.clearRetainingCapacity();
    try encodeInsert(gpa, &buf, "sensor_1", 100, 1.0);
    try eng.applyCommand(buf.items);
    buf.clearRetainingCapacity();
    try encodeInsert(gpa, &buf, "sensor_1", 200, 2.0);
    try eng.applyCommand(buf.items);
    buf.clearRetainingCapacity();

    const rows = eng.rowsInRange("sensor_1", 0, 1000).?;
    try std.testing.expectEqual(@as(usize, 3), rows.len);
    try std.testing.expectEqual(@as(i64, 100), rows[0].ts);
    try std.testing.expectEqual(@as(i64, 200), rows[1].ts);
    try std.testing.expectEqual(@as(i64, 300), rows[2].ts);

    // 区间 [150, 300]
    const agg = eng.aggregate("sensor_1", 150, 300).?;
    try std.testing.expectEqual(@as(usize, 2), agg.count);
    try std.testing.expectEqual(@as(f64, 2.0), agg.min);
    try std.testing.expectEqual(@as(f64, 3.0), agg.max);
    try std.testing.expectEqual(@as(f64, 5.0), agg.sum);
    try std.testing.expectEqual(@as(f64, 2.5), agg.avg);
    try std.testing.expectEqual(@as(i64, 200), agg.first_ts);
    try std.testing.expectEqual(@as(i64, 300), agg.last_ts);

    // 空区间 / 不存在的表
    const empty = eng.aggregate("sensor_1", 400, 500).?;
    try std.testing.expectEqual(@as(usize, 0), empty.count);
    try std.testing.expect(eng.aggregate("nope", 0, 10) == null);

    // 批量写入
    const pts = [_]Point{
        .{ .ts = 400, .value = 4.0 },
        .{ .ts = 500, .value = 5.0 },
    };
    try encodeInsertBatch(gpa, &buf, "sensor_1", &pts);
    try eng.applyCommand(buf.items);
    buf.clearRetainingCapacity();
    try std.testing.expectEqual(@as(usize, 5), eng.rowsInRange("sensor_1", 0, 1000).?.len);
    try std.testing.expectEqual(@as(usize, 1), eng.tableCount());
}

test "引擎：非法数据被拒绝且不破坏既有数据" {
    const gpa = std.testing.allocator;
    var eng = Engine.init(gpa);
    defer eng.deinit();

    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);

    try std.testing.expectError(error.BadValue, encodeInsert(gpa, &buf, "t", 1, std.math.nan(f64)));
    try std.testing.expectError(error.BadTableName, encodeInsert(gpa, &buf, "", 1, 1.0));

    // 手工拼一条 NaN 的非法命令：apply 必须拒绝
    try buf.appendSlice(gpa, &[_]u8{ op_insert, 1, 0, 't' });
    try appendI64(&buf, gpa, 1);
    try appendF64(&buf, gpa, std.math.nan(f64));
    try std.testing.expectError(error.BadValue, eng.applyCommand(buf.items));
    buf.clearRetainingCapacity();
    try std.testing.expectEqual(@as(usize, 0), eng.tableCount());

    // 截断命令
    try std.testing.expectError(error.Truncated, eng.applyCommand(&[_]u8{ op_insert, 1 }));
    // 未知 op
    try std.testing.expectError(error.BadCommand, eng.applyCommand(&[_]u8{ 99, 0 }));
    // 批量里有非有限值：整批拒绝
    const bad = [_]Point{ .{ .ts = 1, .value = 1.0 }, .{ .ts = 2, .value = std.math.inf(f64) } };
    try std.testing.expectError(error.BadValue, encodeInsertBatch(gpa, &buf, "t", &bad));
}
