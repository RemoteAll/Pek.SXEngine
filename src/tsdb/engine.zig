//! vgroup 数据状态机（时序存储引擎最小版）。
//!
//! 当前版本：
//! - 表模型：measurement = 表名 + (ts: i64, value: f64)
//! - 行按 `ts` 升序维护：表内分块（512 点/块），块内有序、块间不重叠；
//!   顺序写入 O(1) 尾插，乱序插入只搬一个块（≤ 8KB）
//! - 区间聚合（count / min / max / sum / avg / first_ts / last_ts）与区间取行
//! - 所有写入都通过 Raft 日志命令（`encodeInsert` / `encodeInsertBatch`），
//!   状态机应用是确定性的（无时钟、无随机），重放可完整重建。
//!
//! 后续：多列 schema、列式块存储（SST）+ 压缩、时间分区 + TTL、降采样。

const std = @import("std");
const log = @import("../log_tag.zig");

fn nowNsEngine() u64 {
    var q: i64 = 0;
    _ = std.os.windows.ntdll.RtlQueryPerformanceCounter(&q);
    var f: i64 = 0;
    _ = std.os.windows.ntdll.RtlQueryPerformanceFrequency(&f);
    const fv: i64 = if (f == 0) 10_000_000 else f;
    return @intCast(@divTrunc(@as(i128, q) * 1_000_000_000, @as(i128, fv)));
}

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

/// 块容量（点）。表内按块有序存储：每块 512 点 = 8KB，块内按 ts 升序、块间 ts 区间不重叠。
/// 乱序插入只搬一个块（≤ 8KB），不再像整表 ArrayList 那样按表大小搬移
/// （实测：1 节点 4 连接写同一张表，整表搬移比每连接独立表慢 6 倍）。
const block_cap: usize = 512;

const Block = struct {
    len: usize = 0,
    pts: [block_cap]Point = undefined,

    fn firstTs(self: *const Block) i64 {
        return self.pts[0].ts;
    }

    fn lastTs(self: *const Block) i64 {
        return self.pts[self.len - 1].ts;
    }

    fn slice(self: *const Block) []const Point {
        return self.pts[0..self.len];
    }
};

/// 两级块索引的一页：512 个「块指针 + 块末 ts」槽。
/// 为什么要两级：split 要往索引里插一项，单数组在 39000 块规模下每批 98 次中间插入
/// 要搬 1530µs（`artifacts/mb_shift.zig` 实测）→ 两级后只在页内搬（≤8KB）+ 页表搬指针（76 项）。
const chunk_cap: usize = 512;

const BlockRef = struct {
    b: *Block,
    max_ts: i64,
};

const BlockChunk = struct {
    refs: [chunk_cap]BlockRef = undefined,
    len: usize = 0,
};

/// 按全局块下标顺序遍历（`iterFrom(start)` 从第 start 块开始）
const BlockIter = struct {
    t: *const Table,
    ci: usize = 0,
    off: usize = 0,

    fn next(self: *BlockIter) ?*Block {
        while (self.ci < self.t.chunks.items.len) {
            const c = self.t.chunks.items[self.ci];
            if (self.off < c.len) {
                const b = c.refs[self.off].b;
                self.off += 1;
                return b;
            }
            self.ci += 1;
            self.off = 0;
        }
        return null;
    }
};

pub const Table = struct {
    name: []u8,
    chunks: std.ArrayList(*BlockChunk) = .empty,
    n_blocks: usize = 0,
    row_count: usize = 0,

    fn deinitTable(self: *Table, gpa: std.mem.Allocator) void {
        for (self.chunks.items) |c| {
            for (c.refs[0..c.len]) |r| gpa.destroy(r.b);
            gpa.destroy(c);
        }
        self.chunks.deinit(gpa);
        gpa.free(self.name);
    }

    pub fn rowCount(self: *const Table) usize {
        return self.row_count;
    }

    /// 表内最大 ts（空表返回 null）
    pub fn maxTs(self: *const Table) ?i64 {
        if (self.n_blocks == 0) return null;
        return self.blockAt(self.n_blocks - 1).lastTs();
    }

    fn blockAt(self: *const Table, i: usize) *Block {
        var base: usize = 0;
        for (self.chunks.items) |c| {
            if (i < base + c.len) return c.refs[i - base].b;
            base += c.len;
        }
        unreachable;
    }

    fn refAt(self: *Table, i: usize) *BlockRef {
        var base: usize = 0;
        for (self.chunks.items) |c| {
            if (i < base + c.len) return &c.refs[i - base];
            base += c.len;
        }
        unreachable;
    }

    fn iterFrom(self: *const Table, start: usize) BlockIter {
        var it = BlockIter{ .t = self };
        var skip = start;
        while (it.ci < self.chunks.items.len) {
            const c = self.chunks.items[it.ci];
            if (skip < c.len) {
                it.off = skip;
                return it;
            }
            skip -= c.len;
            it.ci += 1;
        }
        return it;
    }

    /// 第一个「块末 ts ≥ ts」的块下标（都不满足返回 n_blocks）：先按页顺序找页，页内二分
    fn firstBlockWithMaxAtLeast(self: *const Table, ts: i64) usize {
        var base: usize = 0;
        for (self.chunks.items) |c| {
            if (c.len == 0) continue;
            if (c.refs[c.len - 1].max_ts < ts) {
                base += c.len;
                continue;
            }
            var lo: usize = 0;
            var hi: usize = c.len;
            while (lo < hi) {
                const mid = lo + (hi - lo) / 2;
                if (c.refs[mid].max_ts < ts) lo = mid + 1 else hi = mid;
            }
            return base + lo;
        }
        return self.n_blocks;
    }

    /// 在第 `at` 块位置插入一项（页满了先把该页对半拆开再插）
    fn insertRefAt(self: *Table, gpa: std.mem.Allocator, at: usize, ref: BlockRef) !void {
        if (self.n_blocks == 0 or at >= self.n_blocks) {
            // 追加到尾部
            if (self.chunks.items.len == 0 or self.chunks.items[self.chunks.items.len - 1].len == chunk_cap) {
                const c = try gpa.create(BlockChunk);
                c.* = .{};
                errdefer gpa.destroy(c);
                try self.chunks.append(gpa, c);
            }
            const lastc = self.chunks.items[self.chunks.items.len - 1];
            lastc.refs[lastc.len] = ref;
            lastc.len += 1;
            self.n_blocks += 1;
            return;
        }
        // 定位到页
        var base: usize = 0;
        var ci: usize = 0;
        while (ci < self.chunks.items.len) : (ci += 1) {
            const c = self.chunks.items[ci];
            if (at < base + c.len) break;
            base += c.len;
        }
        if (ci >= self.chunks.items.len) {
            // 不该发生（at < n_blocks）；兜底按尾部追加
            return self.insertRefAt(gpa, self.n_blocks, ref);
        }
        var off = at - base;
        var tc = self.chunks.items[ci];
        if (tc.len == chunk_cap) {
            // 页满：对半拆出新页插到后面
            const nc = try gpa.create(BlockChunk);
            nc.* = .{};
            const half = chunk_cap / 2;
            @memcpy(nc.refs[0 .. chunk_cap - half], tc.refs[half..chunk_cap]);
            nc.len = chunk_cap - half;
            tc.len = half;
            errdefer gpa.destroy(nc);
            try self.chunks.insert(gpa, ci + 1, nc);
            if (off >= half) {
                tc = nc;
                off -= half;
            }
        }
        var k: usize = tc.len;
        while (k > off) : (k -= 1) tc.refs[k] = tc.refs[k - 1];
        tc.refs[off] = ref;
        tc.len += 1;
        self.n_blocks += 1;
    }

    /// 批量追加（前置条件：points 按 ts 非降序，且 points[0].ts >= 表内现有最大 ts）
    /// 顺序写入主路径：整段 memcpy 进块，不逐点走插入逻辑
    fn appendAscending(self: *Table, gpa: std.mem.Allocator, points: []const Point) !void {
        var i: usize = 0;
        while (i < points.len) {
            if (self.n_blocks == 0) {
                try self.insertEmptyBlockAt(gpa, 0, points[i].ts);
            }
            const n = self.n_blocks;
            const last = self.blockAt(n - 1);
            const room = block_cap - last.len;
            if (room == 0) {
                try self.insertEmptyBlockAt(gpa, n, points[i].ts);
                continue;
            }
            const take = @min(room, points.len - i);
            @memcpy(last.pts[last.len..][0..take], points[i..][0..take]);
            last.len += take;
            self.refAt(n - 1).max_ts = last.lastTs();
            self.row_count += take;
            i += take;
        }
    }

    /// 批量插入（points 按 ts 非降序，但位置在表的**中间**——多连接写同一张表时很常见）：
    /// 按块整段搬：每块一次二分 + 一次 memmove + 一次 memcpy，不再逐点 insertPoint
    fn insertAscendingMid(self: *Table, gpa: std.mem.Allocator, points: []const Point) !void {
        var i: usize = 0;
        while (i < points.len) {
            const n = self.n_blocks;
            if (n == 0) {
                try self.insertEmptyBlockAt(gpa, 0, points[i].ts);
                continue;
            }
            var bi = self.firstBlockWithMaxAtLeast(points[i].ts);
            if (bi >= n) bi = n - 1;
            const b = self.blockAt(bi);
            if (b.len == block_cap) {
                try self.splitBlock(gpa, bi);
                continue;
            }
            const limit: i64 = if (bi + 1 < n) self.blockAt(bi + 1).pts[0].ts else std.math.maxInt(i64);
            const pos = upperBound(b.slice(), points[i].ts);
            var take: usize = 0;
            while (i + take < points.len and b.len + take < block_cap and points[i + take].ts <= limit) : (take += 1) {}
            if (take == 0) {
                // 不该出现（ts ≤ 本块 max ≤ 下一块首 ts 且本块未满）；兜底：退回逐点不丢数据
                for (points[i..]) |p| try self.insertPoint(gpa, p);
                return;
            }
            const tail = b.len - pos;
            if (tail > 0) std.mem.copyBackwards(Point, b.pts[pos + take ..][0..tail], b.pts[pos..][0..tail]);
            @memcpy(b.pts[pos..][0..take], points[i..][0..take]);
            b.len += take;
            self.refAt(bi).max_ts = b.lastTs();
            self.row_count += take;
            i += take;
        }
    }

    fn newBlock(gpa: std.mem.Allocator) !*Block {
        const b = try gpa.create(Block);
        b.* = .{};
        return b;
    }

    /// 在 `at` 位插入一个空块（带最末 ts 占位）
    fn insertEmptyBlockAt(self: *Table, gpa: std.mem.Allocator, at: usize, max_ts: i64) !void {
        const b = try newBlock(gpa);
        errdefer gpa.destroy(b);
        try self.insertRefAt(gpa, at, .{ .b = b, .max_ts = max_ts });
    }

    /// 把满块从中间拆成两块（后半段搬到新块）
    fn splitBlock(self: *Table, gpa: std.mem.Allocator, bi: usize) !void {
        const b = self.blockAt(bi);
        const mid = b.len / 2;
        const upper = b.len - mid;
        const nb = try newBlock(gpa);
        errdefer gpa.destroy(nb);
        @memcpy(nb.pts[0..upper], b.pts[mid..b.len]);
        nb.len = upper;
        b.len = mid;
        try self.insertRefAt(gpa, bi + 1, .{ .b = nb, .max_ts = nb.lastTs() });
        self.refAt(bi).max_ts = b.lastTs();
    }

    fn insertPoint(self: *Table, gpa: std.mem.Allocator, p: Point) !void {
        while (true) {
            const n = self.n_blocks;
            if (n == 0) {
                try self.insertEmptyBlockAt(gpa, 0, p.ts);
                const b0 = self.blockAt(0);
                b0.pts[0] = p;
                b0.len = 1;
                self.row_count += 1;
                return;
            }
            const last = self.blockAt(n - 1);
            if (p.ts >= last.lastTs()) {
                // 顺序写入（最常见）：直接尾插，不二分
                if (last.len == block_cap) {
                    try self.splitBlock(gpa, n - 1);
                    continue;
                }
                last.pts[last.len] = p;
                last.len += 1;
                self.refAt(n - 1).max_ts = p.ts;
                self.row_count += 1;
                return;
            }
            var bi = self.firstBlockWithMaxAtLeast(p.ts);
            if (bi >= n) bi = n - 1;
            const b = self.blockAt(bi);
            if (b.len == block_cap) {
                try self.splitBlock(gpa, bi);
                continue;
            }
            const pos = upperBound(b.slice(), p.ts);
            var k: usize = b.len;
            while (k > pos) : (k -= 1) b.pts[k] = b.pts[k - 1];
            b.pts[pos] = p;
            b.len += 1;
            if (pos == b.len - 1) self.refAt(bi).max_ts = p.ts;
            self.row_count += 1;
            return;
        }
    }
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
    /// 批量写入的复用缓冲（避免每批 malloc 800KB）
    scratch: std.ArrayList(Point) = .empty,
    /// 诊断：批量 apply 的解码 / 插入耗时（ns，累计）与批次数
    prof_decode_ns: u64 = 0,
    prof_insert_ns: u64 = 0,
    prof_batches: u64 = 0,
    prof_rows: u64 = 0,
    prof_tail: u64 = 0,
    prof_mid: u64 = 0,

    pub fn init(gpa: std.mem.Allocator) Engine {
        return .{ .gpa = gpa };
    }

    pub fn deinit(self: *Engine) void {
        if (self.prof_batches > 0) {
            const nb = self.prof_batches;
            std.debug.print("[prof engine] 批量 apply n={d} 行={d} 平均us: 解码={d} 插入={d} | 尾插={d} 中间插={d}\n", .{
                nb,
                self.prof_rows,
                self.prof_decode_ns / nb / 1000,
                self.prof_insert_ns / nb / 1000,
                self.prof_tail,
                self.prof_mid,
            });
        }
        for (self.order.items) |t| {
            t.deinitTable(self.gpa);
            self.gpa.destroy(t);
        }
        self.order.deinit(self.gpa);
        self.tables.deinit(self.gpa);
        self.scratch.deinit(self.gpa);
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
                try t.insertPoint(self.gpa, .{ .ts = ts, .value = value });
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
                const te0 = nowNsEngine();
                const t = try self.findOrCreateTable(name);
                // 先整体校验再写入，避免半批成功；顺便解成 Point 放进复用缓冲
                try self.scratch.ensureTotalCapacity(self.gpa, count);
                self.scratch.clearRetainingCapacity();
                var ascending = true;
                var prev: i64 = 0;
                var i: u32 = 0;
                while (i < count) : (i += 1) {
                    const ts = std.mem.readInt(i64, data[cur + i * 16 ..][0..8], .little);
                    const value: f64 = @bitCast(std.mem.readInt(u64, data[cur + i * 16 + 8 ..][0..8], .little));
                    if (!std.math.isFinite(value)) return error.BadValue;
                    if (i > 0 and ts < prev) ascending = false;
                    prev = ts;
                    self.scratch.appendAssumeCapacity(.{ .ts = ts, .value = value });
                }
                const pts = self.scratch.items;
                const te1 = nowNsEngine();
                // 顺序写入主路径（整批接在表尾且本身升序）：块内 memcpy，不逐点二分
                const at_tail = if (t.maxTs()) |m| pts[0].ts >= m else true;
                if (ascending) {
                    // 整批接在表尾：块内直接 memcpy
                    if (at_tail) try t.appendAscending(self.gpa, pts) else try t.insertAscendingMid(self.gpa, pts);
                } else {
                    for (pts) |p| try t.insertPoint(self.gpa, p);
                }
                const te2 = nowNsEngine();
                self.prof_decode_ns += te1 - te0;
                self.prof_insert_ns += te2 - te1;
                self.prof_batches += 1;
                self.prof_rows += count;
                if (ascending and at_tail) self.prof_tail += 1 else self.prof_mid += 1;
            },
            else => return error.BadCommand,
        }
    }

    /// 时间区间 [since, until] 的聚合；表不存在返回 null
    pub fn aggregate(self: *const Engine, table: []const u8, since: i64, until: i64) ?Aggregate {
        const t = self.tables.get(table) orelse return null;
        if (t.n_blocks == 0) return .{ .count = 0 };
        const start_bi = t.firstBlockWithMaxAtLeast(since);
        var agg: Aggregate = .{ .count = 0 };
        var it = t.iterFrom(start_bi);
        while (it.next()) |b| {
            if (b.len == 0) continue;
            if (b.firstTs() > until) break;
            const rows = b.slice();
            const s = lowerBound(rows, since);
            const e = upperBound(rows, until);
            if (s >= e) continue;
            if (agg.count == 0) {
                agg.min = rows[s].value;
                agg.max = rows[s].value;
                agg.first_ts = rows[s].ts;
            }
            for (rows[s..e]) |p| {
                if (p.value < agg.min) agg.min = p.value;
                if (p.value > agg.max) agg.max = p.value;
                agg.sum += p.value;
            }
            agg.count += e - s;
            agg.last_ts = rows[e - 1].ts;
        }
        if (agg.count > 0) agg.avg = agg.sum / @as(f64, @floatFromInt(agg.count));
        return agg;
    }

    /// 快照序列化：每块编一条 insert_batch 命令（前面带 u32 长度），恢复时喂回 applyCommand 即可
    pub fn writeSnapshot(self: *const Engine, gpa: std.mem.Allocator, out: *std.ArrayList(u8)) !void {
        for (self.order.items) |t| {
            var it = t.iterFrom(0);
            while (it.next()) |b| {
                if (b.len == 0) continue;
                const cmd_len: usize = 1 + 2 + t.name.len + 4 + b.len * 16;
                var b4: [4]u8 = undefined;
                std.mem.writeInt(u32, &b4, @intCast(cmd_len), .little);
                try out.appendSlice(gpa, &b4);
                try out.append(gpa, op_insert_batch);
                var b2: [2]u8 = undefined;
                std.mem.writeInt(u16, &b2, @intCast(t.name.len), .little);
                try out.appendSlice(gpa, &b2);
                try out.appendSlice(gpa, t.name);
                std.mem.writeInt(u32, &b4, @intCast(b.len), .little);
                try out.appendSlice(gpa, &b4);
                for (b.pts[0..b.len]) |p| {
                    var t8: [8]u8 = undefined;
                    std.mem.writeInt(i64, &t8, p.ts, .little);
                    try out.appendSlice(gpa, &t8);
                    std.mem.writeInt(u64, &t8, @bitCast(p.value), .little);
                    try out.appendSlice(gpa, &t8);
                }
            }
        }
    }

    /// 把 [since, until] 内最多 limit 行按 ts 升序追加到 out；表不存在返回 null
    pub fn appendRange(
        self: *const Engine,
        table: []const u8,
        since: i64,
        until: i64,
        limit: usize,
        out: *std.ArrayList(Point),
    ) !?usize {
        const t = self.tables.get(table) orelse return null;
        if (limit == 0 or t.n_blocks == 0) return 0;
        const start_bi = t.firstBlockWithMaxAtLeast(since);
        var added: usize = 0;
        var it = t.iterFrom(start_bi);
        while (it.next()) |b| {
            if (b.len == 0) continue;
            if (b.firstTs() > until) break;
            const rows = b.slice();
            const s = lowerBound(rows, since);
            const e = upperBound(rows, until);
            if (s >= e) continue;
            const take = @min(e - s, limit - added);
            try out.appendSlice(self.gpa, rows[s .. s + take]);
            added += take;
            if (added >= limit) break;
        }
        return added;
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

    var got: std.ArrayList(Point) = .empty;
    defer got.deinit(gpa);
    _ = (try eng.appendRange("sensor_1", 0, 1000, 100, &got)).?;
    try std.testing.expectEqual(@as(usize, 3), got.items.len);
    try std.testing.expectEqual(@as(i64, 100), got.items[0].ts);
    try std.testing.expectEqual(@as(i64, 200), got.items[1].ts);
    try std.testing.expectEqual(@as(i64, 300), got.items[2].ts);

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
    got.clearRetainingCapacity();
    _ = (try eng.appendRange("sensor_1", 0, 1000, 100, &got)).?;
    try std.testing.expectEqual(@as(usize, 5), got.items.len);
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

test "引擎：分块存储——乱序写入跨块仍全局有序、区间查询正确" {
    const gpa = std.testing.allocator;
    var eng = Engine.init(gpa);
    defer eng.deinit();

    // 5000 个随机顺序的 ts（不重复）：超过 block_cap=512，必然反复触发拆块
    const n: usize = 5000;
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);
    var pts: std.ArrayList(Point) = .empty;
    defer pts.deinit(gpa);

    var i: usize = 0;
    while (i < n) : (i += 1) {
        const ts: i64 = @intCast((i * 7919) % n);
        try pts.append(gpa, .{ .ts = ts, .value = @floatFromInt(ts) });
    }
    try encodeInsertBatch(gpa, &buf, "chunked", pts.items);
    try eng.applyCommand(buf.items);

    const t = eng.getTable("chunked").?;
    try std.testing.expectEqual(n, t.rowCount());

    // 块不变量：块内升序、块间 ts 区间不重叠、block_max_ts 与块末 ts 一致
    {
        var it = t.iterFrom(0);
        var bi: usize = 0;
        while (it.next()) |b| : (bi += 1) {
            try std.testing.expect(b.len > 0 and b.len <= block_cap);
            var k: usize = 1;
            while (k < b.len) : (k += 1) try std.testing.expect(b.pts[k - 1].ts <= b.pts[k].ts);
            if (bi > 0) try std.testing.expect(t.blockAt(bi - 1).lastTs() <= b.firstTs());
            try std.testing.expectEqual(b.lastTs(), t.refAt(bi).max_ts);
        }
        try std.testing.expectEqual(t.n_blocks, bi);
    }

    // 全量区间取行：应该是 0..n-1 严格升序
    var got: std.ArrayList(Point) = .empty;
    defer got.deinit(gpa);
    _ = (try eng.appendRange("chunked", 0, n - 1, n, &got)).?;
    try std.testing.expectEqual(n, got.items.len);
    i = 0;
    while (i < n) : (i += 1) try std.testing.expectEqual(@as(i64, @intCast(i)), got.items[i].ts);

    // 小区间 + limit
    got.clearRetainingCapacity();
    _ = (try eng.appendRange("chunked", 1000, 1999, 100, &got)).?;
    try std.testing.expectEqual(@as(usize, 100), got.items.len);
    try std.testing.expectEqual(@as(i64, 1000), got.items[0].ts);
    try std.testing.expectEqual(@as(i64, 1099), got.items[99].ts);

    // 聚合：[1000, 1999] 共 1000 个点，value == ts
    const agg = eng.aggregate("chunked", 1000, 1999).?;
    try std.testing.expectEqual(@as(usize, 1000), agg.count);
    try std.testing.expectEqual(@as(f64, 1000.0), agg.min);
    try std.testing.expectEqual(@as(f64, 1999.0), agg.max);
    try std.testing.expectEqual(@as(f64, 1499.5), agg.avg);
    try std.testing.expectEqual(@as(i64, 1000), agg.first_ts);
    try std.testing.expectEqual(@as(i64, 1999), agg.last_ts);

    // 区间之外：空集
    const none = eng.aggregate("chunked", 9000, 9999).?;
    try std.testing.expectEqual(@as(usize, 0), none.count);
}

test "引擎：升序批次落在表中间（多连接写同表）——整块批量插入仍全局有序" {
    const gpa = std.testing.allocator;
    var eng = Engine.init(gpa);
    defer eng.deinit();
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);
    var pts: std.ArrayList(Point) = .empty;
    defer pts.deinit(gpa);

    // 16 批×1000 点（> block_cap=512，必然拆块），ts = 批号*1000 + 行号；
    // 批的落地顺序打乱 → 除第一批外都不在表尾（at_tail=false）→ 走 insertAscendingMid
    const order = [_]usize{ 8, 4, 12, 0, 10, 6, 14, 2, 15, 7, 11, 3, 13, 5, 9, 1 };
    for (order) |b| {
        pts.clearRetainingCapacity();
        var j: usize = 0;
        while (j < 1000) : (j += 1) {
            const ts: i64 = @intCast(b * 1000 + j);
            try pts.append(gpa, .{ .ts = ts, .value = @floatFromInt(ts) });
        }
        buf.clearRetainingCapacity();
        try encodeInsertBatch(gpa, &buf, "mid", pts.items);
        try eng.applyCommand(buf.items);
    }

    const t = eng.getTable("mid").?;
    try std.testing.expectEqual(@as(usize, 16_000), t.rowCount());

    // 块不变量：块内升序、块间不重叠、block_max_ts 与块末 ts 一致
    {
        var it = t.iterFrom(0);
        var bi: usize = 0;
        while (it.next()) |blk| : (bi += 1) {
            try std.testing.expect(blk.len > 0 and blk.len <= block_cap);
            var k: usize = 1;
            while (k < blk.len) : (k += 1) try std.testing.expect(blk.pts[k - 1].ts <= blk.pts[k].ts);
            if (bi > 0) try std.testing.expect(t.blockAt(bi - 1).lastTs() <= blk.firstTs());
            try std.testing.expectEqual(blk.lastTs(), t.refAt(bi).max_ts);
        }
        try std.testing.expectEqual(t.n_blocks, bi);
    }

    // 全量取出：必须是 0..15999 严格升序（不丢不重）
    var got: std.ArrayList(Point) = .empty;
    defer got.deinit(gpa);
    _ = (try eng.appendRange("mid", 0, 15_999, 20_000, &got)).?;
    try std.testing.expectEqual(@as(usize, 16_000), got.items.len);
    var i: usize = 0;
    while (i < 16_000) : (i += 1) try std.testing.expectEqual(@as(i64, @intCast(i)), got.items[i].ts);
}

test "引擎：快照序列化与回放（writeSnapshot → applyCommand 重建同一张表）" {
    const gpa = std.testing.allocator;
    var eng = Engine.init(gpa);
    defer eng.deinit();
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);

    const pts = [_]Point{
        .{ .ts = 1, .value = 1.0 },
        .{ .ts = 2, .value = 2.0 },
        .{ .ts = 3, .value = 3.0 },
    };
    try encodeInsertBatch(gpa, &buf, "t_snap", &pts);
    try eng.applyCommand(buf.items);

    var snap: std.ArrayList(u8) = .empty;
    defer snap.deinit(gpa);
    try eng.writeSnapshot(gpa, &snap);

    var eng2 = Engine.init(gpa);
    defer eng2.deinit();
    var pos: usize = 0;
    while (pos + 4 <= snap.items.len) {
        const clen = std.mem.readInt(u32, snap.items[pos..][0..4], .little);
        pos += 4;
        try eng2.applyCommand(snap.items[pos .. pos + clen]);
        pos += clen;
    }
    try std.testing.expectEqual(@as(usize, 3), eng2.getTable("t_snap").?.rowCount());
    const agg = eng2.aggregate("t_snap", 1, 3).?;
    try std.testing.expectEqual(@as(usize, 3), agg.count);
    try std.testing.expectEqual(@as(f64, 6.0), agg.sum);
}
