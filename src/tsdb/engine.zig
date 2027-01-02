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
const builtin = @import("builtin");
const log = @import("../log_tag.zig");
const zzig = @import("zzig");

/// 8KB 块（`Block`）的分配器 + 后台预缺页线程。
/// 实测（§27 微基准 `artifacts/mb_apply2.zig`）：同一份 5 万点批次的 apply，
/// 新页（要缺页）897µs vs 热内存 415µs —— 每批 98 个 8KB 块都在「内核给零页 + 缺页」。
/// 这里把块从 2MB 的 slab 里切，并由后台线程提前把页触碰好放进 `ready` 环，
/// 让 apply 线程取到的是已经缺过页的内存。
pub const BlockArena = struct {
    /// 每 slab 多少块（256 × 8KB = 2MB）
    const slab_blocks: usize = 256;
    /// ready 环容量（块数）与目标水位
    const ready_cap: usize = 2048;
    const ready_target: usize = 768;

    parent: std.mem.Allocator,
    spin: std.atomic.Value(u32) = .init(0),
    slabs: std.ArrayList([]Block) = .empty,
    cur: []Block = &.{},
    cur_next: usize = 0,
    ready: []*Block = &.{},
    r_head: usize = 0,
    r_tail: usize = 0,
    running: std.atomic.Value(bool) = .init(false),
    thread: ?std.Thread = null,

    pub fn init(parent: std.mem.Allocator) !*BlockArena {
        const self = try parent.create(BlockArena);
        errdefer parent.destroy(self);
        self.* = .{ .parent = parent, .ready = try parent.alloc(*Block, ready_cap) };
        return self;
    }

    pub fn deinit(self: *BlockArena) void {
        self.running.store(false, .release);
        if (self.thread) |t| {
            t.join();
            self.thread = null;
        }
        for (self.slabs.items) |s| self.parent.free(s);
        self.slabs.deinit(self.parent);
        self.parent.free(self.ready);
        self.parent.destroy(self);
    }

    pub fn startPrefault(self: *BlockArena) void {
        if (self.running.swap(true, .acq_rel)) return;
        self.thread = std.Thread.spawn(.{}, prefaultMain, .{self}) catch |e| {
            self.running.store(false, .release);
            log.warn("块预缺页线程启动失败（回退为同步分配）：{s}", .{@errorName(e)});
            return;
        };
    }

    fn lock(self: *BlockArena) void {
        var spins: usize = 0;
        while (self.spin.cmpxchgWeak(0, 1, .acquire, .monotonic) != null) {
            spins += 1;
            if (spins % 128 == 0) std.Thread.yield() catch {};
            std.atomic.spinLoopHint();
        }
    }

    fn unlock(self: *BlockArena) void {
        self.spin.store(0, .release);
    }

    /// 取一个 8KB 块：优先取预缺页好的，没有就从当前 slab 切（不够就分配新 slab）
    fn allocBlock(self: *BlockArena) !*Block {
        self.lock();
        defer self.unlock();
        if (self.r_head != self.r_tail) {
            const b = self.ready[self.r_head % self.ready.len];
            self.r_head += 1;
            return b;
        }
        if (self.cur_next >= self.cur.len) {
            const slab = try self.parent.alloc(Block, slab_blocks);
            try self.slabs.append(self.parent, slab);
            self.cur = slab;
            self.cur_next = 0;
        }
        const b = &self.cur[self.cur_next];
        self.cur_next += 1;
        b.* = .{};
        return b;
    }

    fn prefaultMain(self: *BlockArena) void {
        while (self.running.load(.acquire)) {
            self.lock();
            const have = self.r_tail - self.r_head;
            self.unlock();
            if (have >= ready_target) {
                std.Thread.yield() catch {};
                continue;
            }
            const slab = self.parent.alloc(Block, slab_blocks) catch {
                std.Thread.yield() catch {};
                continue;
            };
            // 触碰整块：缺页就发生在这里（apply 线程之外）
            @memset(std.mem.sliceAsBytes(slab), 0);
            self.lock();
            self.slabs.append(self.parent, slab) catch {
                self.unlock();
                self.parent.free(slab);
                continue;
            };
            for (slab) |*b| {
                if (self.r_tail - self.r_head >= self.ready.len) break;
                self.ready[self.r_tail % self.ready.len] = b;
                self.r_tail += 1;
            }
            self.unlock();
        }
    }

    pub fn allocator(self: *BlockArena) std.mem.Allocator {
        return .{
            .ptr = self,
            .vtable = &.{
                .alloc = allocImpl,
                .resize = resizeImpl,
                .remap = remapImpl,
                .free = freeImpl,
            },
        };
    }

    fn allocImpl(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *BlockArena = @ptrCast(@alignCast(ctx));
        if (len == @sizeOf(Block) and alignment.toByteUnits() <= @alignOf(Block)) {
            const b = self.allocBlock() catch return null;
            return @ptrCast(b);
        }
        return self.parent.rawAlloc(len, alignment, ra);
    }

    fn freeImpl(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, ra: usize) void {
        const self: *BlockArena = @ptrCast(@alignCast(ctx));
        // 8KB 块整 slab 在 deinit 时释放；其它尺寸（BlockChunk 等）透传父分配器
        if (buf.len == @sizeOf(Block) and alignment.toByteUnits() <= @alignOf(Block)) return;
        self.parent.rawFree(buf, alignment, ra);
    }

    fn resizeImpl(ctx: *anyopaque, buf: []u8, alignment: std.mem.Alignment, new_len: usize, ra: usize) bool {
        const self: *BlockArena = @ptrCast(@alignCast(ctx));
        if (buf.len == @sizeOf(Block) and alignment.toByteUnits() <= @alignOf(Block)) return new_len == buf.len;
        return self.parent.rawResize(buf, alignment, new_len, ra);
    }

    fn remapImpl(ctx: *anyopaque, memory: []u8, alignment: std.mem.Alignment, new_len: usize, ra: usize) ?[*]u8 {
        const self: *BlockArena = @ptrCast(@alignCast(ctx));
        if (memory.len == @sizeOf(Block) and alignment.toByteUnits() <= @alignOf(Block)) {
            if (new_len == memory.len) return memory.ptr;
            return null;
        }
        return self.parent.rawRemap(memory, alignment, new_len, ra);
    }
};

fn nowNsEngine() u64 {
    // 只用于 apply 的统计埋点（prof_decode_ns / prof_insert_ns）—— 必须跨平台：
    // 原来只用 Windows 的 ntdll.RtlQueryPerformanceCounter，Linux 上直接编译失败（§41）。
    switch (builtin.os.tag) {
        .windows => {
            var q: i64 = 0;
            _ = std.os.windows.ntdll.RtlQueryPerformanceCounter(&q);
            var f: i64 = 0;
            _ = std.os.windows.ntdll.RtlQueryPerformanceFrequency(&f);
            const fv: i64 = if (f == 0) 10_000_000 else f;
            return @intCast(@divTrunc(@as(i128, q) * 1_000_000_000, @as(i128, fv)));
        },
        .linux => {
            var ts: std.os.linux.timespec = undefined;
            _ = std.os.linux.clock_gettime(.MONOTONIC, &ts);
            return @as(u64, @intCast(ts.sec)) * std.time.ns_per_s + @as(u64, @intCast(ts.nsec));
        },
        // 其它平台暂只影响埋点读数，不影响正确性
        else => return 0,
    }
}

pub const Point = struct {
    ts: i64,
    value: f64,
};

/// 第56轮（多列 schema）：整行（ts + 最多 4 个列值）—— `SELECT *` / 宽行查询用
pub const WideRow = struct {
    ts: i64 = 0,
    vals: [max_cols]f64 = .{ 0, 0, 0, 0 },
};

pub const op_insert: u8 = 1;
pub const op_insert_batch: u8 = 2;
/// 第43轮：等步长时间戳的批量写入（载荷压缩）。
/// 布局：`[3][u16 nl][name][u32 count][i64 ts0][i64 step][f64 × count]`
/// 时间戳不存，解码时 `ts = ts0 + i*step` → **16B/点 → 8B/点（减半）**。
/// 只对「时间戳严格等步长」的批生效（否则回到 op_insert_batch）。
pub const op_insert_batch_step: u8 = 3;
/// 第44轮：等步长 + **值列压缩**（在 op3 的基础上再压值列）。
/// 布局：`[4][u16 nl][name][u32 count][i64 ts0][i64 step][u8 venc][payload…]`
/// venc = `venc_xor`（与前值按位 XOR 后 varint）或 `venc_int_delta`（精确整数 delta varint）。
pub const op_insert_batch_packed: u8 = 4;

/// op_insert_batch_packed 的值列编码
pub const venc_raw: u8 = 0; // f64 × count（8B/点，等价 op3）
pub const venc_xor: u8 = 1; // 与前一个值按位 XOR → varint（平滑浮点：1–3B/点）
pub const venc_int_delta: u8 = 2; // 精确整数 → zigzag varint 差值（计数器类：≈1B/点）

/// 第45轮：TTL / 保留期 —— 删除表内 `ts < cutoff` 的点。
/// 布局：`[5][u16 nl][name][i64 cutoff]`（幂等；经 Raft 复制，各副本状态一致）。
pub const op_drop_before: u8 = 5;
/// 第45轮：删表。布局：`[6][u16 nl][name]`（表不存在时为空操作）。
pub const op_drop_table: u8 = 6;
/// 第52轮（快照里的段清单）：快照不再把段内容拷进去，只登记「哪些段文件属于这份快照」。
/// 布局：`[7][u16 nl][table][u8 fl][file][i64 min_ts][i64 max_ts][u64 points]`。
/// 只在快照里出现（不进 Raft 日志/WAL）：段只是内存的存放方式，逻辑数据不变。
pub const op_register_segment: u8 = 7;
/// 第56轮（多列 schema）：列主序的整批写入（只在 ncols ≥ 2 时使用；单列表仍走 op1/op2/op3/op4）。
/// 布局：`[8][u16 nl][name][u8 ncols][u32 count][i64 ts × count][f64 col0 × count]…[f64 col_{n-1} × count]`
pub const op_insert_wide: u8 = 8;
/// 第56轮（多列 schema）：建表 / 声明列（幂等：列名与已有完全一致则无操作，不一致报错）。
/// 布局：`[9][u16 nl][name][u8 ncols][ (u16 len)(名字) × ncols ]`
pub const op_create_table: u8 = 9;

/// 第56轮（多列 schema）：一张表最多 4 个数值列（列 0 就是原来的 `value`／`v`）。
/// 为什么是 4：多余列的值按块定长存档（`ExtraCols`），内存可预测；
/// 且单列表的块仍是 ts+value 交织 16B/点，热路径一个字节不改。
pub const max_cols: usize = 4;
/// 列名最大长度（定长存档，不单独分配，避免表销毁时的生命周期问题）
pub const max_col_name: usize = 32;
/// 第57轮（超级表 / tag）：最多 4 个 tag 列（字符串，定长 32 字节存档）
pub const max_tags: usize = 4;
pub const max_tag_len: usize = 32;
/// 第57轮（超级表）：建超级表 `[10][u16 nl][stable][u8 ncols][(u16 len)(列名)…][u8 ntags][(u16 len)(tag名)…]`
pub const op_create_stable: u8 = 10;
/// 第57轮（超级表）：按 tag 值写入子表（不存在则建）——
/// `[11][u16 nl][stable][u8 ntags][(u16 len)(tag值)…][u8 ncols][u32 count][i64 ts × count][f64 col0… × count]`
pub const op_insert_child: u8 = 11;
/// 第57轮（超级表，只在快照里）：登记一个子表与其 tag 值 ——
/// `[12][u16 nl][stable][u8 ntags][(u16 len)(tag值)…]`（子表名由 stable+tag 确定性推出，不必写）
pub const op_child_tags: u8 = 12;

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

// ------------------------- 值列压缩辅助（第44轮） -------------------------

fn varintSize(u: u64) usize {
    var n: usize = 1;
    var x: u64 = u >> 7;
    while (x != 0) : (x >>= 7) n += 1;
    return n;
}

fn writeVarint(buf: []u8, pos: *usize, value: u64) void {
    var x = value;
    while (true) {
        const b: u8 = @intCast(x & 0x7f);
        x >>= 7;
        if (x == 0) {
            buf[pos.*] = b;
            pos.* += 1;
            return;
        }
        buf[pos.*] = b | 0x80;
        pos.* += 1;
    }
}

fn readVarint(data: []const u8, pos: *usize) !u64 {
    var r: u64 = 0;
    var shift: u32 = 0;
    while (true) {
        if (pos.* >= data.len) return error.BadCommand;
        const b = data[pos.*];
        pos.* += 1;
        if (shift > 63) return error.BadCommand;
        if (shift == 63 and (b & 0x7e) != 0) return error.BadCommand;
        r |= @as(u64, b & 0x7f) << @intCast(shift);
        if (b & 0x80 == 0) return r;
        shift += 7;
    }
}

fn zigzagEncode(v: i64) u64 {
    const u: u64 = @bitCast(v);
    return (u << 1) ^ @as(u64, @bitCast(v >> 63));
}

fn zigzagDecode(u: u64) i64 {
    const s: u64 = 0 -% (u & 1);
    return @bitCast((u >> 1) ^ s);
}

/// 值能无损还原成 i64（整数值且 |v| ≤ 2^53）时返回它，否则 null
fn f64ExactInt(v: f64) ?i64 {
    if (!std.math.isFinite(v)) return null;
    if (@trunc(v) != v) return null;
    if (!(v >= -9.007199254740992e15 and v <= 9.007199254740992e15)) return null;
    return @intFromFloat(v);
}

/// 估算值列用某种编码要多少字节（pts = op_insert_batch 的交织区）；null = 该编码不可用
fn valueEncSize(pts: []const u8, count: u32, enc: u8) ?usize {
    var total: usize = 0;
    var i: u32 = 0;
    if (enc == venc_int_delta) {
        var prev: i64 = 0;
        while (i < count) : (i += 1) {
            const v: f64 = @bitCast(std.mem.readInt(u64, pts[@as(usize, i) * 16 + 8 ..][0..8], .little));
            const iv = f64ExactInt(v) orelse return null;
            const d = std.math.sub(i64, iv, prev) catch return null;
            total += varintSize(zigzagEncode(d));
            prev = iv;
        }
        return total;
    }
    var prev_bits: u64 = 0;
    while (i < count) : (i += 1) {
        const bits = std.mem.readInt(u64, pts[@as(usize, i) * 16 + 8 ..][0..8], .little);
        const v: f64 = @bitCast(bits);
        if (!std.math.isFinite(v)) return null;
        total += varintSize(bits ^ prev_bits);
        prev_bits = bits;
    }
    return total;
}

fn writeValueColumn(out: []u8, pos: *usize, pts: []const u8, count: u32, enc: u8) void {
    var i: u32 = 0;
    if (enc == venc_int_delta) {
        var prev: i64 = 0;
        while (i < count) : (i += 1) {
            const v: f64 = @bitCast(std.mem.readInt(u64, pts[@as(usize, i) * 16 + 8 ..][0..8], .little));
            const iv = f64ExactInt(v).?;
            writeVarint(out, pos, zigzagEncode(iv - prev));
            prev = iv;
        }
        return;
    }
    var prev_bits: u64 = 0;
    while (i < count) : (i += 1) {
        const bits = std.mem.readInt(u64, pts[@as(usize, i) * 16 + 8 ..][0..8], .little);
        writeVarint(out, pos, bits ^ prev_bits);
        prev_bits = bits;
    }
}

/// 第45轮：编码一条 TTL 删除命令（删掉 ts < cutoff 的点）
pub fn encodeDropBefore(gpa: std.mem.Allocator, out: *std.ArrayList(u8), table: []const u8, cutoff: i64) !void {
    if (table.len == 0 or table.len > max_table_name) return error.BadTableName;
    try out.append(gpa, op_drop_before);
    try appendU16(out, gpa, @intCast(table.len));
    try out.appendSlice(gpa, table);
    try appendI64(out, gpa, cutoff);
}

/// 第45轮：编码一条删表命令
pub fn encodeDropTable(gpa: std.mem.Allocator, out: *std.ArrayList(u8), table: []const u8) !void {
    if (table.len == 0 or table.len > max_table_name) return error.BadTableName;
    try out.append(gpa, op_drop_table);
    try appendU16(out, gpa, @intCast(table.len));
    try out.appendSlice(gpa, table);
}

/// 第52轮：编码一条「登记段」命令（只写进快照，不进 Raft 日志）。
/// `file_name` 只能是纯文件名（不带路径分隔符）；apply 时会再校验一次。
pub fn encodeRegisterSegment(
    gpa: std.mem.Allocator,
    out: *std.ArrayList(u8),
    table: []const u8,
    file_name: []const u8,
    min_ts: i64,
    max_ts: i64,
    points: usize,
) !void {
    if (table.len == 0 or table.len > max_table_name) return error.BadTableName;
    if (file_name.len == 0 or file_name.len > 255) return error.BadFileName;
    if (min_ts > max_ts) return error.BadRange;
    try out.append(gpa, op_register_segment);
    try appendU16(out, gpa, @intCast(table.len));
    try out.appendSlice(gpa, table);
    try out.append(gpa, @intCast(file_name.len));
    try out.appendSlice(gpa, file_name);
    try appendI64(out, gpa, min_ts);
    try appendI64(out, gpa, max_ts);
    var b8: [8]u8 = undefined;
    std.mem.writeInt(u64, &b8, @intCast(points), .little);
    try out.appendSlice(gpa, &b8);
}

/// 第56轮（多列 schema）：编码一条建表命令（声明列名；列 0 是原来的 value 列）
pub fn encodeCreateTable(
    gpa: std.mem.Allocator,
    out: *std.ArrayList(u8),
    table: []const u8,
    cols: []const []const u8,
) !void {
    if (table.len == 0 or table.len > max_table_name) return error.BadTableName;
    if (cols.len == 0 or cols.len > max_cols) return error.BadSchema;
    for (cols) |c| {
        if (c.len == 0 or c.len > max_col_name) return error.BadSchema;
    }
    try out.append(gpa, op_create_table);
    try appendU16(out, gpa, @intCast(table.len));
    try out.appendSlice(gpa, table);
    try out.append(gpa, @intCast(cols.len));
    for (cols) |c| {
        try appendU16(out, gpa, @intCast(c.len));
        try out.appendSlice(gpa, c);
    }
}

/// 第56轮（多列 schema）：编码一条「列主序」的整批写入。
/// `points` 提供 ts + 第 0 列；`extras` 是第 1..n 列（每列与 points 等长，可为空 = 用 0 补齐）。
pub fn encodeInsertWide(
    gpa: std.mem.Allocator,
    out: *std.ArrayList(u8),
    table: []const u8,
    points: []const Point,
    extras: []const []const f64,
) !void {
    if (table.len == 0 or table.len > max_table_name) return error.BadTableName;
    if (points.len == 0 or points.len > max_batch_rows) return error.BadBatchSize;
    const ncols = 1 + extras.len;
    if (ncols == 0 or ncols > max_cols) return error.BadSchema;
    for (points) |p| {
        if (!std.math.isFinite(p.value)) return error.BadValue;
    }
    for (extras) |col| {
        if (col.len != points.len) return error.BadBatchSize;
        for (col) |v| {
            if (!std.math.isFinite(v)) return error.BadValue;
        }
    }
    try out.append(gpa, op_insert_wide);
    try appendU16(out, gpa, @intCast(table.len));
    try out.appendSlice(gpa, table);
    try appendWideTail(gpa, out, points, extras);
}

/// 第56/57轮：宽写入的公共尾段 `[u8 ncols][u32 count][i64 ts × n][f64 col0… × n]`
fn appendWideTail(gpa: std.mem.Allocator, out: *std.ArrayList(u8), points: []const Point, extras: []const []const f64) !void {
    const ncols = 1 + extras.len;
    try out.append(gpa, @intCast(ncols));
    try appendU32(out, gpa, @intCast(points.len));
    for (points) |p| try appendI64(out, gpa, p.ts);
    for (points) |p| try appendF64(out, gpa, p.value);
    for (extras) |col| {
        for (col) |v| try appendF64(out, gpa, v);
    }
}

/// 第57轮（超级表）：建超级表命令
pub fn encodeCreateStable(
    gpa: std.mem.Allocator,
    out: *std.ArrayList(u8),
    name: []const u8,
    cols: []const []const u8,
    tags: []const []const u8,
) !void {
    if (name.len == 0 or name.len > max_table_name) return error.BadTableName;
    if (cols.len == 0 or cols.len > max_cols) return error.BadSchema;
    if (tags.len > max_tags) return error.BadSchema;
    for (cols) |c| {
        if (c.len == 0 or c.len > max_col_name) return error.BadSchema;
    }
    for (tags) |g| {
        if (g.len == 0 or g.len > max_tag_len) return error.BadSchema;
    }
    try out.append(gpa, op_create_stable);
    try appendU16(out, gpa, @intCast(name.len));
    try out.appendSlice(gpa, name);
    try out.append(gpa, @intCast(cols.len));
    for (cols) |c| {
        try appendU16(out, gpa, @intCast(c.len));
        try out.appendSlice(gpa, c);
    }
    try out.append(gpa, @intCast(tags.len));
    for (tags) |g| {
        try appendU16(out, gpa, @intCast(g.len));
        try out.appendSlice(gpa, g);
    }
}

/// 第57轮（超级表）：按 tag 值写入子表（子表不存在就建）
pub fn encodeInsertChild(
    gpa: std.mem.Allocator,
    out: *std.ArrayList(u8),
    stable: []const u8,
    tag_values: []const []const u8,
    points: []const Point,
    extras: []const []const f64,
) !void {
    if (stable.len == 0 or stable.len > max_table_name) return error.BadTableName;
    if (points.len == 0 or points.len > max_batch_rows) return error.BadBatchSize;
    if (tag_values.len > max_tags) return error.BadTagCount;
    const ncols = 1 + extras.len;
    if (ncols == 0 or ncols > max_cols) return error.BadSchema;
    for (tag_values) |v| {
        if (v.len > max_tag_len) return error.BadTagValue;
    }
    for (points) |p| {
        if (!std.math.isFinite(p.value)) return error.BadValue;
    }
    for (extras) |col| {
        if (col.len != points.len) return error.BadBatchSize;
        for (col) |v| {
            if (!std.math.isFinite(v)) return error.BadValue;
        }
    }
    try out.append(gpa, op_insert_child);
    try appendU16(out, gpa, @intCast(stable.len));
    try out.appendSlice(gpa, stable);
    try out.append(gpa, @intCast(tag_values.len));
    for (tag_values) |v| {
        try appendU16(out, gpa, @intCast(v.len));
        try out.appendSlice(gpa, v);
    }
    try appendWideTail(gpa, out, points, extras);
}

/// 第57轮（超级表，只在快照里）：登记子表的 tag 值（子表名由 stable+tag 确定性推出）
pub fn encodeChildTags(
    gpa: std.mem.Allocator,
    out: *std.ArrayList(u8),
    stable: []const u8,
    tag_values: []const []const u8,
) !void {
    if (stable.len == 0 or stable.len > max_table_name) return error.BadTableName;
    if (tag_values.len > max_tags) return error.BadTagCount;
    try out.append(gpa, op_child_tags);
    try appendU16(out, gpa, @intCast(stable.len));
    try out.appendSlice(gpa, stable);
    try out.append(gpa, @intCast(tag_values.len));
    for (tag_values) |v| {
        try appendU16(out, gpa, @intCast(v.len));
        try out.appendSlice(gpa, v);
    }
}

/// 第43/44轮 · 载荷压缩：把一条 `op_insert_batch` 命令压成紧凑帧。
/// 成功返回 true（`out` 里是新命令）；false = 不等步长 / 格式不符（`out` 不变，调用方用原命令）。
/// 时间戳等步长 → 时间戳不存；值列若可压（整数 delta / XOR varint 更省）→ `op_insert_batch_packed`，
/// 否则退回 `op_insert_batch_step`（时间戳压缩 + 值列原样 8B/点）。
pub fn compactBatchCommand(gpa: std.mem.Allocator, out: *std.ArrayList(u8), data: []const u8) !bool {
    if (data.len < 7 or data[0] != op_insert_batch) return false;
    const nl = std.mem.readInt(u16, data[1..3], .little);
    if (nl == 0 or nl > max_table_name) return false;
    const hdr = 3 + @as(usize, nl) + 4;
    if (data.len < hdr) return false;
    const count = std.mem.readInt(u32, data[3 + nl ..][0..4], .little);
    if (count < 2 or count > max_batch_rows) return false;
    if (data.len != hdr + @as(usize, count) * 16) return false;

    const pts = data[hdr..];
    const ts0 = std.mem.readInt(i64, pts[0..8], .little);
    const ts1 = std.mem.readInt(i64, pts[16..24], .little);
    const step = std.math.sub(i64, ts1, ts0) catch return false;
    // 校验等步长（顺带保证加上 step 不溢出）
    var expect: i64 = ts0;
    var i: u32 = 1;
    while (i < count) : (i += 1) {
        expect = std.math.add(i64, expect, step) catch return false;
        const t = std.mem.readInt(i64, pts[@as(usize, i) * 16 ..][0..8], .little);
        if (t != expect) return false;
    }

    // 选最省的值列编码；都比原样（8B/点）大的话退回 op3（只压时间戳）
    const raw_size = @as(usize, count) * 8;
    var enc: u8 = venc_raw;
    var enc_size: usize = raw_size;
    if (valueEncSize(pts, count, venc_int_delta)) |n| {
        if (n < enc_size) {
            enc = venc_int_delta;
            enc_size = n;
        }
    }
    if (valueEncSize(pts, count, venc_xor)) |n| {
        if (n < enc_size) {
            enc = venc_xor;
            enc_size = n;
        }
    }

    const head = 3 + @as(usize, nl) + 4 + 16;
    const total = if (enc == venc_raw) head + raw_size else head + 1 + enc_size;
    out.clearRetainingCapacity();
    try out.resize(gpa, total);
    var p: usize = 0;
    out.items[p] = if (enc == venc_raw) op_insert_batch_step else op_insert_batch_packed;
    p += 1;
    std.mem.writeInt(u16, out.items[p..][0..2], nl, .little);
    p += 2;
    @memcpy(out.items[p..][0..nl], data[3 .. 3 + @as(usize, nl)]);
    p += nl;
    std.mem.writeInt(u32, out.items[p..][0..4], count, .little);
    p += 4;
    std.mem.writeInt(i64, out.items[p..][0..8], ts0, .little);
    p += 8;
    std.mem.writeInt(i64, out.items[p..][0..8], step, .little);
    p += 8;
    if (enc == venc_raw) {
        // 值列：从交织布局 (ts,value)×count 里只抄 8B 的 value
        i = 0;
        while (i < count) : (i += 1) {
            @memcpy(out.items[p..][0..8], pts[@as(usize, i) * 16 + 8 ..][0..8]);
            p += 8;
        }
    } else {
        out.items[p] = enc;
        p += 1;
        writeValueColumn(out.items, &p, pts, count, enc);
    }
    return true;
}

// ------------------------- 表与引擎 -------------------------

/// 块容量（点）。表内按块有序存储：每块 512 点 = 8KB，块内按 ts 升序、块间 ts 区间不重叠。
/// 乱序插入只搬一个块（≤ 8KB），不再像整表 ArrayList 那样按表大小搬移
/// （实测：1 节点 4 连接写同一张表，整表搬移比每连接独立表慢 6 倍）。
pub const block_cap: usize = 512;

/// 第56轮（多列）：块内第 1..max_cols-1 列的值（列主序，定长 512 点）：3 列 × 512 × 8B = 12KB。
/// 只有多列表的块才会分配它（单列表 `Block.extra == null`）——
/// 这样单列热路径（ts+value 交织、单次 memcpy）保持原样，性能标准不降。
const ExtraCols = struct {
    v: [max_cols - 1][block_cap]f64 = undefined,
};

/// 第56轮（多列）：一次写入附带的「列 1..n」的值（每列一条切片，长度与本次 points 相同）。
/// `n` = 列 1..n 的个数（= ncols - 1）；单列表传 null 即可。
pub const ExtraSlices = struct {
    n: u8 = 0,
    v: [max_cols - 1][]const f64 = .{ &.{}, &.{}, &.{} },
};

/// 第62轮（查询性能）：一个块、一列的预聚合摘要（lazy 计算，块内容一变就失效）
pub const BlockStat = struct {
    count: usize = 0,
    min: f64 = 0,
    max: f64 = 0,
    sum: f64 = 0,
};

/// 第64轮（窗口聚合下推）：v4 段「整帧落在同一桶内」时返回的帧摘要（调用方无需解码该帧）
const FrameStat = struct {
    bs: i64,
    min_ts: i64,
    max_ts: i64,
    stat: BlockStat,
};

const Block = struct {
    len: usize = 0,
    pts: [block_cap]Point = undefined,
    /// 第56轮（多列）：列 1..n 的值；单列表恒 null
    extra: ?*ExtraCols = null,
    /// 第62轮（查询性能）：块级预聚合摘要（每列 count/sum/min/max）。
    /// 整块落在查询区间内时聚合是 O(1) —— 全表聚合从 O(点数) 降到 O(块数)（TDengine 同级能力）
    stat: [max_cols]BlockStat = @splat(.{}),
    /// 哪些列的摘要有效（bit c = 第 c 列）；块内容一变就整体清零
    stat_mask: u8 = 0,

    /// 第62轮：取第 col 列的块级摘要（没算过就现算一次并缓存）。
    /// 调用方必须已确认「整块」要用（块内所有点都在查询区间内）。
    fn blockStat(self: *Block, col: u8) BlockStat {
        const bit: u8 = @as(u8, 1) << @intCast(col);
        if (self.stat_mask & bit != 0) return self.stat[col];
        var st: BlockStat = .{ .count = self.len };
        if (self.len > 0) {
            var sum: f64 = 0;
            if (col == 0) {
                st.min = self.pts[0].value;
                st.max = st.min;
                for (self.pts[0..self.len]) |p| {
                    const v = p.value;
                    sum += v;
                    if (v < st.min) st.min = v;
                    if (v > st.max) st.max = v;
                }
            } else {
                const vs = self.extra.?.v[col - 1][0..self.len];
                st.min = vs[0];
                st.max = st.min;
                for (vs) |v| {
                    sum += v;
                    if (v < st.min) st.min = v;
                    if (v > st.max) st.max = v;
                }
            }
            st.sum = sum;
        }
        self.stat[col] = st;
        self.stat_mask |= bit;
        return st;
    }

    fn firstTs(self: *const Block) i64 {
        return self.pts[0].ts;
    }

    fn lastTs(self: *const Block) i64 {
        return self.pts[self.len - 1].ts;
    }

    fn slice(self: *const Block) []const Point {
        return self.pts[0..self.len];
    }

    /// 第56轮（多列）：块内第 i 行、第 col 列的值
    inline fn valAt(self: *const Block, col: u8, i: usize) f64 {
        if (col == 0) return self.pts[i].value;
        return self.extra.?.v[col - 1][i];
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
    /// 第56轮（多列 schema）：列数（1 = 旧单值表）
    ncols: u8 = 1,
    /// 列名是不是显式声明过（`CREATE TABLE`）；隐式建表的单列表为 false
    has_schema: bool = false,
    /// 第57轮（超级表）：子表在 `SHOW_TABLES` 里隐藏（子表名 = `<stable>#<hash>`）
    hidden: bool = false,
    /// 列名（定长存档；列 0 默认 `value`，与 SQL 里的 value 一致）
    col_names: [max_cols][max_col_name]u8 = blk: {
        var a: [max_cols][max_col_name]u8 = @splat(@splat(0));
        const d = "value";
        @memcpy(a[0][0..d.len], d);
        break :blk a;
    },
    col_lens: [max_cols]u8 = .{ 5, 0, 0, 0 },
    chunks: std.ArrayList(*BlockChunk) = .empty,
    n_blocks: usize = 0,
    row_count: usize = 0,
    /// 第49轮（SST 落盘）：已落盘出内存的段（按时间从旧到新；段内数据在磁盘文件里）
    segments: std.ArrayList(Segment) = .empty,
    /// 第50轮（自动 SST 落盘）：表内容版本号 —— 每次写入 / 删数据 / 落盘摘块都 +1。
    /// 自动落盘是「锁内 prepare → 锁外写盘 → 锁内 commit」，commit 时比对 gen：
    /// 期间表被改过就放弃这次落盘（否则会把写盘期间新写进来的点一起摘掉）。
    gen: u64 = 0,

    fn deinitTable(self: *Table, gpa: std.mem.Allocator, block_gpa: std.mem.Allocator) void {
        // ★ 块与 BlockChunk 都是 8200 字节、都由 block_gpa 分配（开预缺页池后走 arena，
        //   两者的 destroy 都是 no-op，整 slab 在 Engine.deinit → BlockArena.deinit 释放）；
        //   name 是 Engine 用 self.gpa 分配的，仍用 gpa 释放。
        for (self.chunks.items) |c| {
            for (c.refs[0..c.len]) |r| {
                if (r.b.extra) |ex| block_gpa.destroy(ex);
                block_gpa.destroy(r.b);
            }
            block_gpa.destroy(c);
        }
        self.chunks.deinit(block_gpa);
        for (self.segments.items) |sg| gpa.free(sg.path);
        self.segments.deinit(gpa);
        gpa.free(self.name);
    }

    /// 第56轮（多列）：列名（越界返空串；列 0 默认 `v`）
    pub fn colName(self: *const Table, i: usize) []const u8 {
        if (i >= self.ncols) return "";
        const n = self.col_lens[i];
        if (n == 0) return "";
        return self.col_names[i][0..n];
    }

    /// 第56轮（多列）：按列名找下标（不区分大小写）；找不到返回 null
    pub fn colIndex(self: *const Table, name: []const u8) ?u8 {
        var i: usize = 0;
        while (i < self.ncols) : (i += 1) {
            const cn = self.colName(i);
            if (cn.len == 0) continue;
            if (std.ascii.eqlIgnoreCase(cn, name)) return @intCast(i);
        }
        return null;
    }

    pub fn rowCount(self: *const Table) usize {
        return self.row_count;
    }

    /// 第49轮：段里存着多少点（内存里的点数 + 段里点数 = 表的总点数）
    pub fn segPoints(self: *const Table) usize {
        var n: usize = 0;
        for (self.segments.items) |sg| n += sg.points;
        return n;
    }

    /// 表内最大 ts（空表返回 null）；内存无块时看最后一个段
    pub fn maxTs(self: *const Table) ?i64 {
        if (self.n_blocks == 0) {
            if (self.segments.items.len == 0) return null;
            return self.segments.items[self.segments.items.len - 1].max_ts;
        }
        return self.blockAt(self.n_blocks - 1).lastTs();
    }

    /// 第46轮：表内最小 ts（空表返回 null）——自动 TTL 用来判断「是否有过期点可删」
    /// 第49轮：段里的数据比内存里旧，有段时取第一个段的 min_ts
    pub fn minTs(self: *const Table) ?i64 {
        if (self.segments.items.len > 0) return self.segments.items[0].min_ts;
        var it = self.iterFrom(0);
        while (it.next()) |b| {
            if (b.len > 0) return b.firstTs();
        }
        return null;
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
    /// 第56轮（多列）：`ex_opt` 为列 1..n 的值（与 points 等长）；单列表传 null
    fn appendAscending(self: *Table, gpa: std.mem.Allocator, points: []const Point, ex_opt: ?*const ExtraSlices) !void {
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
            if (last.extra) |lex| self.copyExtrasInto(lex, last.len, ex_opt, i, take);
            @memcpy(last.pts[last.len..][0..take], points[i..][0..take]);
            last.len += take;
            last.stat_mask = 0; // 第62轮：块内容变了 → 块级摘要失效
            self.refAt(n - 1).max_ts = last.lastTs();
            self.row_count += take;
            i += take;
        }
    }

    /// 第56轮（多列）：把列 1..n 的一段拷进块（`dst_off` 为目标行起点）。
    /// 只在 `b.extra != null`（多列表）时调用 —— 单列热路径上只有一次 null 判断。
    inline fn copyExtrasInto(self: *const Table, lex: *ExtraCols, dst_off: usize, ex_opt: ?*const ExtraSlices, src_off: usize, take: usize) void {
        const ncols: usize = self.ncols - 1;
        var ci: usize = 0;
        while (ci < ncols) : (ci += 1) {
            const dst = lex.v[ci][dst_off..][0..take];
            const src: []const f64 = if (ex_opt) |ex| (if (ci < ex.n) ex.v[ci] else &.{}) else &.{};
            if (src_off + take <= src.len) {
                @memcpy(dst, src[src_off..][0..take]);
            } else {
                @memset(dst, 0);
            }
        }
    }

    /// 批量插入（points 按 ts 非降序，但位置在表的**中间**——多连接写同一张表时很常见）：
    /// 按块整段搬：每块一次二分 + 一次 memmove + 一次 memcpy，不再逐点 insertPoint
    fn insertAscendingMid(self: *Table, gpa: std.mem.Allocator, points: []const Point, ex_opt: ?*const ExtraSlices) !void {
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
            // 第56轮修正：整段插入的右边界不只受「下一块首 ts」限制，还必须 ≤ 插入点右侧已有的那个 ts
            // （否则 15/25/35 一起插进 [0,10,20,30,40] 会变成 0,10,15,25,35,20,30 → 破坏块内有序）
            const ceil_ts: i64 = if (pos < b.len) b.pts[pos].ts else limit;
            var take: usize = 0;
            while (i + take < points.len and b.len + take < block_cap and points[i + take].ts <= ceil_ts) : (take += 1) {}
            if (take == 0) {
                // 不该出现（ts ≤ 本块 max ≤ 下一块首 ts 且本块未满）；兜底：退回逐点不丢数据
                var j: usize = i;
                while (j < points.len) : (j += 1) {
                    var one: [max_cols - 1]f64 = .{ 0, 0, 0 };
                    if (ex_opt) |ex| {
                        var ci: usize = 0;
                        while (ci < ex.n and ci < max_cols - 1) : (ci += 1) {
                            if (j < ex.v[ci].len) one[ci] = ex.v[ci][j];
                        }
                    }
                    try self.insertPoint(gpa, points[j], one);
                }
                return;
            }
            const tail = b.len - pos;
            if (tail > 0) {
                std.mem.copyBackwards(Point, b.pts[pos + take ..][0..tail], b.pts[pos..][0..tail]);
                if (b.extra) |bex| {
                    var ci: usize = 0;
                    while (ci < self.ncols - 1) : (ci += 1) {
                        std.mem.copyBackwards(f64, bex.v[ci][pos + take ..][0..tail], bex.v[ci][pos..][0..tail]);
                    }
                }
            }
            if (b.extra) |bex| self.copyExtrasInto(bex, pos, ex_opt, i, take);
            @memcpy(b.pts[pos..][0..take], points[i..][0..take]);
            b.len += take;
            b.stat_mask = 0; // 第62轮：块内容变了 → 块级摘要失效
            self.refAt(bi).max_ts = b.lastTs();
            self.row_count += take;
            i += take;
        }
    }

    fn newBlock(gpa: std.mem.Allocator, ncols: u8) !*Block {
        const b = try gpa.create(Block);
        errdefer gpa.destroy(b);
        b.* = .{};
        if (ncols > 1) {
            const ex = try gpa.create(ExtraCols);
            ex.* = .{};
            b.extra = ex;
        }
        return b;
    }

    /// 把块连同它的额外列一起释放（单列表的 extra 为 null）
    fn destroyBlock(block_gpa: std.mem.Allocator, b: *Block) void {
        if (b.extra) |ex| block_gpa.destroy(ex);
        block_gpa.destroy(b);
    }

    /// 在 `at` 位插入一个空块（带最末 ts 占位）
    fn insertEmptyBlockAt(self: *Table, gpa: std.mem.Allocator, at: usize, max_ts: i64) !void {
        const b = try newBlock(gpa, self.ncols);
        errdefer destroyBlockForErr(gpa, b);
        try self.insertRefAt(gpa, at, .{ .b = b, .max_ts = max_ts });
    }

    fn destroyBlockForErr(gpa: std.mem.Allocator, b: *Block) void {
        destroyBlock(gpa, b);
    }

    /// 把满块从中间拆成两块（后半段搬到新块）
    fn splitBlock(self: *Table, gpa: std.mem.Allocator, bi: usize) !void {
        const b = self.blockAt(bi);
        const mid = b.len / 2;
        const upper = b.len - mid;
        const nb = try newBlock(gpa, self.ncols);
        errdefer destroyBlockForErr(gpa, nb);
        @memcpy(nb.pts[0..upper], b.pts[mid..b.len]);
        if (b.extra) |bex| {
            if (nb.extra) |nex| {
                var ci: usize = 0;
                while (ci < self.ncols - 1) : (ci += 1) {
                    @memcpy(nex.v[ci][0..upper], bex.v[ci][mid..b.len]);
                }
            }
        }
        nb.len = upper;
        b.len = mid;
        b.stat_mask = 0; // 第62轮：拆分后两块的摘要都要重算（nb 是新建块，本来就 0）
        try self.insertRefAt(gpa, bi + 1, .{ .b = nb, .max_ts = nb.lastTs() });
        self.refAt(bi).max_ts = b.lastTs();
    }

    /// 第56轮（多列）：`ex` = 该行的列 1..n 的值（单列表忽略）
    fn insertPoint(self: *Table, gpa: std.mem.Allocator, p: Point, ex: [max_cols - 1]f64) !void {
        while (true) {
            const n = self.n_blocks;
            if (n == 0) {
                try self.insertEmptyBlockAt(gpa, 0, p.ts);
                const b0 = self.blockAt(0);
                b0.pts[0] = p;
                self.setExtraAt(b0, 0, ex);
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
                self.setExtraAt(last, last.len, ex);
                last.len += 1;
                last.stat_mask = 0; // 第62轮：块内容变了 → 块级摘要失效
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
            if (b.extra) |bex| {
                var ci: usize = 0;
                while (ci < self.ncols - 1) : (ci += 1) {
                    var j: usize = b.len;
                    while (j > pos) : (j -= 1) bex.v[ci][j] = bex.v[ci][j - 1];
                    bex.v[ci][pos] = ex[ci];
                }
            }
            b.len += 1;
            b.stat_mask = 0; // 第62轮：块内容变了 → 块级摘要失效
            if (pos == b.len - 1) self.refAt(bi).max_ts = p.ts;
            self.row_count += 1;
            return;
        }
    }

    /// 第56轮（多列）：把一行的额外列写到块内指定位置（单列表忽略）
    inline fn setExtraAt(self: *const Table, b: *Block, i: usize, ex: [max_cols - 1]f64) void {
        const bex = b.extra orelse return;
        var ci: usize = 0;
        while (ci < self.ncols - 1) : (ci += 1) bex.v[ci][i] = ex[ci];
    }

    /// 第45轮（TTL / 保留期）：删掉表内 `ts < cutoff` 的点，返回删掉的点数。
    /// 从块索引头部开始：整块早于 cutoff 的块直接销毁；边界块只剪掉前缀（块内有序，二分定位）。
    fn dropBeforeInTable(self: *Table, block_gpa: std.mem.Allocator, cutoff: i64) usize {
        var removed: usize = 0;
        var done = false;
        for (self.chunks.items) |c| {
            if (done) break;
            var keep_from: usize = 0;
            while (keep_from < c.len) {
                const b = c.refs[keep_from].b;
                if (b.len == 0) {
                    self.n_blocks -= 1;
                    destroyBlock(block_gpa, b);
                    keep_from += 1;
                    continue;
                }
                if (b.lastTs() < cutoff) {
                    removed += b.len;
                    self.n_blocks -= 1;
                    destroyBlock(block_gpa, b);
                    keep_from += 1;
                    continue;
                }
                if (b.firstTs() < cutoff) {
                    const s = lowerBound(b.slice(), cutoff);
                    if (s > 0) {
                        const rest = b.len - s;
                        std.mem.copyForwards(Point, b.pts[0..rest], b.pts[s..b.len]);
                        if (b.extra) |bex| {
                            var ci: usize = 0;
                            while (ci < self.ncols - 1) : (ci += 1) {
                                std.mem.copyForwards(f64, bex.v[ci][0..rest], bex.v[ci][s..b.len]);
                            }
                        }
                        b.len = rest;
                        b.stat_mask = 0; // 第62轮：块内容变了 → 块级摘要失效
                        removed += s;
                    }
                }
                done = true;
                break;
            }
            if (keep_from > 0) {
                const rest = c.len - keep_from;
                if (rest > 0) std.mem.copyForwards(BlockRef, c.refs[0..rest], c.refs[keep_from..c.len]);
                c.len = rest;
            }
        }
        self.row_count -= removed;
        return removed;
    }

    /// 第50轮（SST 落盘）：移除**最前面的 count 个整块**（正好是刚写进段文件的那批），返回移除的点数。
    /// 为什么不按 cutoff 判：块边界上两块的 ts 相等时 `< cutoff` 会多摘或少摘，
    /// 与已写进段文件的内容对不上（重复或丢数据）。按块数摘与 prepare 时的块一一对应。
    fn evictFirstBlocks(self: *Table, block_gpa: std.mem.Allocator, count: usize) usize {
        var removed: usize = 0;
        var left = count;
        var ci: usize = 0;
        while (ci < self.chunks.items.len and left > 0) : (ci += 1) {
            const c = self.chunks.items[ci];
            const take = @min(left, c.len);
            for (c.refs[0..take]) |r| {
                removed += r.b.len;
                self.n_blocks -= 1;
                destroyBlock(block_gpa, r.b);
            }
            const rest = c.len - take;
            if (rest > 0) std.mem.copyForwards(BlockRef, c.refs[0..rest], c.refs[take..c.len]);
            c.len = rest;
            left -= take;
        }
        self.row_count -= removed;
        return removed;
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
    /// 第66轮（`first(v)` / `last(v)` 聚合）：first_ts 处的值、last_ts 处的值。
    /// 段级 / 帧级摘要里**没有首末值** → 要这两个值时调用方须传 `need_bounds = true`（跳过摘要走解码）
    first_val: f64 = 0,
    last_val: f64 = 0,
    /// 第68轮（`stddev` 聚合）：逐点平方和（只在 need_bounds = true 时累加）与总体标准差
    sumsq: f64 = 0,
    stddev: f64 = 0,
    /// 第71轮（`count(distinct v)`）：区间内该列的不重复值个数。
    /// 由 `distinctColSet` 单独算（哈希去重），既有聚合路径一字未改
    distinct_count: usize = 0,
    /// 第77轮（`twa(v)` 时间加权平均）：由 `aggregateColTwa` 单独算（逐点、按 ts 加权），既有路径一字未改
    twa: f64 = 0,
};

/// 第77轮（TWA）：时间加权平均的累加状态 —— 每个值按「持续到下一个采样点」的时长加权
/// （左端点保持语义：最后一个点不计时长）；`t_last == t_first`（单点）→ 取该点值
const TwaState = struct {
    area: f64 = 0,
    prev_ts: i64 = 0,
    prev_v: f64 = 0,
    first_v: f64 = 0,
    first_ts: i64 = 0,
    last_ts: i64 = 0,
    count: usize = 0,

    fn feed(self: *TwaState, ts: i64, v: f64) void {
        if (self.count == 0) {
            self.prev_ts = ts;
            self.prev_v = v;
            self.first_ts = ts;
            self.first_v = v;
            self.last_ts = ts;
            self.count = 1;
            return;
        }
        if (ts <= self.prev_ts) return; // 时间戳不前进（重复/乱序来源）→ 只当重复点忽略
        self.area += self.prev_v * @as(f64, @floatFromInt(ts - self.prev_ts));
        self.prev_ts = ts;
        self.prev_v = v;
        self.last_ts = ts;
        self.count += 1;
    }

    fn result(self: *const TwaState) f64 {
        if (self.count == 0) return 0;
        if (self.count == 1 or self.last_ts <= self.first_ts) return self.first_v;
        return self.area / @as(f64, @floatFromInt(self.last_ts - self.first_ts));
    }
};

/// 第47轮（时间窗聚合 / INTERVAL）：一个桶（窗口）的聚合结果
pub const Bucket = struct {
    start_ts: i64 = 0,
    agg: Aggregate = .{},
};

// ------------------------- SST 段落盘（第49轮） -------------------------

/// 段文件魔数（8 字节）+ 格式版本：`[8B magic][u32 n_frames][ (u32 len, frame) ... ]`
/// 每个 frame 就是一条批量写入命令（op2/op3/op4），回放走同一套 decodeBatchFrame。
pub const segment_magic = "SXSST001";

/// 第58轮（列式 SST）：段文件 v2 —— **按列存 + 逐列选编码**，查询只解需要的列。
/// 布局：`[8B "SXSST002"][u8 ncols][u8 rsv][u16 rsv][u32 nframes][u32 rsv]` +
///       目录（每帧 固定 `12 + (1+ncols)*12` 字节：`i64 min_ts`、`u32 count`、(u64 off, u32 len) × (ts + 各列)）
///       + 数据（每个 blob = `[u8 codec][payload]`）。
pub const segment_magic_v2 = "SXSST002";
/// 第63轮（段摘要落盘）：v3 = v2 的列式布局 **+ 列级预聚合摘要**（写在段头之后）。
/// 布局：`[8B "SXSST003"][u8 ncols][u8 rsv][u16 rsv][u32 nframes][u32 rsv]`
///       + 摘要区 `[u64 file_len]` + `ncols × (u64 count, f64 sum, f64 min, f64 max)`（32 字节/列）
///       + 帧目录（同 v2）+ 数据 blob（同 v2，偏移是绝对文件偏移）。
/// `file_len` 是写段时的整文件长度 —— 读摘要前先比对实际文件大小，截断/改坏的文件不信摘要（回退逐帧解码）。
/// 好处：重启/冷启动后第一次聚合直接读这几十字节，**不用先把整段解码一遍**（§62 的段摘要缓存在内存里，重启就没了）。
pub const segment_magic_v3 = "SXSST003";
/// v3 摘要区里每列占多少字节：count u64 + sum f64 + min f64 + max f64
pub const seg_stat_bytes: usize = 32;
/// v3 摘要区开头的文件长度字段（u64）
pub const seg_stat_hdr: usize = 8;
/// 第64轮（窗口聚合下推）：v4 段在**段级摘要区之后、帧目录之前**为每帧存一份列级摘要：
/// `i64 max_ts` + 每列 `sum f64 / min f64 / max f64`（`frame_stat_hdr + ncols * frame_stat_col` 字节/帧）。
/// 窗口聚合时「整帧在查询区间内且同属一个桶」→ 直接合并帧摘要，**不解码 ts 列与值列**。
pub const segment_magic_v4 = "SXSST004";
pub const frame_stat_hdr: usize = 8;
pub const frame_stat_col: usize = 24;
/// 列式 blob 编码（时间列与值列各用前 3 个档位）
pub const cenc_raw: u8 = 0; // ts: i64×n；值列: f64 位串×n
pub const cenc_ts_delta: u8 = 1; // ts: 首值 i64 + 一阶差 zigzag varint
pub const cenc_ts_dod: u8 = 2; // ts: 首值 i64 + 首差 + 二阶差 zigzag varint
pub const cenc_xor: u8 = 1; // 值列: 与前值按位异或后 varint
pub const cenc_int_delta: u8 = 2; // 值列: 精确整数差 zigzag varint
/// 第67轮（压缩）：值列是「十进制量化」的数（如 20.35、12.5）→ k = v*10^e 的整数差 zigzag varint。
/// 无损前提：每个值都满足 `round(v*10^e)/10^e == v`（位级相等），否则不选这个编码
pub const cenc_scaled: u8 = 3;
/// cenc_scaled 的量化档位：10^e（e = 0..6）
const scaled_pow10 = [_]f64{ 1, 10, 100, 1000, 10000, 100000, 1000000 };
/// 第73轮（窗口聚合·子块级下推）：v5 段的值列 blob 变成**按子块切分的复合 blob** ——
/// 每 `sub_pts` 点一个子块（各自独立选编码、各自存 sum/min/max）：
/// `[cenc_chunked][u16 nsub][子块摘要 nsub×24B (sum,min,max)][子块长度 nsub×4B][子块 blob…]`
/// 好处：窗口聚合遇到**跨桶帧**时只解码桶边界所在的子块（≤2 块 = 128 点），其余子块直接用摘要
///（原来要整帧 512 点全部解码；§69 实测 99%SST 的 agg_win 366ms 里 317ms 就是它）
pub const cenc_chunked: u8 = 4;
/// 子块大小（点数）：64 点 → 512 点的块 = 8 个子块
pub const sub_pts: usize = 64;
/// 子块摘要里每块的字节数：sum f64 + min f64 + max f64
const sub_stat_bytes: usize = 24;
/// 第73轮：段格式 v5 = v4 全部 + 值列子块编码（布局与 v4 一致，只是值列 blob 可能是 cenc_chunked）
pub const segment_magic_v5 = "SXSST005";

/// 一个已落盘、已从内存移除的段：只存元数据，点数据在 `path` 里
pub const Segment = struct {
    path: []u8, // owned
    min_ts: i64,
    max_ts: i64,
    points: usize,
    /// 第62轮（查询性能）：段级预聚合摘要缓存（每列 count/sum/min/max）—— 首次用到时解码一遍算好。
    /// 段文件写好后不可变（删段/改段都是整体替换 Segment），所以摘要不需要失效逻辑。
    stat: [max_cols]BlockStat = @splat(.{}),
    /// 哪些列已缓存（bit c = 第 c 列）
    stat_mask: u8 = 0,
};

/// 第50轮（自动 SST 落盘）：已编码好、还没写盘的段。
/// 锁内 `prepareSegment*` 产出 → 锁外 `writeSegmentFile` 写盘(fsync) → 锁内 `commitSegment` 摘块。
pub const PreparedSegment = struct {
    buf: std.ArrayList(u8) = .empty,
    min_ts: i64 = 0,
    max_ts: i64 = 0,
    points: usize = 0,
    blocks: usize = 0,
    /// 准备时表的版本号；commit 时对不上就放弃（防止摘掉写盘期间新写的数据块）
    gen: u64 = 0,

    pub fn deinit(self: *PreparedSegment, gpa: std.mem.Allocator) void {
        self.buf.deinit(gpa);
        self.* = .{};
    }
};

/// 从文件读满 buf；返回实际读到的字节数（< buf.len 表示截断或出错，出错已 warned）。
fn readFileExact(io: std.Io, file: std.Io.File, buf: []u8, path: []const u8, what: []const u8) usize {
    var got: usize = 0;
    while (got < buf.len) {
        const n = zzig.fsio.readChunk(io, file, buf[got..]) catch |e| {
            log.warn("读文件出错：{s}（{s}，已读 {d}/{d} 字节）：{s}", .{ path, what, got, buf.len, @errorName(e) });
            return got;
        };
        if (n == 0) return got;
        got += n;
    }
    return got;
}

/// 第56轮（多列）：段里一帧解出来的「宽行视图」（列主序：ts[] + 各列[]）
pub const Frame = struct {
    len: usize = 0,
    ncols: u8 = 1,
    ts: []const i64 = &.{},
    vals: [max_cols][]const f64 = .{ &.{}, &.{}, &.{}, &.{} },
    /// 第58轮（列式 SST）：哪些列真的解出来了（bit0 = ts，bit(c+1) = 第 c 列）。
    /// 没解的列读 `value()` 就是程序错（assert 拦住，不给静默 0）。
    want: u16 = 0xffff,

    pub inline fn value(self: *const Frame, col: u8, i: usize) f64 {
        if (col >= self.ncols) return 0;
        std.debug.assert((self.want & (@as(u16, 1) << @intCast(col + 1))) != 0);
        const v = self.vals[col];
        if (i >= v.len) return 0;
        return v[i];
    }
};

// ------------------------- 第58轮：列式段（SST v2）编解码 -------------------------

fn appendVarint(list: *std.ArrayList(u8), gpa: std.mem.Allocator, value: u64) !void {
    var x = value;
    while (true) {
        const b: u8 = @intCast(x & 0x7f);
        x >>= 7;
        if (x == 0) {
            try list.append(gpa, b);
            return;
        }
        try list.append(gpa, b | 0x80);
    }
}

/// 第58轮：时间列 blob 编码 —— raw / 一阶差 / 二阶差里选最小的（`[codec][payload]`）
fn encodeTsBlob(gpa: std.mem.Allocator, out: *std.ArrayList(u8), ts: []const i64) !void {
    out.clearRetainingCapacity();
    if (ts.len == 0) {
        try out.append(gpa, cenc_raw);
        return;
    }
    var best: std.ArrayList(u8) = .empty;
    defer best.deinit(gpa);
    var cur: std.ArrayList(u8) = .empty;
    defer cur.deinit(gpa);
    var best_codec: u8 = cenc_raw;
    // 1) raw
    try best.ensureTotalCapacity(gpa, ts.len * 8);
    for (ts) |t| {
        var b8: [8]u8 = undefined;
        std.mem.writeInt(i64, &b8, t, .little);
        try best.appendSlice(gpa, &b8);
    }
    // 2) 一阶差
    {
        cur.clearRetainingCapacity();
        var b8: [8]u8 = undefined;
        std.mem.writeInt(i64, &b8, ts[0], .little);
        try cur.appendSlice(gpa, &b8);
        var prev = ts[0];
        var i: usize = 1;
        while (i < ts.len) : (i += 1) {
            try appendVarint(&cur, gpa, zigzagEncode(ts[i] -% prev));
            prev = ts[i];
        }
        if (cur.items.len < best.items.len) {
            std.mem.swap(std.ArrayList(u8), &best, &cur);
            best_codec = cenc_ts_delta;
        }
    }
    // 3) 二阶差
    if (ts.len >= 2) {
        cur.clearRetainingCapacity();
        var b8: [8]u8 = undefined;
        std.mem.writeInt(i64, &b8, ts[0], .little);
        try cur.appendSlice(gpa, &b8);
        var prev_d = ts[1] -% ts[0];
        try appendVarint(&cur, gpa, zigzagEncode(prev_d));
        var i: usize = 2;
        while (i < ts.len) : (i += 1) {
            const d = ts[i] -% ts[i - 1];
            try appendVarint(&cur, gpa, zigzagEncode(d -% prev_d));
            prev_d = d;
        }
        if (cur.items.len < best.items.len) {
            std.mem.swap(std.ArrayList(u8), &best, &cur);
            best_codec = cenc_ts_dod;
        }
    }
    try out.append(gpa, best_codec);
    try out.appendSlice(gpa, best.items);
}

fn decodeTsBlob(data: []const u8, count: usize, out: []i64) !void {
    if (data.len < 1 or count > out.len) return error.BadSegment;
    const codec = data[0];
    const payload = data[1..];
    switch (codec) {
        cenc_raw => {
            if (payload.len != count * 8) return error.BadSegment;
            var i: usize = 0;
            while (i < count) : (i += 1) out[i] = std.mem.readInt(i64, payload[i * 8 ..][0..8], .little);
        },
        cenc_ts_delta, cenc_ts_dod => {
            if (count == 0) return;
            if (payload.len < 8) return error.BadSegment;
            var acc = std.mem.readInt(i64, payload[0..8], .little);
            out[0] = acc;
            var pos: usize = 8;
            if (count >= 2) {
                var d = zigzagDecode(try readVarint(payload, &pos));
                acc = std.math.add(i64, acc, d) catch return error.BadSegment;
                out[1] = acc;
                var i: usize = 2;
                while (i < count) : (i += 1) {
                    if (codec == cenc_ts_dod) {
                        const d2 = zigzagDecode(try readVarint(payload, &pos));
                        d = std.math.add(i64, d, d2) catch return error.BadSegment;
                    } else {
                        d = zigzagDecode(try readVarint(payload, &pos));
                    }
                    acc = std.math.add(i64, acc, d) catch return error.BadSegment;
                    out[i] = acc;
                }
            }
            if (pos != payload.len) return error.BadSegment;
        },
        else => return error.BadSegment,
    }
}

/// 第58轮：值列 blob 编码 —— raw / 整数差 / XOR varint 里选最小的（`[codec][payload]`）
fn encodeValBlob(gpa: std.mem.Allocator, out: *std.ArrayList(u8), v: []const f64) !void {
    out.clearRetainingCapacity();
    if (v.len == 0) {
        try out.append(gpa, cenc_raw);
        return;
    }
    var best: std.ArrayList(u8) = .empty;
    defer best.deinit(gpa);
    var cur: std.ArrayList(u8) = .empty;
    defer cur.deinit(gpa);
    var best_codec: u8 = cenc_raw;
    // 1) raw
    try best.ensureTotalCapacity(gpa, v.len * 8);
    for (v) |x| {
        var b8: [8]u8 = undefined;
        std.mem.writeInt(u64, &b8, @bitCast(x), .little);
        try best.appendSlice(gpa, &b8);
    }
    // 2) 整数差（全都能无损还原成 i64 才用）
    {
        cur.clearRetainingCapacity();
        var ok = true;
        var prev: i64 = 0;
        for (v) |x| {
            const iv = f64ExactInt(x) orelse {
                ok = false;
                break;
            };
            const d = std.math.sub(i64, iv, prev) catch {
                ok = false;
                break;
            };
            try appendVarint(&cur, gpa, zigzagEncode(d));
            prev = iv;
        }
        if (ok and cur.items.len < best.items.len) {
            std.mem.swap(std.ArrayList(u8), &best, &cur);
            best_codec = cenc_int_delta;
        }
    }
    // 3) XOR varint
    {
        cur.clearRetainingCapacity();
        var ok = true;
        var prev_bits: u64 = 0;
        for (v) |x| {
            if (!std.math.isFinite(x)) {
                ok = false;
                break;
            }
            const bits: u64 = @bitCast(x);
            const xr = bits ^ prev_bits;
            prev_bits = bits;
            if (xr == 0) {
                try cur.append(gpa, 0); // 与上一个值按位相同 → 1 字节
                continue;
            }
            // Gorilla 风格：只写有意义的那段（去掉前导零与尾随零）
            const lead: u8 = @intCast(@clz(xr));
            const trail: u8 = @intCast(@ctz(xr));
            const len: u8 = 64 - lead - trail; // 1..64
            try cur.append(gpa, 0x80 | lead);
            try cur.append(gpa, len - 1);
            try appendVarint(&cur, gpa, xr >> @intCast(trail));
        }
        if (ok and cur.items.len < best.items.len) {
            std.mem.swap(std.ArrayList(u8), &best, &cur);
            best_codec = cenc_xor;
        }
    }
    // 4) 十进制量化差（第67轮）：传感器式的两位小数（20.35）之类 —— 无损往返验证通过才用
    //    （整数列在 2) 里 int_delta 已是最优，不必再试 7 个档位 —— 省 flush 的 CPU）
    if (best_codec != cenc_int_delta) {
        for (scaled_pow10, 0..) |fs, exp| {
            cur.clearRetainingCapacity();
            var ok = true;
            var prev: i64 = 0;
            try cur.append(gpa, @intCast(exp)); // 第 0 字节 = 量化档位
            for (v) |x| {
                if (!std.math.isFinite(x)) {
                    ok = false;
                    break;
                }
                const sx = x * fs;
                if (!(@abs(sx) < 4503599627370496.0)) { // 2^52：超出整数可精确表示的范围
                    ok = false;
                    break;
                }
                const k: i64 = @intFromFloat(@round(sx));
                const back: f64 = @as(f64, @floatFromInt(k)) / fs;
                if (back != x) { // 位级不等 → 这个档位会丢精度，换下一个
                    ok = false;
                    break;
                }
                const d = std.math.sub(i64, k, prev) catch {
                    ok = false;
                    break;
                };
                try appendVarint(&cur, gpa, zigzagEncode(d));
                prev = k;
            }
            if (ok and cur.items.len < best.items.len) {
                std.mem.swap(std.ArrayList(u8), &best, &cur);
                best_codec = cenc_scaled;
            }
        }
    }
    try out.append(gpa, best_codec);
    try out.appendSlice(gpa, best.items);
}

fn decodeValBlob(data: []const u8, count: usize, out: []f64) !void {
    if (data.len < 1 or count > out.len) return error.BadSegment;
    const codec = data[0];
    const payload = data[1..];
    switch (codec) {
        cenc_raw => {
            if (payload.len != count * 8) return error.BadSegment;
            var i: usize = 0;
            while (i < count) : (i += 1) out[i] = @bitCast(std.mem.readInt(u64, payload[i * 8 ..][0..8], .little));
        },
        cenc_int_delta => {
            var acc: i64 = 0;
            var pos: usize = 0;
            var i: usize = 0;
            while (i < count) : (i += 1) {
                acc = std.math.add(i64, acc, zigzagDecode(try readVarint(payload, &pos))) catch return error.BadSegment;
                out[i] = @floatFromInt(acc);
            }
            if (pos != payload.len) return error.BadSegment;
        },
        cenc_xor => {
            var prev: u64 = 0;
            var pos: usize = 0;
            var i: usize = 0;
            while (i < count) : (i += 1) {
                if (pos >= payload.len) return error.BadSegment;
                const h = payload[pos];
                pos += 1;
                if (h == 0) { // 与上一个值相同
                    out[i] = @bitCast(prev);
                    continue;
                }
                if (h & 0x80 == 0) return error.BadSegment;
                const lead: u16 = h & 0x3f;
                if (pos >= payload.len) return error.BadSegment;
                const len_m1 = payload[pos];
                pos += 1;
                if (len_m1 > 63) return error.BadSegment;
                const len: u16 = @as(u16, len_m1) + 1;
                if (lead + len > 64) return error.BadSegment;
                const trail: u6 = @intCast(64 - lead - len);
                const meaningful = try readVarint(payload, &pos);
                if (len < 64 and meaningful >= (@as(u64, 1) << @intCast(len))) return error.BadSegment;
                const bits = prev ^ (meaningful << trail);
                prev = bits;
                out[i] = @bitCast(bits);
            }
            if (pos != payload.len) return error.BadSegment;
        },
        cenc_scaled => {
            // 第67轮：量化档位 + 整数差 zigzag varint
            if (payload.len < 1) return error.BadSegment;
            const exp = payload[0];
            if (exp >= scaled_pow10.len) return error.BadSegment;
            const fs = scaled_pow10[exp];
            var acc: i64 = 0;
            var pos: usize = 1;
            var i: usize = 0;
            while (i < count) : (i += 1) {
                acc = std.math.add(i64, acc, zigzagDecode(try readVarint(payload, &pos))) catch return error.BadSegment;
                out[i] = @as(f64, @floatFromInt(acc)) / fs;
            }
            if (pos != payload.len) return error.BadSegment;
        },
        cenc_chunked => {
            // 第73轮：子块复合 blob → 逐子块解回（整帧解码用；只取一段时看 aggChunkedRange）
            if (data.len < 3) return error.BadSegment;
            const nsub: usize = std.mem.readInt(u16, data[1..3], .little);
            if (nsub != (count + sub_pts - 1) / sub_pts) return error.BadSegment;
            const hdr: usize = 3 + nsub * (sub_stat_bytes + 4);
            if (data.len < hdr) return error.BadSegment;
            var off: usize = hdr;
            var sb: usize = 0;
            while (sb < nsub) : (sb += 1) {
                const lo = sb * sub_pts;
                const hi = @min(count, lo + sub_pts);
                const len = std.mem.readInt(u32, data[3 + nsub * sub_stat_bytes + sb * 4 ..][0..4], .little);
                if (off + len > data.len) return error.BadSegment;
                try decodeValBlob(data[off .. off + len], hi - lo, out[lo..hi]);
                off += len;
            }
            if (off != data.len) return error.BadSegment;
        },
        else => return error.BadSegment,
    }
}

/// 第73轮：子块复合 blob 的 [i0, i1) 区间聚合（sum/min/max）——
/// **整子块命中就直接用摘要**（不解码），只有边界子块才 decodeValBlob（每帧最多 2 块）。
const SubRange = struct { sum: f64 = 0, min: f64 = 0, max: f64 = 0 };

fn aggChunkedRange(data: []const u8, count: usize, ia: usize, ib: usize) !SubRange {
    if (data.len < 3 or data[0] != cenc_chunked) return error.BadSegment;
    if (ia >= ib or ib > count or count == 0) return error.BadSegment;
    const nsub: usize = std.mem.readInt(u16, data[1..3], .little);
    if (nsub != (count + sub_pts - 1) / sub_pts) return error.BadSegment;
    const hdr: usize = 3 + nsub * (sub_stat_bytes + 4);
    if (data.len < hdr) return error.BadSegment;
    var acc: SubRange = .{};
    var have = false;
    var off: usize = hdr;
    var sb: usize = 0;
    while (sb < nsub) : (sb += 1) {
        const lo = sb * sub_pts;
        const hi = @min(count, lo + sub_pts);
        const len = std.mem.readInt(u32, data[3 + nsub * sub_stat_bytes + sb * 4 ..][0..4], .little);
        if (off + len > data.len) return error.BadSegment;
        if (hi <= ia or lo >= ib) {
            off += len;
            continue;
        }
        if (lo >= ia and hi <= ib) {
            const so = 3 + sb * sub_stat_bytes;
            const sm: f64 = @bitCast(std.mem.readInt(u64, data[so..][0..8], .little));
            const mn: f64 = @bitCast(std.mem.readInt(u64, data[so + 8 ..][0..8], .little));
            const mx: f64 = @bitCast(std.mem.readInt(u64, data[so + 16 ..][0..8], .little));
            acc.sum += sm;
            if (!have) {
                acc.min = mn;
                acc.max = mx;
                have = true;
            } else {
                if (mn < acc.min) acc.min = mn;
                if (mx > acc.max) acc.max = mx;
            }
        } else {
            var tmp: [sub_pts]f64 = undefined;
            const sc = hi - lo;
            try decodeValBlob(data[off .. off + len], sc, tmp[0..sc]);
            const a: usize = if (ia > lo) ia - lo else 0;
            const b: usize = if (ib < hi) ib - lo else sc;
            var k = a;
            while (k < b) : (k += 1) {
                const x = tmp[k];
                acc.sum += x;
                if (!have) {
                    acc.min = x;
                    acc.max = x;
                    have = true;
                } else {
                    if (x < acc.min) acc.min = x;
                    if (x > acc.max) acc.max = x;
                }
            }
        }
        off += len;
    }
    if (!have) return error.BadSegment;
    return acc;
}

/// 第73轮：把值列切成子块、逐块独立编码 + 每块记 sum/min/max
fn encodeValBlobChunked(gpa: std.mem.Allocator, out: *std.ArrayList(u8), v: []const f64) !void {
    out.clearRetainingCapacity();
    const nsub: usize = (v.len + sub_pts - 1) / sub_pts;
    const hdr: usize = 3 + nsub * (sub_stat_bytes + 4);
    try out.resize(gpa, hdr);
    @memset(out.items[0..hdr], 0);
    out.items[0] = cenc_chunked;
    std.mem.writeInt(u16, out.items[1..3], @intCast(nsub), .little);
    var tmp: std.ArrayList(u8) = .empty;
    defer tmp.deinit(gpa);
    var sb: usize = 0;
    while (sb < nsub) : (sb += 1) {
        const lo = sb * sub_pts;
        const hi = @min(v.len, lo + sub_pts);
        const sl = v[lo..hi];
        try encodeValBlob(gpa, &tmp, sl);
        var mn = sl[0];
        var mx = sl[0];
        var sm: f64 = 0;
        for (sl) |x| {
            sm += x;
            if (x < mn) mn = x;
            if (x > mx) mx = x;
        }
        const so = 3 + sb * sub_stat_bytes;
        std.mem.writeInt(u64, out.items[so..][0..8], @bitCast(sm), .little);
        std.mem.writeInt(u64, out.items[so + 8 ..][0..8], @bitCast(mn), .little);
        std.mem.writeInt(u64, out.items[so + 16 ..][0..8], @bitCast(mx), .little);
        std.mem.writeInt(u32, out.items[3 + nsub * sub_stat_bytes + sb * 4 ..][0..4], @intCast(tmp.items.len), .little);
        try out.appendSlice(gpa, tmp.items);
    }
}

/// 第58轮（列式 SST）：按列读 v2 段文件 —— 只读 `want` 里要的列（bit0 = ts，bit(c+1) = 第 c 列）。
/// 目录整块读进内存（每帧 36~60 字节）；数据按 blob 偏移定位读（`readPositionalAll`，不依赖 seek）。
const ColumnSegmentReader = struct {
    eng: *const Engine,
    io: std.Io,
    file: std.Io.File,
    path: []const u8,
    ncols: u8 = 1,
    nframes: u32 = 0,
    frame_idx: u32 = 0,
    want: u16 = 0xffff,
    entry_size: usize = 0,
    dir: std.ArrayList(u8) = .empty,
    /// 第64轮：v4 段的帧摘要区（`nframes * (frame_stat_hdr + ncols*frame_stat_col)` 字节）；v2/v3 为空
    frame_stats: std.ArrayList(u8) = .empty,
    blob: std.ArrayList(u8) = .empty,
    /// 第73轮：子块快路径里单独读 ts 列 blob（不动 self.blob 的值列内容）
    ts_blob: std.ArrayList(u8) = .empty,
    ts: std.ArrayList(i64) = .empty,
    vals: [max_cols]std.ArrayList(f64) = .{ .empty, .empty, .empty, .empty },
    broken: bool = false,

    fn deinit(self: *ColumnSegmentReader) void {
        self.file.close(self.io);
        self.dir.deinit(self.eng.gpa);
        self.frame_stats.deinit(self.eng.gpa);
        self.blob.deinit(self.eng.gpa);
        self.ts_blob.deinit(self.eng.gpa);
        self.ts.deinit(self.eng.gpa);
        for (&self.vals) |*v| v.deinit(self.eng.gpa);
    }

    fn intact(self: *const ColumnSegmentReader) bool {
        return !self.broken and self.frame_idx >= self.nframes;
    }

    /// 第64轮（窗口聚合下推）：当前帧整帧在 `[since, until]` 内**且同属一个桶** →
    /// 返回帧级列摘要并推进到下一帧（不读 blob、不解码 ts / 值列）；
    /// 返回 null = 不适用（v2/v3 段 / 越界 / 跨桶 / 越出区间）→ 调用方走 `next()` 逐帧解码。
    fn tryStatFrame(self: *ColumnSegmentReader, since: i64, until: i64, window_ms: i64, col: u8) ?FrameStat {
        if (self.broken or self.frame_stats.items.len == 0) return null;
        if (self.frame_idx >= self.nframes) return null;
        if (col >= self.ncols) return null;
        const fi: usize = self.frame_idx;
        const eoff: usize = fi * self.entry_size;
        const fsz: usize = frame_stat_hdr + @as(usize, self.ncols) * frame_stat_col;
        const foff: usize = fi * fsz;
        if (eoff + self.entry_size > self.dir.items.len) return null;
        if (foff + fsz > self.frame_stats.items.len) return null;
        const fmin = std.mem.readInt(i64, self.dir.items[eoff..][0..8], .little);
        const fmax = std.mem.readInt(i64, self.frame_stats.items[foff..][0..8], .little);
        if (fmin < since or fmax > until) return null;
        const bo = Engine.bucketOf(fmin, since, window_ms) orelse return null;
        if (fmax >= bo.end) return null; // 跨桶 → 必须逐点
        const cnt = std.mem.readInt(u32, self.dir.items[eoff + 8 ..][0..4], .little);
        const cso: usize = foff + frame_stat_hdr + @as(usize, col) * frame_stat_col;
        self.frame_idx += 1;
        return .{ .bs = bo.bs, .min_ts = fmin, .max_ts = fmax, .stat = .{
            .count = cnt,
            .sum = @bitCast(std.mem.readInt(u64, self.frame_stats.items[cso..][0..8], .little)),
            .min = @bitCast(std.mem.readInt(u64, self.frame_stats.items[cso + 8 ..][0..8], .little)),
            .max = @bitCast(std.mem.readInt(u64, self.frame_stats.items[cso + 16 ..][0..8], .little)),
        } };
    }

    /// 第73轮（窗口聚合·子块级下推）：当前帧**跨桶**（整帧摘要用不上）时的快路径 ——
    /// v5 段的值列是按 `sub_pts`(64) 点切的复合 blob（每子块带 sum/min/max）：
    /// 桶内的整子块直接用摘要、只有桶边界所在的子块才解码（每帧 ≤2 块 = 128 点，原来要整帧 512 点）。
    /// 返回 false = 不适用（不是子块编码 / 帧太小 / 不在区间内 / 数据坏）→ 调用方照旧 `next()` 整帧解码。
    /// 只在 `need_bounds == false` 时可用（子块摘要里没有首末值与平方和）。
    fn consumeChunkedWindowed(
        self: *ColumnSegmentReader,
        since: i64,
        until: i64,
        window_ms: i64,
        col: u8,
        out: *std.ArrayList(Bucket),
    ) !bool {
        if (self.broken or self.frame_idx >= self.nframes) return false;
        if (col >= self.ncols) return false;
        const fi: usize = self.frame_idx;
        const eoff: usize = fi * self.entry_size;
        if (eoff + self.entry_size > self.dir.items.len) return false;
        const count: usize = std.mem.readInt(u32, self.dir.items[eoff + 8 ..][0..4], .little);
        if (count <= sub_pts or count > max_batch_rows) return false;
        // 值列 blob（槽 = 1 + col）
        const vso: usize = eoff + 12 + (1 + @as(usize, col)) * 12;
        const voff = std.mem.readInt(u64, self.dir.items[vso..][0..8], .little);
        const vlen = std.mem.readInt(u32, self.dir.items[vso + 8 ..][0..4], .little);
        self.blob.resize(self.eng.gpa, vlen) catch return false;
        if (vlen > 0) {
            const got = self.file.readPositionalAll(self.io, self.blob.items, voff) catch return false;
            if (got != vlen) return false;
        }
        if (self.blob.items.len < 3 or self.blob.items[0] != cenc_chunked) return false;
        // ts 列（槽 0）
        const tso: usize = eoff + 12;
        const toff = std.mem.readInt(u64, self.dir.items[tso..][0..8], .little);
        const tlen = std.mem.readInt(u32, self.dir.items[tso + 8 ..][0..4], .little);
        self.ts_blob.resize(self.eng.gpa, tlen) catch return false;
        if (tlen > 0) {
            const got = self.file.readPositionalAll(self.io, self.ts_blob.items, toff) catch return false;
            if (got != tlen) return false;
        }
        self.ts.resize(self.eng.gpa, count) catch return false;
        decodeTsBlob(self.ts_blob.items, count, self.ts.items) catch return false;
        const ts = self.ts.items;
        if (ts[0] > until or ts[count - 1] < since) return false; // 整帧在区间外 → 交回 next()
        const mark = out.items.len;
        var i: usize = 0;
        while (i < count) {
            const t0 = ts[i];
            if (t0 < since or t0 > until) {
                i += 1;
                continue;
            }
            const bo = Engine.bucketOf(t0, since, window_ms) orelse {
                i += 1;
                continue;
            };
            var j = i;
            while (j < count and ts[j] <= until and ts[j] < bo.end) j += 1;
            const sr = aggChunkedRange(self.blob.items, count, i, j) catch {
                // 子块数据坏了 → 回滚已追加的桶，交回整帧解码（那边会 warn + 标 broken）
                out.items.len = mark;
                return false;
            };
            try out.append(self.eng.gpa, .{ .start_ts = bo.bs, .agg = .{
                .count = j - i,
                .sum = sr.sum,
                .min = sr.min,
                .max = sr.max,
                .first_ts = ts[i],
                .last_ts = ts[j - 1],
            } });
            i = j;
        }
        self.frame_idx += 1;
        return true;
    }

    fn sliceVals(self: *const ColumnSegmentReader) [max_cols][]const f64 {
        return .{ self.vals[0].items, self.vals[1].items, self.vals[2].items, self.vals[3].items };
    }

    fn next(self: *ColumnSegmentReader) ?Frame {
        if (self.broken or self.frame_idx >= self.nframes) return null;
        const fi = self.frame_idx;
        self.frame_idx += 1;
        const eoff: usize = @as(usize, fi) * self.entry_size;
        if (eoff + self.entry_size > self.dir.items.len) {
            log.warn("SST v2 目录截断：{s}（第 {d} 帧越界）", .{ self.path, fi });
            self.broken = true;
            return null;
        }
        const count = std.mem.readInt(u32, self.dir.items[eoff + 8 ..][0..4], .little);
        if (count > max_batch_rows) {
            log.warn("SST v2 帧行数非法：{s}（第 {d} 帧 count={d}）", .{ self.path, fi, count });
            self.broken = true;
            return null;
        }
        self.ts.clearRetainingCapacity();
        for (&self.vals) |*v| v.clearRetainingCapacity();
        const slots: usize = 1 + @as(usize, self.ncols);
        var slot: usize = 0;
        while (slot < slots) : (slot += 1) {
            const so = eoff + 12 + slot * 12;
            const off = std.mem.readInt(u64, self.dir.items[so..][0..8], .little);
            const len = std.mem.readInt(u32, self.dir.items[so + 8 ..][0..4], .little);
            const need_bit: u16 = @as(u16, 1) << @intCast(slot);
            if ((self.want & need_bit) == 0) continue;
            self.blob.resize(self.eng.gpa, len) catch |e| {
                log.err("SST v2 读取失败：{s} 第 {d} 帧 blob 分配 {d} 字节出错：{s}", .{ self.path, fi, len, @errorName(e) });
                self.broken = true;
                return null;
            };
            const got = self.file.readPositionalAll(self.io, self.blob.items, off) catch |e| {
                log.warn("SST v2 读取失败：{s} 第 {d} 帧偏移 {d} 读 {d} 字节出错：{s}", .{ self.path, fi, off, len, @errorName(e) });
                self.broken = true;
                return null;
            };
            if (got != len) {
                log.warn("SST v2 段截断：{s}（第 {d} 帧要 {d} 字节只读到 {d}）", .{ self.path, fi, len, got });
                self.broken = true;
                return null;
            }
            if (slot == 0) {
                self.ts.resize(self.eng.gpa, count) catch |e| {
                    log.err("SST v2 读取失败：{s} 第 {d} 帧 ts 缓冲出错：{s}", .{ self.path, fi, @errorName(e) });
                    self.broken = true;
                    return null;
                };
                decodeTsBlob(self.blob.items, count, self.ts.items) catch |e| {
                    log.warn("SST v2 ts 解码失败：{s} 第 {d} 帧：{s}", .{ self.path, fi, @errorName(e) });
                    self.broken = true;
                    return null;
                };
            } else {
                const c: usize = slot - 1;
                self.vals[c].resize(self.eng.gpa, count) catch |e| {
                    log.err("SST v2 读取失败：{s} 第 {d} 帧列 {d} 缓冲出错：{s}", .{ self.path, fi, c, @errorName(e) });
                    self.broken = true;
                    return null;
                };
                decodeValBlob(self.blob.items, count, self.vals[c].items) catch |e| {
                    log.warn("SST v2 列 {d} 解码失败：{s} 第 {d} 帧：{s}", .{ c, self.path, fi, @errorName(e) });
                    self.broken = true;
                    return null;
                };
            }
        }
        return .{ .len = count, .ncols = self.ncols, .ts = self.ts.items, .vals = self.sliceVals(), .want = self.want };
    }
};

/// 段读取器：v1（老的逐帧格式）与 v2（列式）统一接口
const SegReader = union(enum) {
    v1: SegmentReader,
    v2: ColumnSegmentReader,

    fn deinit(self: *SegReader) void {
        switch (self.*) {
            .v1 => |*r| r.deinit(),
            .v2 => |*r| r.deinit(),
        }
    }

    fn intact(self: *const SegReader) bool {
        return switch (self.*) {
            .v1 => |*r| r.intact(),
            .v2 => |*r| r.intact(),
        };
    }

    fn next(self: *SegReader) ?Frame {
        return switch (self.*) {
            .v1 => |*r| r.next(),
            .v2 => |*r| r.next(),
        };
    }

    /// 第64轮：帧级摘要快路径（只有 v4 段有；其余返回 null）
    fn tryStatFrame(self: *SegReader, since: i64, until: i64, window_ms: i64, col: u8) ?FrameStat {
        return switch (self.*) {
            .v1 => null,
            .v2 => |*r| r.tryStatFrame(since, until, window_ms, col),
        };
    }

    /// 第73轮：子块级跨桶帧快路径（只有 v5 段有；其余返回 false）
    fn consumeChunkedWindowed(
        self: *SegReader,
        since: i64,
        until: i64,
        window_ms: i64,
        col: u8,
        out: *std.ArrayList(Bucket),
    ) !bool {
        return switch (self.*) {
            .v1 => false,
            .v2 => |*r| try r.consumeChunkedWindowed(since, until, window_ms, col, out),
        };
    }
};

/// 第50轮（段查询流式化）：逐帧读段文件 —— 只持一个帧缓冲（一个块 ≤ 512 点），
/// 不再把整段（可能几百 MB）一次性读进内存。
/// 第56轮（多列）：帧可以是老的单列格式（op2/op3/op4）或列主序的宽帧（op8），统一产出 `Frame`。
/// 用法：`var rd = eng.segmentReader(&sg) orelse continue; defer rd.deinit(); while (rd.next()) |fr| { ... }`
const SegmentReader = struct {
    eng: *const Engine,
    io: std.Io,
    file: std.Io.File,
    path: []const u8,
    frames_left: u32 = 0,
    frame_idx: u32 = 0,
    frame: std.ArrayList(u8) = .empty,
    pts: std.ArrayList(Point) = .empty,
    ts: std.ArrayList(i64) = .empty,
    vals: [max_cols]std.ArrayList(f64) = .{ .empty, .empty, .empty, .empty },
    ncols: u8 = 1,
    broken: bool = false,

    fn deinit(self: *SegmentReader) void {
        self.file.close(self.io);
        self.frame.deinit(self.eng.gpa);
        self.pts.deinit(self.eng.gpa);
        self.ts.deinit(self.eng.gpa);
        for (&self.vals) |*v| v.deinit(self.eng.gpa);
    }

    /// 是否完整读完（没出错且帧数用尽）。TTL 要它来判「能不能删段文件」
    fn intact(self: *const SegmentReader) bool {
        return !self.broken and self.frames_left == 0;
    }

    fn sliceVals(self: *const SegmentReader) [max_cols][]const f64 {
        return .{ self.vals[0].items, self.vals[1].items, self.vals[2].items, self.vals[3].items };
    }

    /// 下一帧（空 = 读完或出错，已 warn）；返回视图在下一次 next() 前有效
    fn next(self: *SegmentReader) ?Frame {
        if (self.broken or self.frames_left == 0) return null;
        self.frames_left -= 1;
        self.frame_idx += 1;
        var b4: [4]u8 = undefined;
        if (readFileExact(self.io, self.file, &b4, self.path, "帧长度") != b4.len) {
            log.warn("SST 段截断：{s}（第 {d} 帧长度头没读满）", .{ self.path, self.frame_idx });
            self.broken = true;
            return null;
        }
        const flen = std.mem.readInt(u32, &b4, .little);
        if (flen == 0 or flen > (1 << 26)) {
            log.warn("SST 段帧长度非法：{s}（第 {d} 帧声称 {d} 字节）", .{ self.path, self.frame_idx, flen });
            self.broken = true;
            return null;
        }
        self.frame.clearRetainingCapacity();
        self.frame.resize(self.eng.gpa, flen) catch |e| {
            log.err("SST 读取失败：段 {s} 第 {d} 帧分配 {d} 字节出错：{s}", .{ self.path, self.frame_idx, flen, @errorName(e) });
            self.broken = true;
            return null;
        };
        if (readFileExact(self.io, self.file, self.frame.items, self.path, "帧内容") != flen) {
            log.warn("SST 段截断：{s}（第 {d} 帧要 {d} 字节没读满）", .{ self.path, self.frame_idx, flen });
            self.broken = true;
            return null;
        }
        if (self.frame.items.len > 0 and self.frame.items[0] == op_insert_wide) {
            // 第56轮（多列）：列主序宽帧
            self.ts.clearRetainingCapacity();
            for (&self.vals) |*v| v.clearRetainingCapacity();
            const wf = Engine.decodeWideFrame(self.eng.gpa, self.frame.items, &self.ts, &self.vals) catch |e| {
                log.warn("SST 段宽帧解码失败：{s}（第 {d} 帧，{d} 字节）：{s}", .{ self.path, self.frame_idx, flen, @errorName(e) });
                self.broken = true;
                return null;
            };
            self.ncols = wf.ncols;
            return .{ .len = wf.count, .ncols = wf.ncols, .ts = self.ts.items, .vals = self.sliceVals() };
        }
        self.pts.clearRetainingCapacity();
        _ = Engine.decodeBatchFrame(self.eng.gpa, self.frame.items, &self.pts) catch |e| {
            log.warn("SST 段解码失败：{s}（第 {d} 帧，{d} 字节）：{s}", .{ self.path, self.frame_idx, flen, @errorName(e) });
            self.broken = true;
            return null;
        };
        // 单列帧 → 统一成列主序视图（ts + 第 0 列）
        self.ts.clearRetainingCapacity();
        self.vals[0].clearRetainingCapacity();
        self.ts.ensureTotalCapacity(self.eng.gpa, self.pts.items.len) catch |e| {
            log.err("SST 读取失败：段 {s} 第 {d} 帧建 ts 缓冲出错：{s}", .{ self.path, self.frame_idx, @errorName(e) });
            self.broken = true;
            return null;
        };
        self.vals[0].ensureTotalCapacity(self.eng.gpa, self.pts.items.len) catch |e| {
            log.err("SST 读取失败：段 {s} 第 {d} 帧建 value 缓冲出错：{s}", .{ self.path, self.frame_idx, @errorName(e) });
            self.broken = true;
            return null;
        };
        for (self.pts.items) |p| {
            self.ts.appendAssumeCapacity(p.ts);
            self.vals[0].appendAssumeCapacity(p.value);
        }
        self.ncols = 1;
        return .{ .len = self.pts.items.len, .ncols = 1, .ts = self.ts.items, .vals = self.sliceVals() };
    }
};

/// 第48轮（时间分区）：一个时间分区的统计（只读视图，由块索引现算，不存额外结构）
pub const Partition = struct {
    start_ts: i64 = 0,
    end_ts: i64 = 0, // 开区间上界 = start_ts + partition_ms
    points: usize = 0,
    min_ts: i64 = 0,
    max_ts: i64 = 0,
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

/// 第57轮（超级表 / tag）：一个子表 = 一组 tag 值（定长存档）+ 它对应的普通多列表
pub const Child = struct {
    table: []u8, // 子表名 `<stable>#<hex>`（Engine.gpa 持有）
    tags: [max_tags][max_tag_len]u8 = @splat(@splat(0)),
    tag_lens: [max_tags]u8 = .{ 0, 0, 0, 0 },

    pub fn tagValue(self: *const Child, i: usize) []const u8 {
        if (i >= max_tags) return "";
        return self.tags[i][0..self.tag_lens[i]];
    }
};

/// 第57轮（超级表）：列 schema（同子表）+ tag 名字定义 + 子表清单（每个带一组 tag 值）。
/// 真数据都存在子表里（子表就是普通多列表）——超级表只是元数据 + 查询展开。
pub const Stable = struct {
    name: []u8,
    ncols: u8 = 1,
    col_names: [max_cols][max_col_name]u8 = blk: {
        var a: [max_cols][max_col_name]u8 = @splat(@splat(0));
        const d = "value";
        @memcpy(a[0][0..d.len], d);
        break :blk a;
    },
    col_lens: [max_cols]u8 = .{ 5, 0, 0, 0 },
    ntags: u8 = 0,
    tag_names: [max_tags][max_tag_len]u8 = @splat(@splat(0)),
    tag_lens: [max_tags]u8 = .{ 0, 0, 0, 0 },
    children: std.ArrayList(Child) = .empty,
    /// 第59轮：子表哈希索引 —— tag 值复合键（0x1f 连接，键内存归本 map） → children 下标。
    /// 与 children 一一对应（只经 `ensureChild` 追加，`dropTable` 整体释放），查询 O(1) 定位子表。
    child_index: std.StringHashMapUnmanaged(u32) = .{},

    pub fn colName(self: *const Stable, i: usize) []const u8 {
        if (i >= self.ncols) return "";
        const n = self.col_lens[i];
        if (n == 0) return "";
        return self.col_names[i][0..n];
    }

    pub fn tagName(self: *const Stable, i: usize) []const u8 {
        if (i >= self.ntags) return "";
        return self.tag_names[i][0..self.tag_lens[i]];
    }

    /// tag 名字 → 下标（不区分大小写）；找不到 null
    pub fn tagIndex(self: *const Stable, name: []const u8) ?u8 {
        var i: usize = 0;
        while (i < self.ntags) : (i += 1) {
            if (std.ascii.eqlIgnoreCase(self.tagName(i), name)) return @intCast(i);
        }
        return null;
    }

    /// 列名 → 下标（不区分大小写）；找不到 null
    pub fn colIndex(self: *const Stable, name: []const u8) ?u8 {
        var i: usize = 0;
        while (i < self.ncols) : (i += 1) {
            const cn = self.colName(i);
            if (cn.len == 0) continue;
            if (std.ascii.eqlIgnoreCase(cn, name)) return @intCast(i);
        }
        return null;
    }

    /// 第59轮（超级表）：按 tag 值复合键 O(1) 定位子表（返回 children 下标）；没有这个子表 → null
    pub fn findChildIndex(self: *const Stable, vals: []const []const u8) ?usize {
        if (vals.len != self.ntags) return null;
        for (vals) |v| {
            if (v.len > max_tag_len) return null;
        }
        var kbuf: [max_tags * (max_tag_len + 1)]u8 = undefined;
        const key = childKeyBuf(&kbuf, vals);
        const ci = self.child_index.get(key) orelse return null;
        if (ci >= self.children.items.len) return null;
        return ci;
    }
};

/// 第59轮（超级表）：tag 值复合键（0x1f 分隔）写进 buf 并返回切片。
/// 调用方保证 `buf.len >= max_tags * (max_tag_len + 1)`、每个值长度 <= max_tag_len。
pub fn childKeyBuf(buf: []u8, vals: []const []const u8) []const u8 {
    var n: usize = 0;
    for (vals, 0..) |v, i| {
        if (i > 0) {
            buf[n] = 0x1f;
            n += 1;
        }
        @memcpy(buf[n .. n + v.len], v);
        n += v.len;
    }
    return buf[0..n];
}

pub const Engine = struct {
    gpa: std.mem.Allocator,
    tables: std.StringHashMapUnmanaged(*Table) = .{},
    /// 第57轮（超级表）：stable 名 → 定义（子表清单带 tag 值）
    stables: std.StringHashMapUnmanaged(*Stable) = .{},
    /// 按首次出现顺序保存表指针（SHOW_TABLES 输出稳定）
    order: std.ArrayList(*Table) = .empty,
    /// 批量写入的复用缓冲（避免每批 malloc 800KB）
    scratch: std.ArrayList(Point) = .empty,
    /// 第56轮（多列）：宽帧解码的复用缓冲（ts 一列 + 各列值）
    wide_ts: std.ArrayList(i64) = .empty,
    wide_vals: [max_cols]std.ArrayList(f64) = .{ .empty, .empty, .empty, .empty },
    /// 诊断：批量 apply 的解码 / 插入耗时（ns，累计）与批次数
    prof_decode_ns: u64 = 0,
    prof_insert_ns: u64 = 0,
    prof_batches: u64 = 0,
    prof_rows: u64 = 0,
    prof_tail: u64 = 0,
    prof_mid: u64 = 0,

    /// 块（8KB Block）专用分配器：默认 = gpa；`enablePrefault()` 后指向 BlockArena
    block_gpa: std.mem.Allocator,
    /// 预缺页 arena（只有 enablePrefault 后才非 null；deinit 时负责释放与停线程）
    arena: ?*BlockArena = null,
    /// 第49轮（SST 落盘）：IO 句柄与段目录（`enableSegments` 后才有值）
    io: ?std.Io = null,
    sst_dir: ?[]u8 = null,
    /// 第52轮：段文件序号（单调递增，写进文件名）——删表重建后再落盘不会同名覆盖旧段文件
    seg_seq: u64 = 0,

    /// 第52轮：取下一个段文件序号（必须在持锁/单线程下取）
    pub fn nextSegSeq(self: *Engine) u64 {
        self.seg_seq += 1;
        return self.seg_seq;
    }

    pub fn init(gpa: std.mem.Allocator) Engine {
        return .{ .gpa = gpa, .block_gpa = gpa };
    }

    /// 第49轮（SST 落盘）：打开段存放目录（不在调用时建目录；`flushToSegment` 前会自动建）
    pub fn enableSegments(self: *Engine, io: std.Io, dir: []const u8) !void {
        if (self.sst_dir) |old| self.gpa.free(old);
        self.sst_dir = try self.gpa.dupe(u8, dir);
        self.io = io;
    }

    /// 打开「块预缺页池」：后台线程提前触碰 8KB 块的页（实测缺页 ~480µs/批，§27）。
    /// 失败只 warn（回退为普通分配），不影响写入正确性。
    pub fn enablePrefault(self: *Engine) !void {
        if (self.arena != null) return;
        const ar = try BlockArena.init(self.gpa);
        ar.startPrefault();
        self.arena = ar;
        self.block_gpa = ar.allocator();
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
            t.deinitTable(self.gpa, self.block_gpa);
            self.gpa.destroy(t);
        }
        self.order.deinit(self.gpa);
        self.tables.deinit(self.gpa);
        // 第57轮（超级表）：释放 stable 定义与子表 tag 存档
        {
            var sit = self.stables.iterator();
            while (sit.next()) |en| {
                const st = en.value_ptr.*;
                for (st.children.items) |c| self.gpa.free(c.table);
                st.children.deinit(self.gpa);
                {
                    // 第59轮：子表哈希索引的键内存归 map，先逐个释放再 deinit
                    var kit = st.child_index.keyIterator();
                    while (kit.next()) |k| self.gpa.free(k.*);
                    st.child_index.deinit(self.gpa);
                }
                self.gpa.free(st.name);
                self.gpa.destroy(st);
            }
            self.stables.deinit(self.gpa);
        }
        self.scratch.deinit(self.gpa);
        self.wide_ts.deinit(self.gpa);
        for (&self.wide_vals) |*v| v.deinit(self.gpa);
        if (self.sst_dir) |d| {
            self.gpa.free(d);
            self.sst_dir = null;
        }
        if (self.arena) |ar| {
            ar.deinit();
            self.arena = null;
            self.block_gpa = self.gpa;
        }
    }

    pub fn tableCount(self: *const Engine) usize {
        return self.order.items.len;
    }

    pub fn getTable(self: *const Engine, name: []const u8) ?*Table {
        return self.tables.get(name);
    }

    /// 第57轮（超级表）：按名字取超级表定义；不是超级表返回 null
    pub fn getStable(self: *const Engine, name: []const u8) ?*Stable {
        return self.stables.get(name);
    }

    /// 第57轮（超级表）：建超级表（幂等；已存在且列/tag 不一致 → SchemaMismatch）
    pub fn createStable(self: *Engine, name: []const u8, cols: []const []const u8, tags: []const []const u8) !void {
        if (name.len == 0 or name.len > max_table_name) return error.BadTableName;
        if (cols.len == 0 or cols.len > max_cols) return error.BadSchema;
        if (tags.len > max_tags) return error.BadSchema;
        for (cols) |c| {
            if (c.len == 0 or c.len > max_col_name) return error.BadSchema;
        }
        for (tags) |g| {
            if (g.len == 0 or g.len > max_tag_len) return error.BadSchema;
        }
        if (self.stables.get(name)) |st| {
            if (st.ncols != cols.len or st.ntags != tags.len) return error.SchemaMismatch;
            return;
        }
        const st = try self.gpa.create(Stable);
        errdefer self.gpa.destroy(st);
        const owned = try self.gpa.dupe(u8, name);
        errdefer self.gpa.free(owned);
        st.* = .{ .name = owned, .ncols = @intCast(cols.len), .ntags = @intCast(tags.len) };
        for (cols, 0..) |c, i| {
            @memcpy(st.col_names[i][0..c.len], c);
            st.col_lens[i] = @intCast(c.len);
        }
        for (tags, 0..) |g, i| {
            @memcpy(st.tag_names[i][0..g.len], g);
            st.tag_lens[i] = @intCast(g.len);
        }
        try self.stables.put(self.gpa, owned, st);
        log.info("引擎：建超级表 {s}（{d} 列 × {d} tag）", .{ name, cols.len, tags.len });
    }

    /// 第57轮（超级表）：子表名 = `<stable>#<fnv1a32(tag 值)>`（确定性，快照重放不必存名字）
    pub fn childName(gpa: std.mem.Allocator, stable: []const u8, vals: []const []const u8) ![]u8 {
        var h = zzig.hash.Fnv1a32.init();
        h.update(stable);
        for (vals) |v| {
            h.update(&[_]u8{0x1f});
            h.update(v);
        }
        return std.fmt.allocPrint(gpa, "{s}#{x:0>8}", .{ stable, h.final() });
    }

    /// 第57轮（超级表）：按 tag 值找到（或新建）子表；返回子表（普通多列表，hidden=true）
    pub fn ensureChild(self: *Engine, st: *Stable, vals: []const []const u8) !*Table {
        if (vals.len != st.ntags) return error.BadTagCount;
        for (vals) |v| {
            if (v.len > max_tag_len) return error.BadTagValue;
        }
        // 第59轮：先查子表哈希索引（O(1)）—— 命中直接拿已登记的子表（原来线性扫 children + 比表名）
        var kbuf: [max_tags * (max_tag_len + 1)]u8 = undefined;
        const key = childKeyBuf(&kbuf, vals);
        if (st.child_index.get(key)) |ci| {
            if (ci < st.children.items.len) {
                const c = &st.children.items[ci];
                return try self.findOrCreateTable(c.table);
            }
        }
        const name = try childName(self.gpa, st.name, vals);
        var name_owned = true;
        defer if (name_owned) self.gpa.free(name);
        const t = try self.findOrCreateTable(name);
        if (!t.has_schema) {
            t.ncols = st.ncols;
            t.has_schema = true;
            var i: usize = 0;
            while (i < st.ncols) : (i += 1) {
                const cn = st.colName(i);
                @memcpy(t.col_names[i][0..cn.len], cn);
                t.col_lens[i] = @intCast(cn.len);
            }
            t.gen += 1;
        } else if (t.ncols != st.ncols) {
            log.err("引擎：子表列数冲突 —— 超级表 {s} 声明 {d} 列，子表 {s} 已是 {d} 列", .{ st.name, st.ncols, t.name, t.ncols });
            return error.SchemaMismatch;
        }
        t.hidden = true;
        var ch: Child = .{ .table = name };
        var k: usize = 0;
        while (k < vals.len and k < max_tags) : (k += 1) {
            @memcpy(ch.tags[k][0..vals[k].len], vals[k]);
            ch.tag_lens[k] = @intCast(vals[k].len);
        }
        // 第59轮：children 追加与索引登记必须成对（索引键内存归 map）
        const idx: u32 = @intCast(st.children.items.len);
        const key_owned = try self.gpa.dupe(u8, key);
        st.children.append(self.gpa, ch) catch |e| {
            self.gpa.free(key_owned);
            return e;
        };
        st.child_index.put(self.gpa, key_owned, idx) catch |e| {
            self.gpa.free(key_owned);
            _ = st.children.pop();
            return e;
        };
        name_owned = false; // 所有权已交给 Child
        return t;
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

    /// 第56轮（多列 schema）：建表 / 声明列（幂等；已声明过且列数不同则报错）
    pub fn createTable(self: *Engine, name: []const u8, cols: []const []const u8) !void {
        if (name.len == 0 or name.len > max_table_name) return error.BadTableName;
        if (cols.len == 0 or cols.len > max_cols) return error.BadSchema;
        for (cols) |c| {
            if (c.len == 0 or c.len > max_col_name) return error.BadSchema;
        }
        const t = try self.findOrCreateTable(name);
        if (t.has_schema) {
            if (t.ncols != cols.len) return error.SchemaMismatch;
            return;
        }
        t.ncols = @intCast(cols.len);
        t.has_schema = true;
        for (cols, 0..) |nm, i| {
            @memcpy(t.col_names[i][0..nm.len], nm);
            t.col_lens[i] = @intCast(nm.len);
        }
        t.gen += 1;
        log.info("引擎：建表 {s}（{d} 列）", .{ name, cols.len });
    }

    /// 第45轮（TTL / 保留期）：删掉表内 `ts < cutoff` 的点，返回删掉的点数；表不存在返回 null
    pub fn dropBefore(self: *Engine, table: []const u8, cutoff: i64) ?usize {
        const t = self.tables.get(table) orelse return null;
        var removed: usize = 0;
        // 第49轮（SST）：先处理段 —— 整段过期删文件；部分过期把未过期的点读回内存再走内存路径剪
        // 第50轮：流式读（不整段进内存），先攒到缓冲再插：读不完整就保留该段不删（否则已插的点会与段重复）
        if (t.segments.items.len > 0) {
            var keep_pts: std.ArrayList(Point) = .empty;
            defer keep_pts.deinit(self.gpa);
            var keep_cols: [max_cols - 1]std.ArrayList(f64) = .{ .empty, .empty, .empty };
            defer for (&keep_cols) |*kc| kc.deinit(self.gpa);
            var i: usize = 0;
            var keep: usize = 0;
            while (i < t.segments.items.len) : (i += 1) {
                const sg = t.segments.items[i];
                if (sg.max_ts < cutoff) {
                    if (self.io) |io| {
                        zzig.fsio.deleteFile(io, sg.path) catch |e| switch (e) {
                            error.FileNotFound => {},
                            else => log.warn("TTL：删段文件失败 {s}（{d} 点）：{s}", .{ sg.path, sg.points, @errorName(e) }),
                        };
                    }
                    removed += sg.points;
                    self.gpa.free(sg.path);
                    continue;
                }
                if (sg.min_ts < cutoff) {
                    keep_pts.clearRetainingCapacity();
                    for (&keep_cols) |*kc| kc.clearRetainingCapacity();
                    var rd = self.segmentReader(&sg, 0xffff) orelse {
                        // 打开失败（已 warn）：保留段元数据（数据不丢）
                        t.segments.items[keep] = sg;
                        keep += 1;
                        continue;
                    };
                    var gather_ok = true;
                    while (rd.next()) |fr| {
                        for (0..fr.len) |k| {
                            const ts = fr.ts[k];
                            if (ts < cutoff) continue;
                            keep_pts.append(self.gpa, .{ .ts = ts, .value = fr.value(0, k) }) catch |e| {
                                log.err("TTL：段 {s} 读回缓冲分配失败（已收 {d} 点）：{s}", .{ sg.path, keep_pts.items.len, @errorName(e) });
                                gather_ok = false;
                                break;
                            };
                            if (t.ncols > 1 and gather_ok) {
                                var ci: usize = 0;
                                while (ci < t.ncols - 1) : (ci += 1) {
                                    keep_cols[ci].append(self.gpa, fr.value(@intCast(ci + 1), k)) catch |e| {
                                        log.err("TTL：段 {s} 读回列缓冲分配失败：{s}", .{ sg.path, @errorName(e) });
                                        gather_ok = false;
                                        break;
                                    };
                                }
                            }
                            if (!gather_ok) break;
                        }
                        if (!gather_ok) break;
                    }
                    const intact = gather_ok and rd.intact();
                    rd.deinit();
                    if (!intact) {
                        log.warn("TTL：段 {s}（{d} 点）读取不完整，保留该段不删（数据不丢）", .{ sg.path, sg.points });
                        t.segments.items[keep] = sg;
                        keep += 1;
                        continue;
                    }
                    if (self.io) |io| {
                        zzig.fsio.deleteFile(io, sg.path) catch |e| switch (e) {
                            error.FileNotFound => {},
                            else => log.warn("TTL：删段文件失败 {s}（{d} 点）：{s}", .{ sg.path, sg.points, @errorName(e) }),
                        };
                    }
                    self.gpa.free(sg.path);
                    removed += sg.points - keep_pts.items.len;
                    for (keep_pts.items, 0..) |p, k| {
                        var one: [max_cols - 1]f64 = .{ 0, 0, 0 };
                        var ci: usize = 0;
                        while (ci < t.ncols - 1 and ci < max_cols - 1) : (ci += 1) {
                            if (k < keep_cols[ci].items.len) one[ci] = keep_cols[ci].items[k];
                        }
                        t.insertPoint(self.block_gpa, p, one) catch |e| {
                            log.err("TTL：段读回内存失败表 {s}（ts={d}）：{s}", .{ table, p.ts, @errorName(e) });
                            break;
                        };
                    }
                    continue;
                }
                t.segments.items[keep] = sg;
                keep += 1;
            }
            t.segments.shrinkRetainingCapacity(keep);
        }
        const n = t.dropBeforeInTable(self.block_gpa, cutoff);
        removed += n;
        if (removed > 0) {
            t.gen += 1;
            log.info("引擎：TTL 删除 {s} ts<{d} 共 {d} 点（内存余 {d} 点，段 {d} 个）", .{ table, cutoff, removed, t.row_count, t.segments.items.len });
        }
        return removed;
    }

    /// 第50轮：把表内最前面的 `nblocks` 个整块编码成一个段（**不动内存**）。并发的写入由 `gen` 守住。
    fn encodeSegmentBlocks(self: *Engine, table: []const u8, t: *Table, nblocks: usize) !PreparedSegment {
        _ = table;
        var prep: PreparedSegment = .{ .gen = t.gen };
        errdefer prep.deinit(self.gpa);
        if (nblocks == 0) return prep;
        // 第58轮（列式 SST）：第一遍数非空块（写头里的 nframes / 目录长度要用）
        var nframes: usize = 0;
        {
            var it0 = t.iterFrom(0);
            var got0: usize = 0;
            while (got0 < nblocks) : (got0 += 1) {
                const b = it0.next() orelse break;
                if (b.len == 0) continue;
                nframes += 1;
            }
        }
        if (nframes == 0) return prep;
        const ncols: usize = t.ncols;
        const slots: usize = 1 + ncols;
        const entry_size: usize = 12 + slots * 12;
        const hdr_size: usize = 20;
        const stats_size: usize = seg_stat_hdr + ncols * seg_stat_bytes;
        // 第64轮：段级摘要区之后、帧目录之前 —— 每帧一份列摘要（窗口聚合下推）
        const fstat_size: usize = frame_stat_hdr + ncols * frame_stat_col;
        const fstats_off: usize = hdr_size + stats_size;
        const dir_off: usize = fstats_off + nframes * fstat_size;
        const data_start: usize = dir_off + nframes * entry_size;
        try prep.buf.resize(self.gpa, data_start);
        @memset(prep.buf.items, 0);
        @memcpy(prep.buf.items[0..8], segment_magic_v5); // 第73轮：v5（值列子块）
        prep.buf.items[8] = @intCast(ncols);
        std.mem.writeInt(u32, prep.buf.items[12..16], @intCast(nframes), .little);

        var min_ts: i64 = std.math.maxInt(i64);
        var max_ts: i64 = std.math.minInt(i64);
        var points: usize = 0;
        var frame_i: usize = 0;
        // 第63轮：编码时顺带累加每列的整段摘要（写进段头后的摘要区）
        var seg_stat: [max_cols]BlockStat = @splat(.{});
        var ts_buf: std.ArrayList(i64) = .empty;
        defer ts_buf.deinit(self.gpa);
        var col_buf: std.ArrayList(f64) = .empty;
        defer col_buf.deinit(self.gpa);
        var blob: std.ArrayList(u8) = .empty;
        defer blob.deinit(self.gpa);
        var it = t.iterFrom(0);
        var got: usize = 0;
        while (got < nblocks) : (got += 1) {
            const b = it.next() orelse break;
            if (b.len == 0) continue;
            ts_buf.clearRetainingCapacity();
            try ts_buf.ensureTotalCapacity(self.gpa, b.len);
            for (b.pts[0..b.len]) |p| ts_buf.appendAssumeCapacity(p.ts);
            const eoff = dir_off + frame_i * entry_size;
            const foff = fstats_off + frame_i * fstat_size;
            std.mem.writeInt(i64, prep.buf.items[eoff..][0..8], b.firstTs(), .little);
            std.mem.writeInt(u32, prep.buf.items[eoff + 8 ..][0..4], @intCast(b.len), .little);
            std.mem.writeInt(i64, prep.buf.items[foff..][0..8], b.lastTs(), .little); // 帧摘要区第 0 项 = 帧末 ts
            var slot: usize = 0;
            while (slot < slots) : (slot += 1) {
                blob.clearRetainingCapacity();
                if (slot == 0) {
                    try encodeTsBlob(self.gpa, &blob, ts_buf.items);
                } else {
                    const c: usize = slot - 1;
                    col_buf.clearRetainingCapacity();
                    try col_buf.ensureTotalCapacity(self.gpa, b.len);
                    var k: usize = 0;
                    while (k < b.len) : (k += 1) col_buf.appendAssumeCapacity(b.valAt(@intCast(c), k));
                    // 第63轮：顺手累加该列的全段摘要（sum/min/max/count）
                    if (col_buf.items.len > 0) {
                        var mn = col_buf.items[0];
                        var mx = mn;
                        var sm: f64 = 0;
                        for (col_buf.items) |v| {
                            sm += v;
                            if (v < mn) mn = v;
                            if (v > mx) mx = v;
                        }
                        if (seg_stat[c].count == 0) {
                            seg_stat[c].min = mn;
                            seg_stat[c].max = mx;
                        } else {
                            if (mn < seg_stat[c].min) seg_stat[c].min = mn;
                            if (mx > seg_stat[c].max) seg_stat[c].max = mx;
                        }
                        seg_stat[c].sum += sm;
                        seg_stat[c].count += col_buf.items.len;
                        // 第64轮：同一份统计顺手写一份到该帧的帧摘要（窗口聚合下推时免解码该帧）
                        const cso = foff + frame_stat_hdr + c * frame_stat_col;
                        std.mem.writeInt(u64, prep.buf.items[cso..][0..8], @bitCast(sm), .little);
                        std.mem.writeInt(u64, prep.buf.items[cso + 8 ..][0..8], @bitCast(mn), .little);
                        std.mem.writeInt(u64, prep.buf.items[cso + 16 ..][0..8], @bitCast(mx), .little);
                    }
                    // 第73轮：够长就按 64 点子块切分（每块独立编码 + 子块摘要）→ 跨桶帧只解边界子块
                    if (col_buf.items.len > sub_pts)
                        try encodeValBlobChunked(self.gpa, &blob, col_buf.items)
                    else
                        try encodeValBlob(self.gpa, &blob, col_buf.items);
                }
                const off: u64 = prep.buf.items.len;
                const so = eoff + 12 + slot * 12;
                std.mem.writeInt(u64, prep.buf.items[so..][0..8], off, .little);
                std.mem.writeInt(u32, prep.buf.items[so + 8 ..][0..4], @intCast(blob.items.len), .little);
                try prep.buf.appendSlice(self.gpa, blob.items);
            }
            if (b.firstTs() < min_ts) min_ts = b.firstTs();
            if (b.lastTs() > max_ts) max_ts = b.lastTs();
            points += b.len;
            frame_i += 1;
        }
        if (frame_i == 0) {
            prep.buf.clearRetainingCapacity();
            return prep;
        }
        // 第63轮：把列级摘要写进头后面的摘要区（每列 32 字节：count u64 / sum f64 / min f64 / max f64）
        {
            // 第63轮：摘要区第 0 个字段是整文件长度（读摘要前用来校验文件是否完整）
            std.mem.writeInt(u64, prep.buf.items[hdr_size..][0..8], @intCast(prep.buf.items.len), .little);
            var ci: usize = 0;
            while (ci < ncols) : (ci += 1) {
                const so = hdr_size + seg_stat_hdr + ci * seg_stat_bytes;
                std.mem.writeInt(u64, prep.buf.items[so..][0..8], @intCast(seg_stat[ci].count), .little);
                std.mem.writeInt(u64, prep.buf.items[so + 8 ..][0..8], @bitCast(seg_stat[ci].sum), .little);
                std.mem.writeInt(u64, prep.buf.items[so + 16 ..][0..8], @bitCast(seg_stat[ci].min), .little);
                std.mem.writeInt(u64, prep.buf.items[so + 24 ..][0..8], @bitCast(seg_stat[ci].max), .little);
            }
        }
        prep.min_ts = min_ts;
        prep.max_ts = max_ts;
        prep.points = points;
        prep.blocks = frame_i;
        return prep;
    }

    /// 第49轮语义（FLUSH_SST）：把「最后一点 < cutoff」的连续前缀整块编码成段（不改内存）。
    /// 返回 null = 表不存在；`blocks == 0` = 没有可落的块。
    pub fn prepareSegmentBefore(self: *Engine, table: []const u8, cutoff: i64) !?PreparedSegment {
        const t = self.tables.get(table) orelse return null;
        var n: usize = 0;
        var it = t.iterFrom(0);
        while (it.next()) |b| {
            if (b.len == 0) continue;
            if (b.lastTs() >= cutoff) break;
            n += 1;
        }
        return try self.encodeSegmentBlocks(table, t, n);
    }

    /// 第50轮（自动落盘）：表尾保留 `keep_blocks` 个块在内存（保证顺序追加仍在尾块进行），
    /// 把最前面至多 `max_blocks` 个块编码成段。返回 null = 表不存在。
    pub fn prepareSegmentKeepLast(self: *Engine, table: []const u8, keep_blocks: usize, max_blocks: usize) !?PreparedSegment {
        const t = self.tables.get(table) orelse return null;
        if (t.n_blocks <= keep_blocks) return .{ .gen = t.gen };
        var n = t.n_blocks - keep_blocks;
        if (n > max_blocks) n = max_blocks;
        return try self.encodeSegmentBlocks(table, t, n);
    }

    /// 第50轮：把准备好的段写到 `<dir>/<table>.<min_ts>.<seq>.sst`（建目录 + 写入 + fsync）。
    /// **不要在持节点锁时调用**（fsync 可能几十毫秒）。返回路径（调用方 gpa 分配，交给 commitSegment 接管）。
    /// 第52轮：文件名带 `seq`（引擎单调序号）—— 光用 min_ts 的话，删表重建再落盘会撞名覆盖旧文件。
    pub fn writeSegmentFile(gpa: std.mem.Allocator, io: std.Io, dir: []const u8, table: []const u8, seq: u64, prep: *const PreparedSegment) ![]u8 {
        const path = try std.fmt.allocPrint(gpa, "{s}/{s}.{d}.{d}.sst", .{ dir, table, prep.min_ts, seq });
        errdefer gpa.free(path);
        zzig.fsio.makePath(io, dir) catch |e| {
            log.warn("SST 落盘：建目录 {s}（表 {s}）失败：{s}", .{ dir, table, @errorName(e) });
            return e;
        };
        zzig.fsio.writeFileDurable(io, gpa, path, prep.buf.items) catch |e| {
            log.warn("SST 落盘失败：表 {s} 写入 {s}（{d} 字节）出错：{s}", .{ table, path, prep.buf.items.len, @errorName(e) });
            return e;
        };
        return path;
    }

    /// 第50轮：段文件已落盘 → 登记段元数据 + 摘掉写进段的那几个块。
    /// `path` 的所有权**总是**被接管（成功→存进 segments；失败→删文件并释放）。
    /// 期间表被改过（`gen` 变了）→ 放弃（内存不动、文件删掉），返回 false。
    pub fn commitSegment(self: *Engine, table: []const u8, prep: *PreparedSegment, path: []u8) bool {
        const t = self.tables.get(table) orelse {
            if (self.io) |io| zzig.fsio.deleteFile(io, path) catch {};
            self.gpa.free(path);
            return false;
        };
        if (t.gen != prep.gen) {
            log.warn("SST 落盘放弃：表 {s} 在写盘期间被修改（gen {d}→{d}，{d} 块/{d} 点未摘除），下轮重试", .{ table, prep.gen, t.gen, prep.blocks, prep.points });
            if (self.io) |io| {
                zzig.fsio.deleteFile(io, path) catch |e| {
                    log.warn("SST 落盘放弃：删段文件 {s} 失败：{s}", .{ path, @errorName(e) });
                };
            }
            self.gpa.free(path);
            return false;
        }
        t.segments.append(self.gpa, .{
            .path = path,
            .min_ts = prep.min_ts,
            .max_ts = prep.max_ts,
            .points = prep.points,
        }) catch |e| {
            // 登记失败：内存数据未动，把刚写的文件删掉（否则留个没人认的孤儿文件）
            log.err("SST 落盘失败：表 {s} 登记段 {s}（{d} 点）出错：{s}", .{ table, path, prep.points, @errorName(e) });
            if (self.io) |io| zzig.fsio.deleteFile(io, path) catch {};
            self.gpa.free(path);
            return false;
        };
        const removed = t.evictFirstBlocks(self.block_gpa, prep.blocks);
        if (removed != prep.points) {
            log.warn("SST 落盘：表 {s} 摘除 {d} 点与段内 {d} 点不一致（段 {s}）", .{ table, removed, prep.points, path });
        }
        t.gen += 1;
        log.info("SST 落盘：表 {s} → {s}（{d} 块 / {d} 点 / {d} 字节；内存余 {d} 点，段 {d} 个）", .{
            table, path, prep.blocks, prep.points, prep.buf.items.len, t.row_count, t.segments.items.len,
        });
        return true;
    }

    /// 第49轮（SST 落盘）：把表内「最后一点 < cutoff」的整块写成一个段文件并从内存移除。
    /// 返回落盘点数（null = 表不存在；0 = 没有可落的块）。写盘失败直接返回错误（内存不动）。
    pub fn flushToSegment(self: *Engine, table: []const u8, cutoff: i64) !?usize {
        const io = self.io orelse return error.NoIo;
        const dir = self.sst_dir orelse return error.NoSstDir;
        var prep = (try self.prepareSegmentBefore(table, cutoff)) orelse return null;
        defer prep.deinit(self.gpa);
        if (prep.blocks == 0) return 0;
        const path = try writeSegmentFile(self.gpa, io, dir, table, self.nextSegSeq(), &prep);
        if (!self.commitSegment(table, &prep, path)) return error.SegmentCommitFailed;
        return prep.points;
    }

    /// 第50轮（段查询流式化）：打开一个段的流式读取器（失败只 warn 并返回 null —— 跳过该段）。
    fn segmentReader(self: *const Engine, seg: *const Segment, want: u16) ?SegReader {
        const io = self.io orelse {
            log.warn("SST 读取：引擎 IO 未初始化（段 {s}，{d} 点）—— 跳过该段", .{ seg.path, seg.points });
            return null;
        };
        const file = zzig.fsio.cwd().openFile(io, seg.path, .{}) catch |e| {
            log.warn("SST 读取失败：打开段 {s}（{d} 点，{d}..{d}）：{s}", .{ seg.path, seg.points, seg.min_ts, seg.max_ts, @errorName(e) });
            return null;
        };
        var hdr: [20]u8 = undefined;
        if (readFileExact(io, file, &hdr, seg.path, "段头") != hdr.len) {
            log.warn("SST 段截断：{s}（头 {d} 字节没读满，{d} 点）", .{ seg.path, hdr.len, seg.points });
            file.close(io);
            return null;
        }
        const is_v2 = std.mem.eql(u8, hdr[0..8], segment_magic_v2);
        const is_v3 = std.mem.eql(u8, hdr[0..8], segment_magic_v3);
        const is_v4 = std.mem.eql(u8, hdr[0..8], segment_magic_v4);
        const is_v5 = std.mem.eql(u8, hdr[0..8], segment_magic_v5); // 第73轮
        if (is_v2 or is_v3 or is_v4 or is_v5) {
            // 第58轮（列式 SST）：按列区域 + 逐列编码（第63轮：v3 头后多一段列级摘要）
            const ncols = hdr[8];
            if (ncols == 0 or ncols > max_cols) {
                log.warn("SST 列式段格式非法：{s}（ncols={d}，{d} 点）", .{ seg.path, ncols, seg.points });
                file.close(io);
                return null;
            }
            const nframes = std.mem.readInt(u32, hdr[12..16], .little);
            if (is_v3 or is_v4 or is_v5) {
                // 跳过摘要区（8 字节 file_len + ncols × 32 字节）；读目录是顺序读，必须先吃掉这段
                var skip: [seg_stat_hdr + max_cols * seg_stat_bytes]u8 = undefined;
                const slen: usize = seg_stat_hdr + @as(usize, ncols) * seg_stat_bytes;
                if (readFileExact(io, file, skip[0..slen], seg.path, "段摘要") != slen) {
                    log.warn("SST v3 段截断：{s}（摘要 {d} 字节没读满，{d} 点）", .{ seg.path, slen, seg.points });
                    file.close(io);
                    return null;
                }
            }
            var rd = ColumnSegmentReader{
                .eng = self,
                .io = io,
                .file = file,
                .path = seg.path,
                .ncols = ncols,
                .nframes = nframes,
                .want = want,
                .entry_size = 12 + (1 + @as(usize, ncols)) * 12,
            };
            if (is_v4 or is_v5) {
                // 第64轮：v4 在段级摘要区之后紧跟帧摘要区（每帧 max_ts + 每列 sum/min/max）；v5 同布局
                const fsz: usize = frame_stat_hdr + @as(usize, ncols) * frame_stat_col;
                const flen: usize = @as(usize, nframes) * fsz;
                if (flen > (1 << 26)) {
                    log.warn("SST v4 帧摘要过大：{s}（nframes={d}，{d} 字节）—— 拒绝读取", .{ seg.path, nframes, flen });
                    rd.deinit();
                    return null;
                }
                rd.frame_stats.resize(self.gpa, flen) catch |e| {
                    log.err("SST v4 读取失败：{s} 帧摘要分配 {d} 字节出错：{s}", .{ seg.path, flen, @errorName(e) });
                    rd.deinit();
                    return null;
                };
                if (flen > 0 and readFileExact(io, file, rd.frame_stats.items, seg.path, "帧摘要") != flen) {
                    log.warn("SST v4 段截断：{s}（帧摘要 {d} 字节没读满，{d} 点）", .{ seg.path, flen, seg.points });
                    rd.deinit();
                    return null;
                }
            }
            const dir_len: usize = @as(usize, nframes) * rd.entry_size;
            if (dir_len > (1 << 28)) {
                log.warn("SST v2 目录过大：{s}（nframes={d}，{d} 字节）—— 拒绝读取", .{ seg.path, nframes, dir_len });
                rd.deinit();
                return null;
            }
            rd.dir.resize(self.gpa, dir_len) catch |e| {
                log.err("SST v2 读取失败：{s} 目录分配 {d} 字节出错：{s}", .{ seg.path, dir_len, @errorName(e) });
                rd.deinit();
                return null;
            };
            if (dir_len > 0 and readFileExact(io, file, rd.dir.items, seg.path, "段目录") != dir_len) {
                log.warn("SST v2 段截断：{s}（目录 {d} 字节没读满，{d} 点）", .{ seg.path, dir_len, seg.points });
                rd.deinit();
                return null;
            }
            return .{ .v2 = rd };
        }
        if (!std.mem.eql(u8, hdr[0..8], segment_magic)) {
            log.warn("SST 段格式非法：{s}（魔数不匹配，{d} 点）", .{ seg.path, seg.points });
            file.close(io);
            return null;
        }
        var rd = SegmentReader{ .eng = self, .io = io, .file = file, .path = seg.path };
        rd.frames_left = std.mem.readInt(u32, hdr[8..12], .little);
        return .{ .v1 = rd };
    }

    /// 第45轮：删整张表（表不存在返回 false）
    /// 第50轮：段文件一并删除（原来只放元数据、文件残留在 sst 目录里）
    pub fn dropTable(self: *Engine, name: []const u8) bool {
        // 第57轮（超级表）：删超级表 → 先递归删它的所有子表，再删定义
        if (self.stables.fetchRemove(name)) |kv| {
            const st = kv.value;
            for (st.children.items) |c| {
                _ = self.dropTable(c.table);
            }
            for (st.children.items) |c| self.gpa.free(c.table);
            st.children.deinit(self.gpa);
            {
                var kit = st.child_index.keyIterator();
                while (kit.next()) |k| self.gpa.free(k.*);
                st.child_index.deinit(self.gpa);
            }
            self.gpa.free(st.name);
            self.gpa.destroy(st);
            log.info("引擎：删超级表 {s}（子表一并删除）", .{name});
            return true;
        }
        const t = self.tables.get(name) orelse return false;
        _ = self.tables.remove(t.name);
        for (self.order.items, 0..) |ot, i| {
            if (ot == t) {
                _ = self.order.orderedRemove(i);
                break;
            }
        }
        const dropped = t.row_count;
        if (t.segments.items.len > 0) {
            if (self.io) |io| {
                for (t.segments.items) |sg| {
                    zzig.fsio.deleteFile(io, sg.path) catch |e| switch (e) {
                        // 第52轮：文件已不在（快照重放时文件就缺 / 已被清）不算错
                        error.FileNotFound => {},
                        else => log.warn("删表 {s}：删段文件 {s}（{d} 点）失败（文件残留需人工清理）：{s}", .{ name, sg.path, sg.points, @errorName(e) }),
                    };
                }
            } else {
                log.warn("删表 {s}：引擎 IO 未初始化，{d} 个段文件残留未删（{s}…）", .{ name, t.segments.items.len, t.segments.items[0].path });
            }
        }
        t.deinitTable(self.gpa, self.block_gpa);
        self.gpa.destroy(t);
        log.info("引擎：删表 {s}（释放 {d} 点，当前 {d} 张表）", .{ name, dropped, self.order.items.len });
        return true;
    }

    /// 第49轮：批量写入帧（op2/op3/op4）解出的头信息
    const BatchFrame = struct {
        table: []const u8,
        count: u32,
        ascending: bool,
    };

    /// 第56轮（多列）：宽帧（op_insert_wide）解出的头信息
    const WideFrame = struct {
        table: []const u8,
        ncols: u8,
        count: u32,
        ascending: bool,
    };

    /// 第56/57轮：宽写入的公共尾段解码（`[u8 ncols][u32 count][ts×n][col0..×n]`，从 `pos_in` 开始）
    const WideTail = struct { ncols: u8, count: u32, ascending: bool };

    fn decodeWideTail(
        gpa: std.mem.Allocator,
        data: []const u8,
        pos_in: usize,
        ts: *std.ArrayList(i64),
        vals: *[max_cols]std.ArrayList(f64),
    ) !WideTail {
        var pos = pos_in;
        if (data.len < pos + 5) return error.Truncated;
        const ncols = data[pos];
        pos += 1;
        if (ncols == 0 or ncols > max_cols) return error.BadCommand;
        const count = std.mem.readInt(u32, data[pos..][0..4], .little);
        pos += 4;
        if (count == 0 or count > max_batch_rows) return error.BadCommand;
        const need = pos + @as(usize, count) * 8 * (@as(usize, ncols) + 1);
        if (data.len != need) return error.BadCommand;
        try ts.resize(gpa, count);
        var ascending = true;
        var prev: i64 = 0;
        var i: u32 = 0;
        while (i < count) : (i += 1) {
            const t = std.mem.readInt(i64, data[pos + @as(usize, i) * 8 ..][0..8], .little);
            if (i > 0 and t < prev) ascending = false;
            prev = t;
            ts.items[i] = t;
        }
        pos += @as(usize, count) * 8;
        var c: usize = 0;
        while (c < ncols) : (c += 1) {
            try vals[c].resize(gpa, count);
            var k: u32 = 0;
            while (k < count) : (k += 1) {
                const v: f64 = @bitCast(std.mem.readInt(u64, data[pos + @as(usize, k) * 8 ..][0..8], .little));
                if (!std.math.isFinite(v)) return error.BadValue;
                vals[c].items[k] = v;
            }
            pos += @as(usize, count) * 8;
        }
        return .{ .ncols = ncols, .count = count, .ascending = ascending };
    }

    /// 第56轮（多列）：把 `op_insert_wide` 解成列主序的 ts + 各列值（不清空入参的旧内容，先 clear）
    fn decodeWideFrame(
        gpa: std.mem.Allocator,
        data: []const u8,
        ts: *std.ArrayList(i64),
        vals: *[max_cols]std.ArrayList(f64),
    ) !WideFrame {
        if (data.len < 8 or data[0] != op_insert_wide) return error.BadCommand;
        const nl = std.mem.readInt(u16, data[1..3], .little);
        if (nl == 0 or nl > max_table_name) return error.BadCommand;
        const name = data[3 .. 3 + nl];
        const wt = try decodeWideTail(gpa, data, 3 + @as(usize, nl), ts, vals);
        return .{ .table = name, .ncols = wt.ncols, .count = wt.count, .ascending = wt.ascending };
    }

    /// 第49轮：把批量写入帧（op2 / op3 / op4）解成点往 `out` 追写（不清空 out）。
    /// applyCommand 与段文件回放共用同一套解码（否则两份逻辑容易跑偏）。
    fn decodeBatchFrame(gpa: std.mem.Allocator, data: []const u8, out: *std.ArrayList(Point)) !BatchFrame {
        if (data.len < 1) return error.BadCommand;
        switch (data[0]) {
            op_insert_batch => {
                if (data.len < 7) return error.Truncated;
                const nl = std.mem.readInt(u16, data[1..3], .little);
                if (nl == 0 or nl > max_table_name) return error.BadCommand;
                const hdr = 3 + @as(usize, nl) + 4;
                if (data.len < hdr) return error.Truncated;
                const name = data[3 .. 3 + nl];
                const count = std.mem.readInt(u32, data[3 + nl ..][0..4], .little);
                const need = hdr + @as(usize, count) * 16;
                if (count == 0 or count > max_batch_rows or data.len != need) return error.BadCommand;
                try out.ensureUnusedCapacity(gpa, count);
                var ascending = true;
                var prev: i64 = 0;
                var i: u32 = 0;
                while (i < count) : (i += 1) {
                    const ts = std.mem.readInt(i64, data[hdr + i * 16 ..][0..8], .little);
                    const value: f64 = @bitCast(std.mem.readInt(u64, data[hdr + i * 16 + 8 ..][0..8], .little));
                    if (!std.math.isFinite(value)) return error.BadValue;
                    if (i > 0 and ts < prev) ascending = false;
                    prev = ts;
                    out.appendAssumeCapacity(.{ .ts = ts, .value = value });
                }
                return .{ .table = name, .count = count, .ascending = ascending };
            },
            op_insert_batch_step => {
                // 第43轮：等步长时间戳 —— [3][u16 nl][name][u32 count][i64 ts0][i64 step][f64 × count]
                if (data.len < 7) return error.Truncated;
                const nl = std.mem.readInt(u16, data[1..3], .little);
                if (nl == 0 or nl > max_table_name) return error.BadCommand;
                const hdr = 3 + @as(usize, nl) + 4;
                if (data.len < hdr + 16) return error.Truncated;
                const name = data[3 .. 3 + nl];
                const count = std.mem.readInt(u32, data[3 + nl ..][0..4], .little);
                if (count == 0 or count > max_batch_rows) return error.BadCommand;
                if (data.len != hdr + 16 + @as(usize, count) * 8) return error.BadCommand;
                const ts0 = std.mem.readInt(i64, data[hdr..][0..8], .little);
                const step = std.mem.readInt(i64, data[hdr + 8 ..][0..8], .little);
                const last: i128 = @as(i128, ts0) + @as(i128, step) * @as(i128, count - 1);
                if (last < std.math.minInt(i64) or last > std.math.maxInt(i64)) return error.BadCommand;
                try out.ensureUnusedCapacity(gpa, count);
                const vals = data[hdr + 16 ..];
                var ts: i64 = ts0;
                var i: u32 = 0;
                while (i < count) : (i += 1) {
                    const value: f64 = @bitCast(std.mem.readInt(u64, vals[@as(usize, i) * 8 ..][0..8], .little));
                    if (!std.math.isFinite(value)) return error.BadValue;
                    out.appendAssumeCapacity(.{ .ts = ts, .value = value });
                    if (i + 1 < count) ts += step;
                }
                return .{ .table = name, .count = count, .ascending = step >= 0 };
            },
            op_insert_batch_packed => {
                // 第44轮：等步长 + 值列压缩 [4][u16 nl][name][u32 count][i64 ts0][i64 step][u8 venc][payload]
                if (data.len < 7) return error.Truncated;
                const nl = std.mem.readInt(u16, data[1..3], .little);
                if (nl == 0 or nl > max_table_name) return error.BadCommand;
                const hdr = 3 + @as(usize, nl) + 4;
                if (data.len < hdr + 17) return error.Truncated;
                const name = data[3 .. 3 + nl];
                const count = std.mem.readInt(u32, data[3 + nl ..][0..4], .little);
                if (count == 0 or count > max_batch_rows) return error.BadCommand;
                const ts0 = std.mem.readInt(i64, data[hdr..][0..8], .little);
                const step = std.mem.readInt(i64, data[hdr + 8 ..][0..8], .little);
                const last: i128 = @as(i128, ts0) + @as(i128, step) * @as(i128, count - 1);
                if (last < std.math.minInt(i64) or last > std.math.maxInt(i64)) return error.BadCommand;
                const venc = data[hdr + 16];
                const payload = data[hdr + 17 ..];
                try out.ensureUnusedCapacity(gpa, count);
                var pos: usize = 0;
                var ts: i64 = ts0;
                switch (venc) {
                    venc_xor => {
                        var prev: u64 = 0;
                        var i: u32 = 0;
                        while (i < count) : (i += 1) {
                            const bits = prev ^ try readVarint(payload, &pos);
                            const value: f64 = @bitCast(bits);
                            if (!std.math.isFinite(value)) return error.BadValue;
                            prev = bits;
                            out.appendAssumeCapacity(.{ .ts = ts, .value = value });
                            if (i + 1 < count) ts += step;
                        }
                    },
                    venc_int_delta => {
                        var acc: i64 = 0;
                        var i: u32 = 0;
                        while (i < count) : (i += 1) {
                            const d = zigzagDecode(try readVarint(payload, &pos));
                            acc = std.math.add(i64, acc, d) catch return error.BadCommand;
                            out.appendAssumeCapacity(.{ .ts = ts, .value = @floatFromInt(acc) });
                            if (i + 1 < count) ts += step;
                        }
                    },
                    else => return error.BadCommand,
                }
                if (pos != payload.len) return error.BadCommand;
                return .{ .table = name, .count = count, .ascending = step >= 0 };
            },
            else => return error.BadCommand,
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
                if (t.ncols != 1) {
                    log.err("引擎：单值写入打到了多列表 {s}（{d} 列）—— 用宽写入（INSERT ... VALUES (ts, 多值)）", .{ name, t.ncols });
                    return error.SchemaMismatch;
                }
                try t.insertPoint(self.block_gpa, .{ .ts = ts, .value = value }, .{ 0, 0, 0 });
                t.gen += 1;
            },
            op_insert_batch, op_insert_batch_step, op_insert_batch_packed => {
                // 第49轮：三个批量帧统一走 decodeBatchFrame（apply 与段文件回放共用）
                const te0 = nowNsEngine();
                self.scratch.clearRetainingCapacity();
                const bf = try decodeBatchFrame(self.gpa, data, &self.scratch);
                const te1 = nowNsEngine();
                const t = try self.findOrCreateTable(bf.table);
                if (t.ncols != 1) {
                    log.err("引擎：单列批量帧打到了多列表 {s}（{d} 列）—— 用宽写入", .{ bf.table, t.ncols });
                    return error.SchemaMismatch;
                }
                try self.applyBatchTail(t, te0, te1, bf.count, bf.ascending, null);
            },
            op_create_stable => {
                // 第57轮（超级表）：建超级表（幂等；列数/tag 数冲突 → SchemaMismatch）
                if (data.len < 5) return error.Truncated;
                const nl = std.mem.readInt(u16, data[1..3], .little);
                if (nl == 0 or nl > max_table_name) return error.BadCommand;
                const name = data[3 .. 3 + nl];
                var pos: usize = 3 + @as(usize, nl);
                const ncols = data[pos];
                pos += 1;
                if (ncols == 0 or ncols > max_cols) return error.BadCommand;
                var cols_buf: [max_cols][]const u8 = .{ &.{}, &.{}, &.{}, &.{} };
                var ci: usize = 0;
                while (ci < ncols) : (ci += 1) {
                    if (data.len < pos + 2) return error.Truncated;
                    const cl = std.mem.readInt(u16, data[pos..][0..2], .little);
                    pos += 2;
                    if (cl == 0 or cl > max_col_name or data.len < pos + cl) return error.BadCommand;
                    cols_buf[ci] = data[pos .. pos + cl];
                    pos += cl;
                }
                if (data.len < pos + 1) return error.Truncated;
                const ntags = data[pos];
                pos += 1;
                if (ntags > max_tags) return error.BadCommand;
                var tags_buf: [max_tags][]const u8 = .{ &.{}, &.{}, &.{}, &.{} };
                var gi: usize = 0;
                while (gi < ntags) : (gi += 1) {
                    if (data.len < pos + 2) return error.Truncated;
                    const gl = std.mem.readInt(u16, data[pos..][0..2], .little);
                    pos += 2;
                    if (gl == 0 or gl > max_tag_len or data.len < pos + gl) return error.BadCommand;
                    tags_buf[gi] = data[pos .. pos + gl];
                    pos += gl;
                }
                if (pos != data.len) return error.BadCommand;
                try self.createStable(name, cols_buf[0..ncols], tags_buf[0..ntags]);
            },
            op_insert_child => {
                // 第57轮（超级表）：按 tag 值写入子表（子表不存在则建）
                const te0 = nowNsEngine();
                if (data.len < 5) return error.Truncated;
                const nl = std.mem.readInt(u16, data[1..3], .little);
                if (nl == 0 or nl > max_table_name) return error.BadCommand;
                const sname = data[3 .. 3 + nl];
                var pos: usize = 3 + @as(usize, nl);
                const ntags = data[pos];
                pos += 1;
                if (ntags > max_tags) return error.BadCommand;
                var tags_buf: [max_tags][]const u8 = .{ &.{}, &.{}, &.{}, &.{} };
                var gi: usize = 0;
                while (gi < ntags) : (gi += 1) {
                    if (data.len < pos + 2) return error.Truncated;
                    const gl = std.mem.readInt(u16, data[pos..][0..2], .little);
                    pos += 2;
                    if (gl > max_tag_len or data.len < pos + gl) return error.BadCommand;
                    tags_buf[gi] = data[pos .. pos + gl];
                    pos += gl;
                }
                self.wide_ts.clearRetainingCapacity();
                for (&self.wide_vals) |*v| v.clearRetainingCapacity();
                const wt = try decodeWideTail(self.gpa, data, pos, &self.wide_ts, &self.wide_vals);
                const te1 = nowNsEngine();
                const st = self.stables.get(sname) orelse {
                    log.err("引擎：子表写入的超级表 {s} 不存在（{d} tag / {d} 列 / {d} 行）—— 先 CREATE STABLE", .{ sname, ntags, wt.ncols, wt.count });
                    return error.SchemaMismatch;
                };
                if (ntags != st.ntags) {
                    log.err("引擎：子表写入 tag 数不匹配 —— 超级表 {s} 声明 {d} 个 tag，命令带 {d} 个", .{ sname, st.ntags, ntags });
                    return error.BadTagCount;
                }
                const t = try self.ensureChild(st, tags_buf[0..ntags]);
                try self.applyWideRows(t, wt.ncols, wt.count, wt.ascending, te0, te1);
            },
            op_child_tags => {
                // 第57轮（超级表，只在快照里）：登记子表 tag 值（幂等；子表名由 stable+tag 推出）
                if (data.len < 5) return error.Truncated;
                const nl = std.mem.readInt(u16, data[1..3], .little);
                if (nl == 0 or nl > max_table_name) return error.BadCommand;
                const sname = data[3 .. 3 + nl];
                var pos: usize = 3 + @as(usize, nl);
                const ntags = data[pos];
                pos += 1;
                if (ntags > max_tags) return error.BadCommand;
                var tags_buf: [max_tags][]const u8 = .{ &.{}, &.{}, &.{}, &.{} };
                var gi: usize = 0;
                while (gi < ntags) : (gi += 1) {
                    if (data.len < pos + 2) return error.Truncated;
                    const gl = std.mem.readInt(u16, data[pos..][0..2], .little);
                    pos += 2;
                    if (gl > max_tag_len or data.len < pos + gl) return error.BadCommand;
                    tags_buf[gi] = data[pos .. pos + gl];
                    pos += gl;
                }
                if (pos != data.len) return error.BadCommand;
                const st = self.stables.get(sname) orelse {
                    log.err("引擎：快照里的子表 tag 登记找不到超级表 {s}", .{sname});
                    return error.SchemaMismatch;
                };
                _ = try self.ensureChild(st, tags_buf[0..ntags]);
            },
            op_insert_wide => {
                // 第56轮（多列 schema）：列主序整批写入（ts + 各列值）
                const te0 = nowNsEngine();
                self.scratch.clearRetainingCapacity();
                self.wide_ts.clearRetainingCapacity();
                for (&self.wide_vals) |*v| v.clearRetainingCapacity();
                const wf = try decodeWideFrame(self.gpa, data, &self.wide_ts, &self.wide_vals);
                const te1 = nowNsEngine();
                // 第56轮（多列）：宽写入必须落在一张已声明过列的表上（不隐式建多列表）
                const t = self.tables.get(wf.table) orelse {
                    log.err("引擎：宽写入目标表 {s} 不存在（{d} 列 / {d} 行）—— 先 CREATE TABLE", .{ wf.table, wf.ncols, wf.count });
                    return error.SchemaMismatch;
                };
                if (t.ncols != wf.ncols) {
                    log.err("引擎：宽写入列数不匹配 —— 表 {s} 声明 {d} 列，命令带 {d} 列（{d} 行）", .{ wf.table, t.ncols, wf.ncols, wf.count });
                    return error.SchemaMismatch;
                }
                try self.scratch.ensureUnusedCapacity(self.gpa, wf.count);
                var i: u32 = 0;
                while (i < wf.count) : (i += 1) {
                    self.scratch.appendAssumeCapacity(.{ .ts = self.wide_ts.items[i], .value = self.wide_vals[0].items[i] });
                }
                var ex: ExtraSlices = .{ .n = if (wf.ncols > 1) wf.ncols - 1 else 0 };
                var ci: usize = 0;
                while (ci + 1 < wf.ncols) : (ci += 1) ex.v[ci] = self.wide_vals[ci + 1].items;
                try self.applyBatchTail(t, te0, te1, wf.count, wf.ascending, if (wf.ncols > 1) &ex else null);
            },
            op_create_table => {
                // 第56轮（多列 schema）：声明列（幂等；列名与已有不一致则报错）
                if (data.len < 5) return error.Truncated;
                const nl = std.mem.readInt(u16, data[1..3], .little);
                if (nl == 0 or nl > max_table_name) return error.BadCommand;
                const name = data[3 .. 3 + nl];
                var pos: usize = 3 + @as(usize, nl);
                const ncols = data[pos];
                pos += 1;
                if (ncols == 0 or ncols > max_cols) return error.BadCommand;
                var names_buf: [max_cols][]const u8 = .{ &.{}, &.{}, &.{}, &.{} };
                var ci: usize = 0;
                while (ci < ncols) : (ci += 1) {
                    if (data.len < pos + 2) return error.Truncated;
                    const cl = std.mem.readInt(u16, data[pos..][0..2], .little);
                    pos += 2;
                    if (cl == 0 or cl > max_col_name or data.len < pos + cl) return error.BadCommand;
                    names_buf[ci] = data[pos .. pos + cl];
                    pos += cl;
                }
                if (pos != data.len) return error.BadCommand;
                const t = try self.findOrCreateTable(name);
                if (t.has_schema) {
                    if (t.ncols != ncols) {
                        log.err("引擎：建表 {s} 列数冲突（已有 {d} 列，命令 {d} 列）", .{ name, t.ncols, ncols });
                        return error.SchemaMismatch;
                    }
                    return; // 已是同一份 schema（快照/日志重放幂等）
                }
                t.ncols = ncols;
                t.has_schema = true;
                ci = 0;
                while (ci < ncols) : (ci += 1) {
                    const nm = names_buf[ci];
                    @memcpy(t.col_names[ci][0..nm.len], nm);
                    t.col_lens[ci] = @intCast(nm.len);
                }
                t.gen += 1;
                log.info("引擎：建表 {s}（{d} 列）", .{ name, ncols });
            },
            op_drop_before => {
                // 第45轮（TTL）：[5][u16 nl][name][i64 cutoff] —— 删掉 ts < cutoff 的点
                if (data.len < 3) return error.Truncated;
                const nl = std.mem.readInt(u16, data[1..3], .little);
                if (nl == 0 or nl > max_table_name) return error.BadCommand;
                if (data.len != 3 + @as(usize, nl) + 8) return error.BadCommand;
                const cutoff = std.mem.readInt(i64, data[3 + nl ..][0..8], .little);
                _ = self.dropBefore(data[3 .. 3 + nl], cutoff);
            },
            op_drop_table => {
                // 第45轮：删表 [6][u16 nl][name]（表不存在为空操作）
                if (data.len < 3) return error.Truncated;
                const nl = std.mem.readInt(u16, data[1..3], .little);
                if (nl == 0 or nl > max_table_name) return error.BadCommand;
                if (data.len != 3 + @as(usize, nl)) return error.BadCommand;
                _ = self.dropTable(data[3 .. 3 + nl]);
            },
            op_register_segment => {
                // 第52轮（快照里的段清单）：只登记元数据 + 校验文件在不在，不搬数据
                if (data.len < 3) return error.Truncated;
                const nl = std.mem.readInt(u16, data[1..3], .little);
                if (nl == 0 or nl > max_table_name) return error.BadCommand;
                var pos: usize = 3 + nl;
                if (data.len < pos + 1) return error.Truncated;
                const fl: usize = data[pos];
                pos += 1;
                if (fl == 0 or pos + fl + 24 != data.len) return error.BadCommand;
                const name = data[3 .. 3 + nl];
                const fname = data[pos .. pos + fl];
                // 文件名只能是纯文件名：防快照里被注入路径（上跳/子目录）
                if (std.mem.indexOfAny(u8, fname, "/\\") != null or std.mem.indexOf(u8, fname, "..") != null) {
                    log.err("引擎：段清单文件名非法（表 {s}，{s}）—— 拒绝", .{ name, fname });
                    return error.BadCommand;
                }
                pos += fl;
                const min_ts = std.mem.readInt(i64, data[pos..][0..8], .little);
                const max_ts = std.mem.readInt(i64, data[pos + 8 ..][0..8], .little);
                const raw_points = std.mem.readInt(u64, data[pos + 16 ..][0..8], .little);
                if (min_ts > max_ts) return error.BadCommand;
                const points = std.math.cast(usize, raw_points) orelse return error.BadCommand;
                const dir = self.sst_dir orelse return error.NoSstDir;
                const t = try self.findOrCreateTable(name);
                const path = try std.fmt.allocPrint(self.gpa, "{s}/{s}", .{ dir, fname });
                errdefer self.gpa.free(path);
                if (self.io) |io| {
                    if (!zzig.fsio.exists(io, path)) {
                        log.err("引擎：段清单引用的段文件不存在（表 {s}，{d} 点，{d}..{d}）：{s} —— 该段数据缺失", .{ name, points, min_ts, max_ts, path });
                    }
                }
                try t.segments.append(self.gpa, .{
                    .path = path,
                    .min_ts = min_ts,
                    .max_ts = max_ts,
                    .points = points,
                });
                t.gen += 1;
                log.info("引擎：段清单登记 {s} ← {s}（{d} 点，{d}..{d}）", .{ name, fname, points, min_ts, max_ts });
            },
            else => return error.BadCommand,
        }
    }

    /// 批写入的公共尾段：顺序/乱序插入 + 统计埋点（单列帧与宽帧共用）
    /// 第56轮（多列）：`ex_opt` = 列 1..n 的值（单列表传 null）
    fn applyBatchTail(self: *Engine, t: *Table, te0: u64, te1: u64, count: u32, ascending: bool, ex_opt: ?*const ExtraSlices) !void {
        const pts = self.scratch.items;
        // 顺序写入主路径（整批接在表尾且本身升序）：块内 memcpy，不逐点二分
        const at_tail = if (t.maxTs()) |m| pts[0].ts >= m else true;
        if (ascending) {
            // 整批接在表尾：块内直接 memcpy
            if (at_tail) try t.appendAscending(self.block_gpa, pts, ex_opt) else try t.insertAscendingMid(self.block_gpa, pts, ex_opt);
        } else {
            var i: usize = 0;
            while (i < pts.len) : (i += 1) {
                var one: [max_cols - 1]f64 = .{ 0, 0, 0 };
                if (ex_opt) |ex| {
                    var ci: usize = 0;
                    while (ci < ex.n and ci < max_cols - 1) : (ci += 1) {
                        if (i < ex.v[ci].len) one[ci] = ex.v[ci][i];
                    }
                }
                try t.insertPoint(self.block_gpa, pts[i], one);
            }
        }
        const te2 = nowNsEngine();
        self.prof_decode_ns += te1 - te0;
        self.prof_insert_ns += te2 - te1;
        self.prof_batches += 1;
        self.prof_rows += count;
        if (ascending and at_tail) self.prof_tail += 1 else self.prof_mid += 1;
        t.gen += 1;
    }

    /// 第56/57轮：把已解码好的列主序宽帧（`wide_ts` / `wide_vals`）写进目标表（op_insert_wide 与 op_insert_child 共用）
    fn applyWideRows(self: *Engine, t: *Table, ncols: u8, count: u32, ascending: bool, te0: u64, te1: u64) !void {
        if (t.ncols != ncols) {
            log.err("引擎：宽写入列数不匹配 —— 表 {s} 声明 {d} 列，命令带 {d} 列（{d} 行）", .{ t.name, t.ncols, ncols, count });
            return error.SchemaMismatch;
        }
        try self.scratch.ensureUnusedCapacity(self.gpa, count);
        self.scratch.clearRetainingCapacity();
        var i: u32 = 0;
        while (i < count) : (i += 1) {
            self.scratch.appendAssumeCapacity(.{ .ts = self.wide_ts.items[i], .value = self.wide_vals[0].items[i] });
        }
        var ex: ExtraSlices = .{ .n = if (ncols > 1) ncols - 1 else 0 };
        var ci: usize = 0;
        while (ci + 1 < ncols) : (ci += 1) ex.v[ci] = self.wide_vals[ci + 1].items;
        try self.applyBatchTail(t, te0, te1, count, ascending, if (ncols > 1) &ex else null);
    }

    /// 时间区间 [since, until] 的聚合（第 0 列，即旧 `v` 列）；表不存在返回 null
    pub fn aggregate(self: *const Engine, table: []const u8, since: i64, until: i64) ?Aggregate {
        return self.aggregateCol(table, 0, since, until);
    }

    /// 第63轮：从 v3 段文件头读列级摘要填进 `sg` 的缓存（只读 20 + ncols×32 字节，不解码数据）。
    /// 返回 true = 读到了（v3 且 count 与段点数对得上）；false = 老格式 / 读失败 / 校验不过（调用方回退解码）。
    fn loadSegmentStatsFromDisk(self: *const Engine, sg: *Segment) bool {
        const io = self.io orelse return false;
        const file = zzig.fsio.cwd().openFile(io, sg.path, .{}) catch |e| {
            log.warn("SST 段摘要读取：打开段 {s} 失败（{d} 点）：{s}", .{ sg.path, sg.points, @errorName(e) });
            return false;
        };
        defer file.close(io);
        var hdr: [20]u8 = undefined;
        if (readFileExact(io, file, &hdr, sg.path, "段头") != hdr.len) return false;
        const is_v3s = std.mem.eql(u8, hdr[0..8], segment_magic_v3);
        const is_v4s = std.mem.eql(u8, hdr[0..8], segment_magic_v4);
        const is_v5s = std.mem.eql(u8, hdr[0..8], segment_magic_v5); // 第73轮
        if (!is_v3s and !is_v4s and !is_v5s) return false; // v1/v2：没有摘要区
        const ncols = hdr[8];
        if (ncols == 0 or ncols > max_cols) return false;
        var sbuf: [seg_stat_hdr + max_cols * seg_stat_bytes]u8 = undefined;
        const slen: usize = seg_stat_hdr + @as(usize, ncols) * seg_stat_bytes;
        if (readFileExact(io, file, sbuf[0..slen], sg.path, "段摘要") != slen) {
            log.warn("SST v3 摘要区截断：{s}（{d} 字节没读满，{d} 点）", .{ sg.path, slen, sg.points });
            return false;
        }
        // 校验 1：文件长度必须与写段时记录的一致（截断/被改的文件不信摘要，回退逐帧解码）
        const want_len = std.mem.readInt(u64, sbuf[0..8], .little);
        const fst = zzig.fsio.statFile(io, sg.path) catch return false;
        if (fst.size != want_len) {
            log.warn("SST v3 文件长度与摘要不符：{s}（实际 {d} vs 摘要 {d}）→ 忽略摘要，回退解码", .{ sg.path, fst.size, want_len });
            return false;
        }
        var tmp: [max_cols]BlockStat = @splat(.{});
        var ci: usize = 0;
        while (ci < ncols) : (ci += 1) {
            const so = seg_stat_hdr + ci * seg_stat_bytes;
            tmp[ci] = .{
                .count = @intCast(std.mem.readInt(u64, sbuf[so..][0..8], .little)),
                .sum = @bitCast(std.mem.readInt(u64, sbuf[so + 8 ..][0..8], .little)),
                .min = @bitCast(std.mem.readInt(u64, sbuf[so + 16 ..][0..8], .little)),
                .max = @bitCast(std.mem.readInt(u64, sbuf[so + 24 ..][0..8], .little)),
            };
        }
        // 校验：摘要里的点数必须等于段元数据里的点数（对不上说明文件被改/写坏了 → 不缓存，回退解码）
        if (tmp[0].count != sg.points) {
            log.warn("SST v3 摘要点数不符：{s}（摘要 {d} vs 段元数据 {d}）→ 忽略摘要，回退解码", .{ sg.path, tmp[0].count, sg.points });
            return false;
        }
        ci = 0;
        while (ci < ncols) : (ci += 1) {
            sg.stat[ci] = tmp[ci];
            sg.stat_mask |= @as(u8, 1) << @intCast(ci);
        }
        return true;
    }

    /// 第62轮（查询性能）：段级摘要（整段一遍聚合）—— 有缓存直接给，没有就解一遍算好存进 `sg`。
    /// 返回 null = 段打不开或读不完整（调用方回退到逐帧读）。
    fn segmentStat(self: *const Engine, sg: *Segment, col: u8) ?BlockStat {
        const bit: u8 = @as(u8, 1) << @intCast(col);
        if (sg.stat_mask & bit != 0) return sg.stat[col];
        // 第63轮：v3 段文件头里就带列级摘要 → 读几十字节即可（重启/冷启动也不用解码整段）
        if (self.loadSegmentStatsFromDisk(sg)) {
            if (sg.stat_mask & bit != 0) return sg.stat[col];
            return null;
        }
        var rd = self.segmentReader(sg, @as(u16, 1) | (@as(u16, 1) << @intCast(col + 1))) orelse return null;
        defer rd.deinit();
        var mn: f64 = 0;
        var mx: f64 = 0;
        var sum: f64 = 0;
        var cnt: usize = 0;
        while (rd.next()) |fr| {
            if (fr.len == 0) continue;
            const fv = fr.vals[col][0..fr.len];
            if (cnt == 0) {
                mn = fv[0];
                mx = fv[0];
            }
            for (fv) |v| {
                sum += v;
                if (v < mn) mn = v;
                if (v > mx) mx = v;
            }
            cnt += fr.len;
        }
        if (!rd.intact()) return null;
        const st: BlockStat = .{ .count = cnt, .min = mn, .max = mx, .sum = sum };
        sg.stat[col] = st;
        sg.stat_mask |= bit;
        return st;
    }

    /// 第61轮（查询性能）：把 ts 归到窗口桶 —— 桶起点 `since + floor((ts-since)/w)*w`（i128 防溢出）
    fn bucketOf(ts: i64, since: i64, window_ms: i64) ?struct { bs: i64, end: i64 } {
        const rel: i128 = @as(i128, ts) - @as(i128, since);
        const idx = @divFloor(rel, @as(i128, window_ms));
        const bs128: i128 = @as(i128, since) + idx * @as(i128, window_ms);
        const bs = std.math.cast(i64, bs128) orelse return null;
        const end128: i128 = bs128 + @as(i128, window_ms);
        return .{ .bs = bs, .end = std.math.cast(i64, end128) orelse std.math.maxInt(i64) };
    }

    /// 第56轮（多列 schema）：指定列的区间聚合；列越界/表不存在返回 null
    pub fn aggregateCol(self: *const Engine, table: []const u8, col: u8, since: i64, until: i64) ?Aggregate {
        return self.aggregateColBounds(table, col, since, until, false);
    }

    /// 第74轮（值列过滤）：数值列比较符
    pub const ValOp = enum { eq, ne, lt, le, gt, ge };

    /// 第66轮（first/last 聚合）：`need_bounds = true` 时保证 `first_val / last_val` 正确
    /// —— 段级摘要里没有首末值，这块要走解码路径（其余路径本就有值，不额外付费）
    pub fn aggregateColBounds(self: *const Engine, table: []const u8, col: u8, since: i64, until: i64, need_bounds: bool) ?Aggregate {
        const t = self.tables.get(table) orelse return null;
        if (col >= t.ncols) return null;
        var agg: Aggregate = .{ .count = 0 };
        if (t.n_blocks == 0) {
            // 第49轮：内存可能已被 SST 落盘清空 —— 还得看段
            if (t.segments.items.len == 0) return agg;
        }
        const start_bi = t.firstBlockWithMaxAtLeast(since);
        var it = t.iterFrom(start_bi);
        while (it.next()) |b| {
            if (b.len == 0) continue;
            if (b.firstTs() > until) break;
            const rows = b.slice();
            // 第62轮（查询性能）：整块都在 [since, until] 内（首点 >= since 且末点 <= until）→
            // 直接用块级摘要 O(1) 合并，**不做二分也不逐点扫**（全表聚合 = O(块数)）
            // 第68轮：需要逐点细节（stddev 平方和 / first·last 值）时不能走块级摘要
            if (!need_bounds and rows[0].ts >= since and rows[b.len - 1].ts <= until) {
                const bs = b.blockStat(col);
                if (bs.count > 0) {
                    if (agg.count == 0) {
                        agg.min = bs.min;
                        agg.max = bs.max;
                        agg.first_ts = rows[0].ts;
                        agg.first_val = b.valAt(col, 0); // 第66轮
                    } else {
                        if (bs.min < agg.min) agg.min = bs.min;
                        if (bs.max > agg.max) agg.max = bs.max;
                    }
                    agg.sum += bs.sum;
                    agg.count += bs.count;
                    agg.last_ts = rows[b.len - 1].ts;
                    agg.last_val = b.valAt(col, b.len - 1); // 第66轮
                }
                continue;
            }
            const s = lowerBound(rows, since);
            const e = upperBound(rows, until);
            if (s >= e) continue;
            if (agg.count == 0) {
                agg.min = b.valAt(col, s);
                agg.max = b.valAt(col, s);
                agg.first_ts = rows[s].ts;
                agg.first_val = b.valAt(col, s); // 第66轮
            }
            // 第61轮：内层循环用局部累加器 + @min/@max（不在每点读写结构体字段）→ 编译器可向量化
            {
                var sum: f64 = agg.sum;
                var mn: f64 = agg.min;
                var mx: f64 = agg.max;
                if (col == 0) {
                    for (rows[s..e]) |p| {
                        const v = p.value;
                        sum += v;
                        if (v < mn) mn = v;
                        if (v > mx) mx = v;
                    }
                } else {
                    const vs = b.extra.?.v[col - 1][s..e];
                    for (vs) |v| {
                        sum += v;
                        if (v < mn) mn = v;
                        if (v > mx) mx = v;
                    }
                }
                agg.sum = sum;
                agg.min = mn;
                agg.max = mx;
            }
            if (need_bounds) { // 第68轮：stddev 的平方和（只在需要时多扫一遍 → 普通聚合零成本）
                var sq: f64 = agg.sumsq;
                if (col == 0) {
                    for (rows[s..e]) |p| sq += p.value * p.value;
                } else {
                    for (b.extra.?.v[col - 1][s..e]) |v| sq += v * v;
                }
                agg.sumsq = sq;
            }
            agg.count += e - s;
            agg.last_ts = rows[e - 1].ts;
            agg.last_val = b.valAt(col, e - 1); // 第66轮
        }
        // 第49轮：段里的旧数据也要算进来（第50轮：流式读；第56轮：按帧的列主序取列）
        if (t.segments.items.len > 0) {
            for (t.segments.items) |*sg| {
                if (sg.max_ts < since or sg.min_ts > until) continue;
                // 第62轮（查询性能）：整段都在 [since, until] 内 → 用段级摘要缓存（首次解码一遍，之后 O(1)）
                // 第66轮：要 first/last 的**值**时摘要里没有 → 跳过摘要、改走解码
                if (!need_bounds and sg.min_ts >= since and sg.max_ts <= until) {
                    if (self.segmentStat(sg, col)) |bs| {
                        if (bs.count > 0) {
                            if (agg.count == 0) {
                                agg.min = bs.min;
                                agg.max = bs.max;
                                agg.first_ts = sg.min_ts;
                                agg.last_ts = sg.max_ts;
                            } else {
                                if (bs.min < agg.min) agg.min = bs.min;
                                if (bs.max > agg.max) agg.max = bs.max;
                                if (sg.min_ts < agg.first_ts) agg.first_ts = sg.min_ts;
                                if (sg.max_ts > agg.last_ts) agg.last_ts = sg.max_ts;
                            }
                            agg.sum += bs.sum;
                            agg.count += bs.count;
                        }
                        continue;
                    }
                }
                var rd = self.segmentReader(sg, @as(u16, 1) | (@as(u16, 1) << @intCast(col + 1))) orelse continue;
                defer rd.deinit();
                while (rd.next()) |fr| {
                    if (fr.len == 0) continue;
                    const fts = fr.ts[0..fr.len];
                    const fv = fr.vals[col][0..fr.len];
                    // 第61轮：帧内先二分定位 [s0, e0)（原来逐点判 ts 越界），再直接遍历值数组（无逐点 switch/分支）
                    var lo: usize = 0;
                    var hi: usize = fr.len;
                    while (lo < hi) {
                        const mid = lo + (hi - lo) / 2;
                        if (fts[mid] < since) lo = mid + 1 else hi = mid;
                    }
                    const s0 = lo;
                    var hi2: usize = fr.len;
                    while (lo < hi2) {
                        const mid = lo + (hi2 - lo) / 2;
                        if (fts[mid] <= until) lo = mid + 1 else hi2 = mid;
                    }
                    const e0 = lo;
                    if (s0 >= e0) continue;
                    const vs = fv[s0..e0];
                    const ts0 = fts[s0];
                    const ts1 = fts[e0 - 1];
                    if (agg.count == 0) {
                        agg.min = vs[0];
                        agg.max = vs[0];
                        agg.first_ts = ts0;
                        agg.last_ts = ts1;
                        agg.first_val = vs[0]; // 第66轮
                        agg.last_val = vs[vs.len - 1];
                    } else {
                        if (ts0 < agg.first_ts) {
                            agg.first_ts = ts0;
                            agg.first_val = vs[0]; // 第66轮
                        }
                        if (ts1 > agg.last_ts) {
                            agg.last_ts = ts1;
                            agg.last_val = vs[vs.len - 1];
                        }
                    }
                    var sum: f64 = agg.sum;
                    var mn: f64 = agg.min;
                    var mx: f64 = agg.max;
                    for (vs) |v| {
                        sum += v;
                        if (v < mn) mn = v;
                        if (v > mx) mx = v;
                    }
                    agg.sum = sum;
                    agg.min = mn;
                    agg.max = mx;
                    if (need_bounds) { // 第68轮
                        var sq: f64 = agg.sumsq;
                        for (vs) |v| sq += v * v;
                        agg.sumsq = sq;
                    }
                    agg.count += vs.len;
                }
            }
        }
        if (agg.count > 0) {
            agg.avg = agg.sum / @as(f64, @floatFromInt(agg.count));
            if (need_bounds) { // 第68轮：总体标准差 stddev = sqrt(E[x²] - E[x]²)（负零截断）
                const n: f64 = @floatFromInt(agg.count);
                agg.stddev = @sqrt(@max(@as(f64, 0), agg.sumsq / n - agg.avg * agg.avg));
            }
        }
        return agg;
    }

    /// 第74轮（值列过滤）：`WHERE <数值列> <比较符> <数字>` —— 单列上的若干 AND 条件（最多 4 条）
    pub const max_val_cmps: usize = 4;
    pub const ValCmp = struct { op: ValOp, rhs: f64 };
    pub const ValPred = struct {
        col: u8 = 0,
        n: u8 = 0,
        cmp: [max_val_cmps]ValCmp = undefined,

        pub fn match(self: *const ValPred, v: f64) bool {
            var i: u8 = 0;
            while (i < self.n) : (i += 1) {
                const c = self.cmp[i];
                const ok = switch (c.op) {
                    .eq => v == c.rhs,
                    .ne => v != c.rhs,
                    .lt => v < c.rhs,
                    .le => v <= c.rhs,
                    .gt => v > c.rhs,
                    .ge => v >= c.rhs,
                };
                if (!ok) return false;
            }
            return true;
        }
    };

    /// 第74轮：单点累加（按 ts 比较维护 first/last，来源可能乱序）
    fn accumulatePoint(agg: *Aggregate, ts: i64, v: f64, need_bounds: bool) void {
        if (agg.count == 0) {
            agg.min = v;
            agg.max = v;
            agg.sum = v;
            agg.first_ts = ts;
            agg.last_ts = ts;
            agg.first_val = v;
            agg.last_val = v;
            if (need_bounds) agg.sumsq = v * v;
            agg.count = 1;
            return;
        }
        if (v < agg.min) agg.min = v;
        if (v > agg.max) agg.max = v;
        agg.sum += v;
        if (need_bounds) agg.sumsq += v * v;
        if (ts < agg.first_ts) {
            agg.first_ts = ts;
            agg.first_val = v;
        }
        if (ts > agg.last_ts) {
            agg.last_ts = ts;
            agg.last_val = v;
        }
        agg.count += 1;
    }

    /// 第74轮：收尾（avg / stddev）
    fn finalizePointAgg(agg: *Aggregate, need_bounds: bool) void {
        if (agg.count == 0) return;
        agg.avg = agg.sum / @as(f64, @floatFromInt(agg.count));
        if (need_bounds) {
            const n: f64 = @floatFromInt(agg.count);
            agg.stddev = @sqrt(@max(@as(f64, 0), agg.sumsq / n - agg.avg * agg.avg));
        }
    }

    /// 第74轮（值列过滤）：带谓词的区间聚合。**pred == null 时直接走 `aggregateColBounds`（既有快路径零改动）**；
    /// 有谓词时必须逐点（摘要里没有条件分布），先扫内存块再扫段。
    pub fn aggregateColFiltered(
        self: *const Engine,
        table: []const u8,
        col: u8,
        since: i64,
        until: i64,
        pred: ?*const ValPred,
        need_bounds: bool,
    ) ?Aggregate {
        const pf = pred orelse return self.aggregateColBounds(table, col, since, until, need_bounds);
        const t = self.tables.get(table) orelse return null;
        if (col >= t.ncols or pf.col >= t.ncols) return null;
        var agg: Aggregate = .{ .count = 0 };
        if (t.n_blocks > 0) {
            const start_bi = t.firstBlockWithMaxAtLeast(since);
            var it = t.iterFrom(start_bi);
            while (it.next()) |b| {
                if (b.len == 0) continue;
                if (b.firstTs() > until) break;
                const rows = b.slice();
                const s0 = lowerBound(rows, since);
                const e0 = upperBound(rows, until);
                if (s0 >= e0) continue;
                var k = s0;
                while (k < e0) : (k += 1) {
                    if (!pf.match(b.valAt(pf.col, k))) continue;
                    accumulatePoint(&agg, rows[k].ts, b.valAt(col, k), need_bounds);
                }
            }
        }
        if (t.segments.items.len > 0) {
            const want: u16 = @as(u16, 1) | (@as(u16, 1) << @intCast(col + 1)) | (@as(u16, 1) << @intCast(pf.col + 1));
            for (t.segments.items) |*sg| {
                if (sg.max_ts < since or sg.min_ts > until) continue;
                var rd = self.segmentReader(sg, want) orelse continue;
                defer rd.deinit();
                while (rd.next()) |fr| {
                    if (fr.len == 0) continue;
                    const fts = fr.ts[0..fr.len];
                    const fv = fr.vals[col][0..fr.len];
                    const fl = fr.vals[pf.col][0..fr.len];
                    for (0..fr.len) |i| {
                        if (fts[i] < since or fts[i] > until) continue;
                        if (!pf.match(fl[i])) continue;
                        accumulatePoint(&agg, fts[i], fv[i], need_bounds);
                    }
                }
            }
        }
        finalizePointAgg(&agg, need_bounds);
        return agg;
    }

    /// 第77轮（TWA 聚合）：时间加权平均 —— `Σ v_i·(t_{i+1}-t_i) / (t_last - t_first)`（左端点保持）。
    /// 逐点扫（摘要里没有时间加权信息）；来源（每个段 + 内存）按 ts 起点排序后依次喂入。
    /// 返回 null = 表不存在 / 列越界；区间内没有点时返回 0（调用方用 agg.count 判断有无数据）。
    pub fn aggregateColTwa(self: *const Engine, table: []const u8, col: u8, since: i64, until: i64) ?f64 {
        const t = self.tables.get(table) orelse return null;
        if (col >= t.ncols) return null;
        const Src = struct { first_ts: i64, seg: ?usize };
        var srcs: std.ArrayList(Src) = .empty;
        defer srcs.deinit(self.gpa);
        if (t.n_blocks > 0) {
            var it0 = t.iterFrom(0);
            while (it0.next()) |b| {
                if (b.len == 0) continue;
                srcs.append(self.gpa, .{ .first_ts = b.firstTs(), .seg = null }) catch return null;
                break;
            }
        }
        for (t.segments.items, 0..) |*sg, i| {
            srcs.append(self.gpa, .{ .first_ts = sg.min_ts, .seg = i }) catch return null;
        }
        std.mem.sort(Src, srcs.items, {}, struct {
            fn lt(_: void, a: Src, b: Src) bool {
                return a.first_ts < b.first_ts;
            }
        }.lt);
        var st: TwaState = .{};
        for (srcs.items) |src| {
            if (src.seg) |si| {
                const sg = &t.segments.items[si];
                if (sg.max_ts < since or sg.min_ts > until) continue;
                var rd = self.segmentReader(sg, @as(u16, 1) | (@as(u16, 1) << @intCast(col + 1))) orelse continue;
                defer rd.deinit();
                while (rd.next()) |fr| {
                    if (fr.len == 0) continue;
                    const fts = fr.ts[0..fr.len];
                    const fv = fr.vals[col][0..fr.len];
                    for (0..fr.len) |i| {
                        if (fts[i] < since or fts[i] > until) continue;
                        st.feed(fts[i], fv[i]);
                    }
                }
            } else {
                var it = t.iterFrom(0);
                while (it.next()) |b| {
                    if (b.len == 0) continue;
                    const rows = b.slice();
                    for (rows, 0..) |pt, k| {
                        if (pt.ts < since or pt.ts > until) continue;
                        st.feed(pt.ts, b.valAt(col, k));
                    }
                }
            }
        }
        return st.result();
    }

    /// 第74轮（值列过滤）：带谓词的窗口聚合。pred == null 时直接走 `aggregateWindowedColBounds`。
    pub fn aggregateWindowedColFiltered(
        self: *const Engine,
        table: []const u8,
        col: u8,
        since: i64,
        until: i64,
        window_ms: i64,
        pred: ?*const ValPred,
        need_bounds: bool,
        out: *std.ArrayList(Bucket),
    ) !?void {
        const pf = pred orelse return self.aggregateWindowedColBounds(table, col, since, until, window_ms, need_bounds, out);
        if (window_ms <= 0) return error.BadWindow;
        const t = self.tables.get(table) orelse return null;
        if (col >= t.ncols or pf.col >= t.ncols) return null;
        if (t.n_blocks == 0 and t.segments.items.len == 0) return {};
        if (t.n_blocks > 0) {
            const start_bi = t.firstBlockWithMaxAtLeast(since);
            var it = t.iterFrom(start_bi);
            while (it.next()) |b| {
                if (b.len == 0) continue;
                if (b.firstTs() > until) break;
                const rows = b.slice();
                const s0 = lowerBound(rows, since);
                const e0 = upperBound(rows, until);
                if (s0 >= e0) continue;
                var k = s0;
                while (k < e0) : (k += 1) {
                    if (!pf.match(b.valAt(pf.col, k))) continue;
                    try self.bucketAddPoint(out, rows[k].ts, b.valAt(col, k), since, window_ms, need_bounds);
                }
            }
        }
        if (t.segments.items.len > 0) {
            const want: u16 = @as(u16, 1) | (@as(u16, 1) << @intCast(col + 1)) | (@as(u16, 1) << @intCast(pf.col + 1));
            for (t.segments.items) |*sg| {
                if (sg.max_ts < since or sg.min_ts > until) continue;
                var rd = self.segmentReader(sg, want) orelse continue;
                defer rd.deinit();
                while (rd.next()) |fr| {
                    if (fr.len == 0) continue;
                    const fts = fr.ts[0..fr.len];
                    const fv = fr.vals[col][0..fr.len];
                    const fl = fr.vals[pf.col][0..fr.len];
                    for (0..fr.len) |i| {
                        if (fts[i] < since or fts[i] > until) continue;
                        if (!pf.match(fl[i])) continue;
                        try self.bucketAddPoint(out, fts[i], fv[i], since, window_ms, need_bounds);
                    }
                }
            }
        }
        sortMergeBuckets(out);
        for (out.items) |*bk| {
            if (bk.agg.count > 0) {
                bk.agg.avg = bk.agg.sum / @as(f64, @floatFromInt(bk.agg.count));
                if (need_bounds) {
                    const n: f64 = @floatFromInt(bk.agg.count);
                    bk.agg.stddev = @sqrt(@max(@as(f64, 0), bk.agg.sumsq / n - bk.agg.avg * bk.agg.avg));
                }
            }
        }
        return {};
    }

    /// 第74轮：往桶列表追一个点（桶相同就并进上一个桶，否则新开一个桶）
    fn bucketAddPoint(self: *const Engine, out: *std.ArrayList(Bucket), ts: i64, v: f64, since: i64, window_ms: i64, need_bounds: bool) !void {
        const bo = bucketOf(ts, since, window_ms) orelse return;
        if (out.items.len > 0 and out.items[out.items.len - 1].start_ts == bo.bs) {
            accumulatePoint(&out.items[out.items.len - 1].agg, ts, v, need_bounds);
            return;
        }
        var agg: Aggregate = .{};
        accumulatePoint(&agg, ts, v, need_bounds);
        try out.append(self.gpa, .{ .start_ts = bo.bs, .agg = agg });
    }

    /// 第47轮（时间窗聚合 / INTERVAL）：把 `[since, until]` 按 `window_ms` 分桶，
    /// 向 `out` 追写每个**非空**桶的聚合（按桶起始时间升序）。
    /// 返回 null = 表不存在；`window_ms <= 0` 返回 `error.BadWindow`。
    /// 桶起点 = `since + floor((ts - since) / window_ms) * window_ms`（与 TDengine INTERVAL 对齐）。
    pub fn aggregateWindowed(
        self: *const Engine,
        table: []const u8,
        since: i64,
        until: i64,
        window_ms: i64,
        out: *std.ArrayList(Bucket),
    ) !?void {
        return self.aggregateWindowedCol(table, 0, since, until, window_ms, out);
    }

    /// 第56轮（多列 schema）：指定列的窗口聚合（col = 0 就是旧 `v` 列）
    pub fn aggregateWindowedCol(
        self: *const Engine,
        table: []const u8,
        col: u8,
        since: i64,
        until: i64,
        window_ms: i64,
        out: *std.ArrayList(Bucket),
    ) !?void {
        return self.aggregateWindowedColBounds(table, col, since, until, window_ms, false, out);
    }

    /// 第66轮（first/last 聚合）：`need_bounds = true` 时保证每桶的 `first_val / last_val` 正确
    /// —— 段级 / 帧级摘要里没有首末值，这两条快路径会跳过，改走逐帧解码
    pub fn aggregateWindowedColBounds(
        self: *const Engine,
        table: []const u8,
        col: u8,
        since: i64,
        until: i64,
        window_ms: i64,
        need_bounds: bool,
        out: *std.ArrayList(Bucket),
    ) !?void {
        if (window_ms <= 0) return error.BadWindow;
        const t = self.tables.get(table) orelse return null;
        if (col >= t.ncols) return null;
        if (t.n_blocks == 0 and t.segments.items.len == 0) return {};
        const start_bi = t.firstBlockWithMaxAtLeast(since);
        var cur_bs: i64 = 0;
        var cur_end: i64 = 0;
        var have_cur = false;
        var it = t.iterFrom(start_bi);
        while (it.next()) |b| {
            if (b.len == 0) continue;
            if (b.firstTs() > until) break;
            const rows = b.slice();
            const s = lowerBound(rows, since);
            const e = upperBound(rows, until);
            if (s >= e) continue;
            // 第64轮（查询性能）：整块落在 [since, until] 内、且首末点同属一个桶 →
            // 直接用块级摘要 O(1) 合并（不逐点、不做除法）—— 窗口聚合从 O(点数) 降到 O(块数)
            if (!need_bounds and s == 0 and e == b.len) { // 第68轮：要逐点细节时走逐点
                if (bucketOf(rows[0].ts, since, window_ms)) |bo0| {
                    if (rows[b.len - 1].ts < bo0.end) {
                        const bs = b.blockStat(col);
                        if (bs.count > 0) {
                            if (have_cur and cur_bs == bo0.bs) {
                                const bk = &out.items[out.items.len - 1];
                                bk.agg.sum += bs.sum;
                                bk.agg.count += bs.count;
                                if (bs.min < bk.agg.min) bk.agg.min = bs.min;
                                if (bs.max > bk.agg.max) bk.agg.max = bs.max;
                                bk.agg.last_ts = rows[b.len - 1].ts;
                                bk.agg.last_val = b.valAt(col, b.len - 1); // 第66轮
                            } else {
                                try out.append(self.gpa, .{
                                    .start_ts = bo0.bs,
                                    .agg = .{
                                        .count = bs.count,
                                        .sum = bs.sum,
                                        .min = bs.min,
                                        .max = bs.max,
                                        .first_ts = rows[0].ts,
                                        .last_ts = rows[b.len - 1].ts,
                                        .first_val = b.valAt(col, 0), // 第66轮
                                        .last_val = b.valAt(col, b.len - 1),
                                    },
                                });
                                cur_bs = bo0.bs;
                                cur_end = bo0.end;
                                have_cur = true;
                            }
                            continue;
                        }
                    }
                }
            }
            // 第61轮：窗口桶改「增量判定」—— ts 升序，只有跨桶时才做一次 i128 除法
            // （原来每点一次 @divFloor(i128) —— 1000 万点窗口聚合 119ms，其中大头就是它）
            for (rows[s..e], s..) |p, k| {
                const v = b.valAt(col, k);
                if (!have_cur or p.ts < cur_bs or p.ts >= cur_end) {
                    const bo = bucketOf(p.ts, since, window_ms) orelse continue;
                    cur_bs = bo.bs;
                    cur_end = bo.end;
                    have_cur = true;
                    try out.append(self.gpa, .{
                        .start_ts = bo.bs,
                        .agg = .{
                            .count = 0,
                            .min = v,
                            .max = v,
                            .first_ts = p.ts,
                            .last_ts = p.ts,
                            .first_val = v, // 第66轮
                            .last_val = v,
                        },
                    });
                }
                const bk = &out.items[out.items.len - 1];
                if (v < bk.agg.min) bk.agg.min = v;
                if (v > bk.agg.max) bk.agg.max = v;
                bk.agg.sum += v;
                if (need_bounds) bk.agg.sumsq += v * v; // 第68轮
                bk.agg.count += 1;
                bk.agg.last_ts = p.ts;
                bk.agg.last_val = v; // 第66轮
            }
        }
        // 第49轮：段里的旧数据也成桶 → 整体按 start_ts 排序并合并同桶
        // 第50轮：流式读（不整段进内存）；读不完整时已并进去的桶仍然有效（只 warn）
        if (t.segments.items.len > 0) {
            var merged = false;
            for (t.segments.items) |*sg| {
                if (sg.max_ts < since or sg.min_ts > until) continue;
                // 第64轮（查询性能）：整段落在 [since, until] 内且同属一个桶 → 用段级摘要（§62/§63）O(1) 合并
                // 第66轮：要首末值时摘要里没有 → 跳过
                if (!need_bounds and sg.min_ts >= since and sg.max_ts <= until) {
                    if (bucketOf(sg.min_ts, since, window_ms)) |bo1| {
                        if (sg.max_ts < bo1.end) {
                            if (self.segmentStat(sg, col)) |bs| {
                                if (bs.count > 0) {
                                    try out.append(self.gpa, .{ .start_ts = bo1.bs, .agg = .{
                                        .count = bs.count,
                                        .sum = bs.sum,
                                        .min = bs.min,
                                        .max = bs.max,
                                        .first_ts = sg.min_ts,
                                        .last_ts = sg.max_ts,
                                    } });
                                    merged = true;
                                    continue;
                                }
                            }
                        }
                    }
                }
                var rd = self.segmentReader(sg, @as(u16, 1) | (@as(u16, 1) << @intCast(col + 1))) orelse continue;
                defer rd.deinit();
                while (true) {
                    // 第64轮（查询性能）：v4 段的帧摘要 —— 整帧在区间内且同属一个桶 → 直接合并（不解码该帧）
                    // 第66轮：要首末值时帧摘要没有 → 跳过（走解码）
                    const fstat: ?FrameStat = if (need_bounds) null else rd.tryStatFrame(since, until, window_ms, col);
                    if (fstat) |fs| {
                        try out.append(self.gpa, .{ .start_ts = fs.bs, .agg = .{
                            .count = fs.stat.count,
                            .sum = fs.stat.sum,
                            .min = fs.stat.min,
                            .max = fs.stat.max,
                            .first_ts = fs.min_ts,
                            .last_ts = fs.max_ts,
                        } });
                        merged = true;
                        continue;
                    }
                    // 第73轮（窗口聚合·子块级）：跨桶帧 → 只解桶边界子块，其余子块用摘要（need_bounds 时不适用）
                    if (!need_bounds) {
                        const used = rd.consumeChunkedWindowed(since, until, window_ms, col, out) catch false;
                        if (used) {
                            merged = true;
                            continue;
                        }
                    }
                    const fr = rd.next() orelse break;
                    if (fr.len == 0) continue;
                    const fts = fr.ts[0..fr.len];
                    const fv = fr.vals[col][0..fr.len];
                    // 第61轮：段内按「同一桶的连续区间」先聚一次再追写一个桶
                    // （原来每点追一个桶 → 500 万点 = 500 万桶 + 排序，实测 1179ms）
                    var i: usize = 0;
                    while (i < fr.len) {
                        const ts0 = fts[i];
                        if (ts0 < since or ts0 > until) {
                            i += 1;
                            continue;
                        }
                        const bo = bucketOf(ts0, since, window_ms) orelse {
                            i += 1;
                            continue;
                        };
                        var j = i;
                        var sum: f64 = 0;
                        var sq: f64 = 0; // 第68轮
                        var mn: f64 = fv[i];
                        var mx: f64 = mn;
                        while (j < fr.len) : (j += 1) {
                            const ts = fts[j];
                            if (ts > until or ts >= bo.end) break;
                            const v = fv[j];
                            sum += v;
                            if (need_bounds) sq += v * v;
                            if (v < mn) mn = v;
                            if (v > mx) mx = v;
                        }
                        try out.append(self.gpa, .{
                            .start_ts = bo.bs,
                            .agg = .{
                                .count = j - i,
                                .min = mn,
                                .max = mx,
                                .sum = sum,
                                .sumsq = sq, // 第68轮
                                .first_ts = ts0,
                                .last_ts = fts[j - 1],
                                .first_val = fv[i], // 第66轮
                                .last_val = fv[j - 1],
                            },
                        });
                        merged = true;
                        i = j;
                    }
                }
            }
            if (merged) sortMergeBuckets(out); // 第74轮：抽出成函数（过滤版本公用）
        }
        for (out.items) |*bk| {
            if (bk.agg.count > 0) {
                bk.agg.avg = bk.agg.sum / @as(f64, @floatFromInt(bk.agg.count));
                if (need_bounds) { // 第68轮：每桶总体标准差
                    const n: f64 = @floatFromInt(bk.agg.count);
                    bk.agg.stddev = @sqrt(@max(@as(f64, 0), bk.agg.sumsq / n - bk.agg.avg * bk.agg.avg));
                }
            }
        }
        return {};
    }

    /// 第74轮（从 aggregateWindowedColBounds 抽出）：桶按 start_ts 排序 + 合并同 start_ts（写指针压缩）
    fn sortMergeBuckets(out: *std.ArrayList(Bucket)) void {
        std.mem.sort(Bucket, out.items, {}, struct {
            fn lt(_: void, a: Bucket, b: Bucket) bool {
                return a.start_ts < b.start_ts;
            }
        }.lt);
        var w: usize = 0;
        for (out.items) |bk| {
            if (w > 0 and out.items[w - 1].start_ts == bk.start_ts) {
                const dst = &out.items[w - 1];
                if (bk.agg.count == 0) continue;
                if (dst.agg.count == 0) {
                    dst.agg = bk.agg;
                    continue;
                }
                if (bk.agg.min < dst.agg.min) dst.agg.min = bk.agg.min;
                if (bk.agg.max > dst.agg.max) dst.agg.max = bk.agg.max;
                dst.agg.sum += bk.agg.sum;
                dst.agg.sumsq += bk.agg.sumsq; // 第68轮
                dst.agg.count += bk.agg.count;
                if (bk.agg.first_ts < dst.agg.first_ts) {
                    dst.agg.first_ts = bk.agg.first_ts;
                    dst.agg.first_val = bk.agg.first_val; // 第66轮
                }
                if (bk.agg.last_ts > dst.agg.last_ts) {
                    dst.agg.last_ts = bk.agg.last_ts;
                    dst.agg.last_val = bk.agg.last_val;
                }
            } else {
                out.items[w] = bk;
                w += 1;
            }
        }
        out.shrinkRetainingCapacity(w);
    }

    /// 第48轮（时间分区）：把 cutoff 对齐到**分区起点**（向下取整）。
    /// 分区 k = `[k*w, (k+1)*w)`；对齐后 `dropBefore` 就只会删整分区（TDengine KEEP 语义）。
    pub fn alignPartitionCutoff(partition_ms: i64, cutoff: i64) i64 {
        if (partition_ms <= 0) return cutoff;
        const k = @divFloor(@as(i128, cutoff), @as(i128, partition_ms));
        return std.math.cast(i64, k * @as(i128, partition_ms)) orelse cutoff;
    }

    fn addPartitionStat(out: *std.ArrayList(Partition), gpa: std.mem.Allocator, start: i64, partition_ms: i64, n: usize, mn: i64, mx: i64) !void {
        if (out.items.len > 0 and out.items[out.items.len - 1].start_ts == start) {
            const bk = &out.items[out.items.len - 1];
            bk.points += n;
            if (mn < bk.min_ts) bk.min_ts = mn;
            if (mx > bk.max_ts) bk.max_ts = mx;
            return;
        }
        try out.append(gpa, .{
            .start_ts = start,
            .end_ts = start + partition_ms,
            .points = n,
            .min_ts = mn,
            .max_ts = mx,
        });
    }

    /// 第48轮（时间分区）：列出表内每个分区的统计（按 start_ts 升序）。
    /// 返回 null = 表不存在；`partition_ms <= 0` → `error.BadPartition`。
    /// 分区 k = `[k*w, (k+1)*w)`（按 ts 向下取整归桶，支持负 ts）。
    /// 第49轮：段里的数据也计入（段比内存旧）。
    pub fn listPartitions(self: *const Engine, table: []const u8, partition_ms: i64, out: *std.ArrayList(Partition)) !?void {
        if (partition_ms <= 0) return error.BadPartition;
        const t = self.tables.get(table) orelse return null;
        // 段：逐段归桶（段内点已有序）—— 第50轮流式读
        if (t.segments.items.len > 0) {
            for (t.segments.items) |*sg| {
                var rd = self.segmentReader(sg, 1) orelse continue;
                defer rd.deinit();
                while (rd.next()) |fr| {
                    for (0..fr.len) |i| {
                        const ts = fr.ts[i];
                        const k = @divFloor(@as(i128, ts), @as(i128, partition_ms));
                        const start = std.math.cast(i64, k * @as(i128, partition_ms)) orelse continue;
                        try addPartitionStat(out, self.gpa, start, partition_ms, 1, ts, ts);
                    }
                }
            }
        }
        var it = t.iterFrom(0);
        while (it.next()) |b| {
            if (b.len == 0) continue;
            const rows = b.slice();
            const p0 = rows[0].ts;
            const p1 = rows[rows.len - 1].ts;
            const k0 = @divFloor(@as(i128, p0), @as(i128, partition_ms));
            const k1 = @divFloor(@as(i128, p1), @as(i128, partition_ms));
            if (k0 == k1) {
                const start = std.math.cast(i64, k0 * @as(i128, partition_ms)) orelse continue;
                try addPartitionStat(out, self.gpa, start, partition_ms, rows.len, p0, p1);
            } else {
                // 块跟分区边界相交：逐点归属（点已升序 → 分区单调递增）
                for (rows) |p| {
                    const k = @divFloor(@as(i128, p.ts), @as(i128, partition_ms));
                    const start = std.math.cast(i64, k * @as(i128, partition_ms)) orelse continue;
                    try addPartitionStat(out, self.gpa, start, partition_ms, 1, p.ts, p.ts);
                }
            }
        }
        return {};
    }

    /// 第48轮（分区级 TTL）：只删**整个已过期分区**（cutoff 先对齐到分区起点），
    /// 返回删掉的点数；表不存在返回 null。
    pub fn dropPartitionsBefore(self: *Engine, table: []const u8, partition_ms: i64, cutoff: i64) ?usize {
        return self.dropBefore(table, alignPartitionCutoff(partition_ms, cutoff));
    }

    /// 第52轮：删掉 sst 目录里**当前状态没有引用**的段文件（上次运行残留 / 已删表/已过期但没收尾的段）。
    /// 为什么需要：快照只带段清单（§52 起），不在清单里的文件属于旧状态，重启后无人引用。
    /// **必须在快照回放完成之后**调用（此时 segments 清单才确定）。返回删掉的文件数。
    pub fn pruneOrphanSegments(self: *Engine) usize {
        const io = self.io orelse return 0;
        const dir = self.sst_dir orelse return 0;
        var keep = std.StringHashMap(void).init(self.gpa);
        defer keep.deinit();
        for (self.order.items) |t| {
            for (t.segments.items) |sg| {
                keep.put(std.fs.path.basename(sg.path), {}) catch continue;
            }
        }
        var d = zzig.fsio.openDirIterable(io, dir) catch |e| switch (e) {
            error.FileNotFound => return 0,
            else => {
                log.warn("SST 清理：打开段目录 {s} 失败（跳过清理）：{s}", .{ dir, @errorName(e) });
                return 0;
            },
        };
        defer d.close(io);
        var removed: usize = 0;
        var it = d.iterate();
        while (true) {
            const maybe_entry = it.next(io) catch |e| {
                log.warn("SST 清理：遍历段目录 {s} 出错（停止遍历）：{s}", .{ dir, @errorName(e) });
                break;
            };
            const entry = maybe_entry orelse break;
            if (entry.kind != .file) continue;
            if (!std.mem.endsWith(u8, entry.name, ".sst")) continue;
            if (keep.contains(entry.name)) continue;
            const full = std.fmt.allocPrint(self.gpa, "{s}/{s}", .{ dir, entry.name }) catch continue;
            defer self.gpa.free(full);
            zzig.fsio.deleteFile(io, full) catch |e| {
                log.warn("SST 清理：删孤儿段 {s} 失败：{s}", .{ full, @errorName(e) });
                continue;
            };
            removed += 1;
            log.info("SST 清理：删除孤儿段 {s}", .{full});
        }
        if (removed > 0) {
            log.info("SST 清理：段目录 {s} 删掉 {d} 个孤儿段文件（保留 {d} 个被引用）", .{ dir, removed, keep.count() });
        }
        return removed;
    }

    /// 快照序列化：每块编一条 insert_batch 命令（前面带 u32 长度），恢复时喂回 applyCommand 即可
    /// 第52轮：已落盘的段（SST）**只写清单**（`op_register_segment`）—— 段内容就在磁盘文件里（已 fsync），
    /// 不再把段内容拷进快照：快照体积 / 锁内序列化时间都小，重启后段留在段文件里、内存不回涨。
    pub fn writeSnapshot(self: *const Engine, gpa: std.mem.Allocator, out: *std.ArrayList(u8)) !void {
        // 第57轮（超级表）：先把 super table 定义与子表 tag 值写进快照（子表名由 stable+tag 确定性推出）
        {
            var sit = self.stables.iterator();
            while (sit.next()) |en| {
                const st = en.value_ptr.*;
                var cmd: std.ArrayList(u8) = .empty;
                defer cmd.deinit(gpa);
                var cbuf: [max_cols][]const u8 = .{ &.{}, &.{}, &.{}, &.{} };
                var i: usize = 0;
                while (i < st.ncols) : (i += 1) cbuf[i] = st.colName(i);
                var gbuf: [max_tags][]const u8 = .{ &.{}, &.{}, &.{}, &.{} };
                i = 0;
                while (i < st.ntags) : (i += 1) gbuf[i] = st.tagName(i);
                encodeCreateStable(gpa, &cmd, st.name, cbuf[0..st.ncols], gbuf[0..st.ntags]) catch |e| {
                    log.err("快照：超级表 {s} 定义编码失败（重启后子表 tag 会丢）：{s}", .{ st.name, @errorName(e) });
                    continue;
                };
                var b4: [4]u8 = undefined;
                std.mem.writeInt(u32, &b4, @intCast(cmd.items.len), .little);
                try out.appendSlice(gpa, &b4);
                try out.appendSlice(gpa, cmd.items);
                for (st.children.items) |c| {
                    cmd.clearRetainingCapacity();
                    var tb: [max_tags][]const u8 = .{ &.{}, &.{}, &.{}, &.{} };
                    i = 0;
                    while (i < st.ntags) : (i += 1) tb[i] = c.tagValue(i);
                    encodeChildTags(gpa, &cmd, st.name, tb[0..st.ntags]) catch |e| {
                        log.err("快照：超级表 {s} 子表 tag 编码失败：{s}", .{ st.name, @errorName(e) });
                        continue;
                    };
                    std.mem.writeInt(u32, &b4, @intCast(cmd.items.len), .little);
                    try out.appendSlice(gpa, &b4);
                    try out.appendSlice(gpa, cmd.items);
                }
            }
        }
        for (self.order.items) |t| {
            // 段清单（先于该表的内存块）：恢复时先登记段，再回放内存块
            for (t.segments.items) |sg| {
                if (self.sst_dir == null) {
                    log.warn("快照：表 {s} 有 {d} 个段但引擎未启用段目录，清单无法写入（重启后这些段会变成孤儿）", .{ t.name, t.segments.items.len });
                    break;
                }
                var cmd: std.ArrayList(u8) = .empty;
                defer cmd.deinit(gpa);
                const fname = std.fs.path.basename(sg.path);
                encodeRegisterSegment(gpa, &cmd, t.name, fname, sg.min_ts, sg.max_ts, sg.points) catch |e| {
                    log.err("快照：表 {s} 段 {s} 清单编码失败（该段重启后会丢）：{s}", .{ t.name, fname, @errorName(e) });
                    continue;
                };
                var b4: [4]u8 = undefined;
                std.mem.writeInt(u32, &b4, @intCast(cmd.items.len), .little);
                try out.appendSlice(gpa, &b4);
                try out.appendSlice(gpa, cmd.items);
            }
            // 第56轮（多列 schema）：显式声明过列的的表先把 schema 写进快照（列名/列数随重启保留）
            if (t.has_schema) {
                var cmd: std.ArrayList(u8) = .empty;
                defer cmd.deinit(gpa);
                var names: [max_cols][]const u8 = .{ &.{}, &.{}, &.{}, &.{} };
                var ci: usize = 0;
                while (ci < t.ncols) : (ci += 1) names[ci] = t.colName(ci);
                encodeCreateTable(gpa, &cmd, t.name, names[0..t.ncols]) catch |e| {
                    log.err("快照：表 {s} 建表命令编码失败（列名重启后会退化为默认）：{s}", .{ t.name, @errorName(e) });
                };
                if (cmd.items.len > 0) {
                    var b4c: [4]u8 = undefined;
                    std.mem.writeInt(u32, &b4c, @intCast(cmd.items.len), .little);
                    try out.appendSlice(gpa, &b4c);
                    try out.appendSlice(gpa, cmd.items);
                }
            }
            var it = t.iterFrom(0);
            while (it.next()) |b| {
                if (b.len == 0) continue;
                var b4: [4]u8 = undefined;
                if (t.ncols > 1) {
                    // 第56轮（多列）：列主序宽帧（与段文件、WAL 同一编码，回放走 applyCommand）
                    var cmd: std.ArrayList(u8) = .empty;
                    defer cmd.deinit(gpa);
                    var ex: [max_cols - 1][]const f64 = .{ &.{}, &.{}, &.{} };
                    // 列 1..n 在块里是定长数组，直接按 b.len 切片
                    if (b.extra) |bex| {
                        var ci: usize = 0;
                        while (ci + 1 < t.ncols) : (ci += 1) ex[ci] = bex.v[ci][0..b.len];
                    }
                    const ex_slice: []const []const f64 = ex[0 .. t.ncols - 1];
                    try encodeInsertWide(gpa, &cmd, t.name, b.slice(), ex_slice);
                    std.mem.writeInt(u32, &b4, @intCast(cmd.items.len), .little);
                    try out.appendSlice(gpa, &b4);
                    try out.appendSlice(gpa, cmd.items);
                    continue;
                }
                const cmd_len: usize = 1 + 2 + t.name.len + 4 + b.len * 16;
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
    /// 第71轮（DISTINCT）：把 f64 归一成去重键 —— `-0.0` 与 `0.0` 算同一个值，所有 NaN 算一个值
    pub fn distinctKey(v: f64) u64 {
        if (v != v) return 0x7ff8_0000_0000_0000; // NaN → 单键
        const bits: u64 = @bitCast(v);
        if (bits == 0x8000_0000_0000_0000) return 0; // -0.0 → 0.0
        return bits;
    }

    /// 第71轮（`SELECT DISTINCT v` / `count(distinct v)`）：区间内某列的不重复值键集合。
    /// - 内存 ∝ 不重复值个数（去重后才占内存，不是按行数）；
    /// - 返回 null = 表不存在 / 列越界；**不改任何既有聚合路径**（新增函数，不在热路径上）；
    /// - 段走列式读取器（只解 ts + 目标列），内存逐块扫（整块在区间内时直接读 `valAt`）。
    pub fn distinctColSet(
        self: *const Engine,
        table: []const u8,
        col: u8,
        since: i64,
        until: i64,
        set: *std.AutoHashMap(u64, void),
    ) !?void {
        const t = self.tables.get(table) orelse return null;
        if (col >= t.ncols) return null;
        if (t.segments.items.len > 0) {
            for (t.segments.items) |*sg| {
                if (sg.max_ts < since or sg.min_ts > until) continue;
                var rd = self.segmentReader(sg, @as(u16, 1) | (@as(u16, 1) << @intCast(col + 1))) orelse continue;
                defer rd.deinit();
                while (rd.next()) |fr| {
                    const fv = fr.vals[col][0..fr.len];
                    for (0..fr.len) |i| {
                        const ts = fr.ts[i];
                        if (ts < since or ts > until) continue;
                        try set.put(distinctKey(fv[i]), {});
                    }
                }
            }
        }
        if (t.n_blocks == 0) return {};
        const start_bi = t.firstBlockWithMaxAtLeast(since);
        var it = t.iterFrom(start_bi);
        while (it.next()) |b| {
            if (b.len == 0) continue;
            if (b.firstTs() > until) break;
            const rows = b.slice();
            const s = lowerBound(rows, since);
            const e = upperBound(rows, until);
            if (s >= e) continue;
            var k = s;
            while (k < e) : (k += 1) try set.put(distinctKey(b.valAt(col, k)), {});
        }
        return {};
    }

    pub fn appendRange(
        self: *const Engine,
        table: []const u8,
        since: i64,
        until: i64,
        limit: usize,
        out: *std.ArrayList(Point),
    ) !?usize {
        const t = self.tables.get(table) orelse return null;
        if (limit == 0) return 0;
        var added: usize = 0;
        // 第49轮：段里的旧数据优先输出（段比内存旧）—— 第50轮流式读
        if (t.segments.items.len > 0) {
            seg_loop: for (t.segments.items) |*sg| {
                if (added >= limit) break;
                if (sg.max_ts < since or sg.min_ts > until) continue;
                var rd = self.segmentReader(sg, 1 | 2) orelse continue;
                defer rd.deinit();
                while (rd.next()) |fr| {
                    for (0..fr.len) |i| {
                        const ts = fr.ts[i];
                        if (ts < since or ts > until) continue;
                        try out.append(self.gpa, .{ .ts = ts, .value = fr.value(0, i) });
                        added += 1;
                        if (added >= limit) break :seg_loop;
                    }
                }
            }
        }
        if (added >= limit or t.n_blocks == 0) return added;
        const start_bi = t.firstBlockWithMaxAtLeast(since);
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

    /// 第56轮（多列 schema）：按列取行（输出 Point 的 value 即该列的值）
    pub fn appendRangeCol(
        self: *const Engine,
        table: []const u8,
        col: u8,
        since: i64,
        until: i64,
        limit: usize,
        out: *std.ArrayList(Point),
    ) !?usize {
        if (col == 0) return self.appendRange(table, since, until, limit, out);
        const t = self.tables.get(table) orelse return null;
        if (col >= t.ncols) return null;
        if (limit == 0) return 0;
        var added: usize = 0;
        if (t.segments.items.len > 0) {
            seg_loop: for (t.segments.items) |*sg| {
                if (added >= limit) break;
                if (sg.max_ts < since or sg.min_ts > until) continue;
                var rd = self.segmentReader(sg, @as(u16, 1) | (@as(u16, 1) << @intCast(col + 1))) orelse continue;
                defer rd.deinit();
                while (rd.next()) |fr| {
                    for (0..fr.len) |i| {
                        const ts = fr.ts[i];
                        if (ts < since or ts > until) continue;
                        try out.append(self.gpa, .{ .ts = ts, .value = fr.value(col, i) });
                        added += 1;
                        if (added >= limit) break :seg_loop;
                    }
                }
            }
        }
        if (added >= limit or t.n_blocks == 0) return added;
        const start_bi = t.firstBlockWithMaxAtLeast(since);
        var it = t.iterFrom(start_bi);
        while (it.next()) |b| {
            if (b.len == 0) continue;
            if (b.firstTs() > until) break;
            const rows = b.slice();
            const s = lowerBound(rows, since);
            const e = upperBound(rows, until);
            if (s >= e) continue;
            var k = s;
            while (k < e and added < limit) : (k += 1) {
                try out.append(self.gpa, .{ .ts = rows[k].ts, .value = b.valAt(col, k) });
                added += 1;
            }
            if (added >= limit) break;
        }
        return added;
    }

    /// 第56轮（多列 schema）：宽行（ts + 各列值）——`SELECT *` / 整行查询用
    pub fn appendRangeWide(
        self: *const Engine,
        table: []const u8,
        since: i64,
        until: i64,
        limit: usize,
        out: *std.ArrayList(WideRow),
    ) !?usize {
        const t = self.tables.get(table) orelse return null;
        if (limit == 0) return 0;
        var added: usize = 0;
        if (t.segments.items.len > 0) {
            seg_loop: for (t.segments.items) |*sg| {
                if (added >= limit) break;
                if (sg.max_ts < since or sg.min_ts > until) continue;
                var rd = self.segmentReader(sg, 0xffff) orelse continue;
                defer rd.deinit();
                while (rd.next()) |fr| {
                    for (0..fr.len) |i| {
                        const ts = fr.ts[i];
                        if (ts < since or ts > until) continue;
                        var row: WideRow = .{ .ts = ts };
                        var c: usize = 0;
                        while (c < t.ncols) : (c += 1) row.vals[c] = fr.value(@intCast(c), i);
                        try out.append(self.gpa, row);
                        added += 1;
                        if (added >= limit) break :seg_loop;
                    }
                }
            }
        }
        if (added >= limit or t.n_blocks == 0) return added;
        const start_bi = t.firstBlockWithMaxAtLeast(since);
        var it = t.iterFrom(start_bi);
        while (it.next()) |b| {
            if (b.len == 0) continue;
            if (b.firstTs() > until) break;
            const rows = b.slice();
            const s = lowerBound(rows, since);
            const e = upperBound(rows, until);
            if (s >= e) continue;
            var k = s;
            while (k < e and added < limit) : (k += 1) {
                var row: WideRow = .{ .ts = rows[k].ts };
                var c: usize = 0;
                while (c < t.ncols) : (c += 1) row.vals[c] = b.valAt(@intCast(c), k);
                try out.append(self.gpa, row);
                added += 1;
            }
            if (added >= limit) break;
        }
        return added;
    }

    /// 第74轮（值列过滤）：带谓词的取行（谓词为空时直接走 `appendRangeWide`，既有行为零改动）。
    /// `limit` 是**过滤后**的行数上限；顺序与 `appendRangeWide` 一致（段在前、内存在后，各自按 ts 升序）。
    pub fn appendRangeWideFiltered(
        self: *const Engine,
        table: []const u8,
        since: i64,
        until: i64,
        pred: ?*const ValPred,
        limit: usize,
        out: *std.ArrayList(WideRow),
    ) !?usize {
        const pf = pred orelse return self.appendRangeWide(table, since, until, limit, out);
        const t = self.tables.get(table) orelse return null;
        if (pf.col >= t.ncols) return null;
        if (limit == 0) return 0;
        var added: usize = 0;
        if (t.segments.items.len > 0) {
            seg_loop: for (t.segments.items) |*sg| {
                if (added >= limit) break;
                if (sg.max_ts < since or sg.min_ts > until) continue;
                var rd = self.segmentReader(sg, 0xffff) orelse continue;
                defer rd.deinit();
                while (rd.next()) |fr| {
                    for (0..fr.len) |i| {
                        const ts = fr.ts[i];
                        if (ts < since or ts > until) continue;
                        if (!pf.match(fr.value(pf.col, i))) continue;
                        var row: WideRow = .{ .ts = ts };
                        var c: usize = 0;
                        while (c < t.ncols) : (c += 1) row.vals[c] = fr.value(@intCast(c), i);
                        try out.append(self.gpa, row);
                        added += 1;
                        if (added >= limit) break :seg_loop;
                    }
                }
            }
        }
        if (added >= limit or t.n_blocks == 0) return added;
        const start_bi = t.firstBlockWithMaxAtLeast(since);
        var it = t.iterFrom(start_bi);
        while (it.next()) |b| {
            if (b.len == 0) continue;
            if (b.firstTs() > until) break;
            const rows = b.slice();
            const s0 = lowerBound(rows, since);
            const e0 = upperBound(rows, until);
            if (s0 >= e0) continue;
            var k = s0;
            while (k < e0 and added < limit) : (k += 1) {
                if (!pf.match(b.valAt(pf.col, k))) continue;
                var row: WideRow = .{ .ts = rows[k].ts };
                var c: usize = 0;
                while (c < t.ncols) : (c += 1) row.vals[c] = b.valAt(@intCast(c), k);
                try out.append(self.gpa, row);
                added += 1;
            }
            if (added >= limit) break;
        }
        return added;
    }

    /// 第65轮（SELECT ... ORDER BY ts DESC LIMIT n）：取 `[since, until]` 内 **ts 最大** 的最多 `limit` 行，
    /// 按 ts **降序**追加到 out。
    /// 实现：把「内存」和「每个段」各看成一个来源，各自取本来源的尾部 N 行（内存按块倒着走；
    /// 段是顺序流，用环形缓冲保留尾部），再按 ts 降序合并取前 N 行。
    /// 来源按 `max_ts` 从新到旧处理，攒够且剩余来源不可能更大就提前停（内存里有最新数据时根本不碰段）。
    pub fn appendRangeWideTail(
        self: *const Engine,
        table: []const u8,
        since: i64,
        until: i64,
        limit: usize,
        out: *std.ArrayList(WideRow),
    ) !?usize {
        const t = self.tables.get(table) orelse return null;
        if (limit == 0) return 0;
        const Src = struct { seg: isize, max_ts: i64 }; // seg < 0 = 内存
        var srcs: std.ArrayList(Src) = .empty;
        defer srcs.deinit(self.gpa);
        if (t.n_blocks > 0) {
            const lb = t.blockAt(t.n_blocks - 1);
            if (lb.len > 0) try srcs.append(self.gpa, .{ .seg = -1, .max_ts = lb.lastTs() });
        }
        for (t.segments.items, 0..) |sg, gi| try srcs.append(self.gpa, .{ .seg = @intCast(gi), .max_ts = sg.max_ts });
        std.mem.sort(Src, srcs.items, {}, struct {
            fn lt(_: void, a: Src, b: Src) bool {
                return a.max_ts > b.max_ts;
            }
        }.lt);

        var cand: std.ArrayList(WideRow) = .empty;
        defer cand.deinit(self.gpa);
        var ring: std.ArrayList(WideRow) = .empty;
        defer ring.deinit(self.gpa);

        for (srcs.items) |src| {
            // 候选已满且本来源最大 ts 不比候选中最小的大 → 进不了前 N，停
            if (cand.items.len >= limit and src.max_ts <= cand.items[cand.items.len - 1].ts) break;
            if (src.seg < 0) {
                var bi: usize = t.n_blocks;
                var got: usize = 0;
                while (bi > 0 and got < limit) {
                    bi -= 1;
                    const b = t.blockAt(bi);
                    if (b.len == 0) continue;
                    if (b.firstTs() > until) continue;
                    if (b.lastTs() < since) break;
                    const rows = b.slice();
                    const lo = lowerBound(rows, since);
                    var hi = upperBound(rows, until);
                    while (hi > lo and got < limit) {
                        hi -= 1;
                        var row: WideRow = .{ .ts = rows[hi].ts };
                        var c: usize = 0;
                        while (c < t.ncols) : (c += 1) row.vals[c] = b.valAt(@intCast(c), hi);
                        try cand.append(self.gpa, row);
                        got += 1;
                    }
                }
            } else {
                const sg = &t.segments.items[@intCast(src.seg)];
                if (sg.max_ts < since or sg.min_ts > until) continue;
                var rd = self.segmentReader(sg, 0xffff) orelse continue;
                defer rd.deinit();
                ring.clearRetainingCapacity();
                try ring.resize(self.gpa, limit);
                var total: usize = 0;
                while (rd.next()) |fr| {
                    for (0..fr.len) |i| {
                        const ts = fr.ts[i];
                        if (ts < since or ts > until) continue;
                        var row: WideRow = .{ .ts = ts };
                        var c: usize = 0;
                        while (c < t.ncols) : (c += 1) row.vals[c] = fr.value(@intCast(c), i);
                        ring.items[total % limit] = row;
                        total += 1;
                    }
                }
                if (total > 0) {
                    const n = @min(total, limit);
                    var k: usize = 0;
                    while (k < n) : (k += 1) try cand.append(self.gpa, ring.items[(total - 1 - k) % limit]);
                }
            }
            std.mem.sort(WideRow, cand.items, {}, struct {
                fn lt(_: void, a: WideRow, b: WideRow) bool {
                    return a.ts > b.ts;
                }
            }.lt);
            if (cand.items.len > limit) cand.shrinkRetainingCapacity(limit);
        }
        const n = @min(limit, cand.items.len);
        try out.appendSlice(self.gpa, cand.items[0..n]);
        return n;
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

test "引擎：块预缺页池（BlockArena）写入正确且 deinit 不泄漏" {
    const gpa = std.testing.allocator;
    var eng = Engine.init(gpa);
    defer eng.deinit();
    try eng.enablePrefault();

    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);
    var pts: std.ArrayList(Point) = .empty;
    defer pts.deinit(gpa);

    // 12 批 × 4000 点，落地顺序打乱 → 中间插入 + 拆块（走 block_gpa → BlockArena）
    const order = [_]usize{ 6, 2, 9, 0, 8, 4, 11, 1, 10, 5, 3, 7 };
    for (order) |b| {
        pts.clearRetainingCapacity();
        var j: usize = 0;
        while (j < 4000) : (j += 1) {
            const ts: i64 = @intCast(b * 4000 + j);
            try pts.append(gpa, .{ .ts = ts, .value = @floatFromInt(ts) });
        }
        buf.clearRetainingCapacity();
        try encodeInsertBatch(gpa, &buf, "pf", pts.items);
        try eng.applyCommand(buf.items);
    }
    const t = eng.getTable("pf").?;
    try std.testing.expectEqual(@as(usize, 12 * 4000), t.rowCount());

    var got: std.ArrayList(Point) = .empty;
    defer got.deinit(gpa);
    _ = (try eng.appendRange("pf", 0, 48_000 - 1, 50_000, &got)).?;
    try std.testing.expectEqual(@as(usize, 48_000), got.items.len);
    var i: usize = 0;
    while (i < 48_000) : (i += 1) try std.testing.expectEqual(@as(i64, @intCast(i)), got.items[i].ts);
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

test "载荷压缩：等步长批量写入压成 op_insert_batch_step（长度减半、聚合一致）" {
    const gpa = std.testing.allocator;
    var eng = Engine.init(gpa);
    defer eng.deinit();
    var eng_raw = Engine.init(gpa);
    defer eng_raw.deinit();

    // 800 点、步长 10 的等步长批；值在 0.5 / 1e300 间交替（既非整数、XOR 又要 9B）→ 值列只能原样，看 op3
    var pts: std.ArrayList(Point) = .empty;
    defer pts.deinit(gpa);
    for (0..800) |i| {
        const v: f64 = if (i % 2 == 0) 0.5 else 1e300;
        try pts.append(gpa, .{ .ts = 1000 + @as(i64, @intCast(i)) * 10, .value = v });
    }
    var raw: std.ArrayList(u8) = .empty;
    defer raw.deinit(gpa);
    try encodeInsertBatch(gpa, &raw, "packed_t", pts.items);
    var small: std.ArrayList(u8) = .empty;
    defer small.deinit(gpa);
    try std.testing.expect(try compactBatchCommand(gpa, &small, raw.items));
    try std.testing.expectEqual(op_insert_batch_step, small.items[0]);
    // 头部多 16 字节（ts0+step），值列 8B/点（原为 16B/点）
    try std.testing.expectEqual(raw.items.len - pts.items.len * 8 + 16, small.items.len);

    try eng.applyCommand(small.items);
    try eng_raw.applyCommand(raw.items);
    const a1 = eng.aggregate("packed_t", 0, 1_000_000).?;
    const a2 = eng_raw.aggregate("packed_t", 0, 1_000_000).?;
    try std.testing.expectEqual(a2.count, a1.count);
    try std.testing.expectEqual(a2.sum, a1.sum);
    try std.testing.expectEqual(a2.first_ts, a1.first_ts);
    try std.testing.expectEqual(a2.last_ts, a1.last_ts);
    try std.testing.expectEqual(a2.min, a1.min);
    try std.testing.expectEqual(a2.max, a1.max);
}

test "载荷压缩：时间戳不等步长时不压缩（返回 false，out 不变）" {
    const gpa = std.testing.allocator;
    var raw: std.ArrayList(u8) = .empty;
    defer raw.deinit(gpa);
    const pts = [_]Point{
        .{ .ts = 1, .value = 1.0 },
        .{ .ts = 2, .value = 2.0 },
        .{ .ts = 5, .value = 3.0 }, // 步长变了
        .{ .ts = 6, .value = 4.0 },
    };
    try encodeInsertBatch(gpa, &raw, "t", &pts);
    var out: std.ArrayList(u8) = .empty;
    defer out.deinit(gpa);
    try out.append(gpa, 0xAA);
    try std.testing.expect(!try compactBatchCommand(gpa, &out, raw.items));
    try std.testing.expectEqual(@as(usize, 1), out.items.len); // out 没被动过
}

test "op_insert_batch_step：降序（负步长）写入正确；坏数据被拒" {
    const gpa = std.testing.allocator;
    var eng = Engine.init(gpa);
    defer eng.deinit();

    // 手工造一条降序等步长命令：ts = 300, 200, 100（step = -100）
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);
    try buf.append(gpa, op_insert_batch_step);
    try appendU16(&buf, gpa, 1);
    try buf.append(gpa, 'd');
    try appendU32(&buf, gpa, 3);
    try appendI64(&buf, gpa, 300);
    try appendI64(&buf, gpa, -100);
    try appendF64(&buf, gpa, 1.0);
    try appendF64(&buf, gpa, 2.0);
    try appendF64(&buf, gpa, 3.0);
    try eng.applyCommand(buf.items);
    const agg = eng.aggregate("d", 0, 1000).?;
    try std.testing.expectEqual(@as(usize, 3), agg.count);
    try std.testing.expectEqual(@as(i64, 100), agg.first_ts);
    try std.testing.expectEqual(@as(i64, 300), agg.last_ts);

    // 截断（少一个 f64）→ BadCommand
    try std.testing.expectError(error.BadCommand, eng.applyCommand(buf.items[0 .. buf.items.len - 8]));

    // 时间戳溢出（ts0=maxInt, step=1, count=3）→ BadCommand
    var over: std.ArrayList(u8) = .empty;
    defer over.deinit(gpa);
    try over.append(gpa, op_insert_batch_step);
    try appendU16(&over, gpa, 1);
    try over.append(gpa, 'd');
    try appendU32(&over, gpa, 3);
    try appendI64(&over, gpa, std.math.maxInt(i64));
    try appendI64(&over, gpa, 1);
    try appendF64(&over, gpa, 1.0);
    try appendF64(&over, gpa, 2.0);
    try appendF64(&over, gpa, 3.0);
    try std.testing.expectError(error.BadCommand, eng.applyCommand(over.items));

    // 非有限值 → BadValue
    var nan_buf: std.ArrayList(u8) = .empty;
    defer nan_buf.deinit(gpa);
    try nan_buf.append(gpa, op_insert_batch_step);
    try appendU16(&nan_buf, gpa, 1);
    try nan_buf.append(gpa, 'n');
    try appendU32(&nan_buf, gpa, 2);
    try appendI64(&nan_buf, gpa, 0);
    try appendI64(&nan_buf, gpa, 1);
    try appendF64(&nan_buf, gpa, std.math.nan(f64));
    try appendF64(&nan_buf, gpa, 1.0);
    try std.testing.expectError(error.BadValue, eng.applyCommand(nan_buf.items));
}

test "值列压缩（整数 delta）：计数器序列压成 op_insert_batch_packed（每点 < 2B）" {
    const gpa = std.testing.allocator;
    var eng = Engine.init(gpa);
    defer eng.deinit();

    var pts: std.ArrayList(Point) = .empty;
    defer pts.deinit(gpa);
    for (0..1000) |i| {
        try pts.append(gpa, .{ .ts = 500 + @as(i64, @intCast(i)) * 5, .value = @floatFromInt(i % 100) });
    }
    var raw: std.ArrayList(u8) = .empty;
    defer raw.deinit(gpa);
    try encodeInsertBatch(gpa, &raw, "cnt_t", pts.items);
    var small: std.ArrayList(u8) = .empty;
    defer small.deinit(gpa);
    try std.testing.expect(try compactBatchCommand(gpa, &small, raw.items));
    try std.testing.expectEqual(op_insert_batch_packed, small.items[0]);
    const head = 1 + 2 + 5 + 4 + 16 + 1; // op + nl + name + count + ts0 + step + venc
    try std.testing.expectEqual(venc_int_delta, small.items[head - 1]);
    try std.testing.expect(small.items.len - head < pts.items.len * 2);
    try std.testing.expect(small.items.len < raw.items.len / 5);

    try eng.applyCommand(small.items);
    var out: std.ArrayList(Point) = .empty;
    defer out.deinit(gpa);
    const n = (try eng.appendRange("cnt_t", 0, std.math.maxInt(i64), 2000, &out)).?;
    try std.testing.expectEqual(pts.items.len, n);
    for (pts.items, out.items) |a, b| {
        try std.testing.expectEqual(a.ts, b.ts);
        try std.testing.expectEqual(@as(u64, @bitCast(a.value)), @as(u64, @bitCast(b.value)));
    }
}

test "值列压缩（XOR varint）：平滑浮点压成 op_insert_batch_packed，位级还原" {
    const gpa = std.testing.allocator;
    var eng = Engine.init(gpa);
    defer eng.deinit();

    var pts: std.ArrayList(Point) = .empty;
    defer pts.deinit(gpa);
    var i: usize = 0;
    while (i < 600) : (i += 1) {
        const bits: u64 = if (i % 2 == 0) 0x3FF8000000000000 else 0x3FF80000000001C2; // 1.5 与 1.5+约1e-13
        try pts.append(gpa, .{ .ts = 1_000_000 + @as(i64, @intCast(i)) * 1000, .value = @bitCast(bits) });
    }
    var raw: std.ArrayList(u8) = .empty;
    defer raw.deinit(gpa);
    try encodeInsertBatch(gpa, &raw, "smooth_t", pts.items);
    var small: std.ArrayList(u8) = .empty;
    defer small.deinit(gpa);
    try std.testing.expect(try compactBatchCommand(gpa, &small, raw.items));
    try std.testing.expectEqual(op_insert_batch_packed, small.items[0]);
    const head = 1 + 2 + 8 + 4 + 16 + 1; // 表名 "smooth_t" 长 8
    try std.testing.expectEqual(venc_xor, small.items[head - 1]);
    try std.testing.expect(small.items.len - head < pts.items.len * 3);

    try eng.applyCommand(small.items);
    var out: std.ArrayList(Point) = .empty;
    defer out.deinit(gpa);
    const n = (try eng.appendRange("smooth_t", 0, std.math.maxInt(i64), 2000, &out)).?;
    try std.testing.expectEqual(pts.items.len, n);
    for (pts.items, out.items) |a, b| {
        try std.testing.expectEqual(a.ts, b.ts);
        try std.testing.expectEqual(@as(u64, @bitCast(a.value)), @as(u64, @bitCast(b.value)));
    }
}

test "op_insert_batch_packed：截断 / 多余字节 / 非法 venc / varint 溢出 都被拒" {
    const gpa = std.testing.allocator;
    var eng = Engine.init(gpa);
    defer eng.deinit();

    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);
    try buf.append(gpa, op_insert_batch_packed);
    try appendU16(&buf, gpa, 1);
    try buf.append(gpa, 'p');
    try appendU32(&buf, gpa, 2);
    try appendI64(&buf, gpa, 10);
    try appendI64(&buf, gpa, 1);
    try buf.append(gpa, venc_int_delta);
    try buf.append(gpa, 2); // zigzag(+1)
    try buf.append(gpa, 2); // zigzag(+1)
    try eng.applyCommand(buf.items);
    const agg = eng.aggregate("p", 0, 100).?;
    try std.testing.expectEqual(@as(usize, 2), agg.count);
    try std.testing.expectEqual(@as(f64, 3.0), agg.sum);

    // 截断
    try std.testing.expectError(error.BadCommand, eng.applyCommand(buf.items[0 .. buf.items.len - 1]));
    // 末尾多余字节
    var extra: std.ArrayList(u8) = .empty;
    defer extra.deinit(gpa);
    try extra.appendSlice(gpa, buf.items);
    try extra.append(gpa, 0);
    try std.testing.expectError(error.BadCommand, eng.applyCommand(extra.items));
    // 非法 venc
    var bad: std.ArrayList(u8) = .empty;
    defer bad.deinit(gpa);
    try bad.appendSlice(gpa, buf.items);
    bad.items[bad.items.len - 3] = 9;
    try std.testing.expectError(error.BadCommand, eng.applyCommand(bad.items));
    // varint 溢出
    var oflow: std.ArrayList(u8) = .empty;
    defer oflow.deinit(gpa);
    try oflow.append(gpa, op_insert_batch_packed);
    try appendU16(&oflow, gpa, 1);
    try oflow.append(gpa, 'p');
    try appendU32(&oflow, gpa, 1);
    try appendI64(&oflow, gpa, 0);
    try appendI64(&oflow, gpa, 1);
    try oflow.append(gpa, venc_xor);
    for (0..10) |_| try oflow.append(gpa, 0xff);
    try oflow.append(gpa, 0x01);
    try std.testing.expectError(error.BadCommand, eng.applyCommand(oflow.items));
}

test "TTL：dropBefore 删掉早于 cutoff 的点（跨块 + 边界块剪前缀），删后仍可写入" {
    const gpa = std.testing.allocator;
    var eng = Engine.init(gpa);
    defer eng.deinit();

    var pts: std.ArrayList(Point) = .empty;
    defer pts.deinit(gpa);
    for (0..3000) |i| {
        try pts.append(gpa, .{ .ts = @intCast(i), .value = @floatFromInt(i) });
    }
    var cmd: std.ArrayList(u8) = .empty;
    defer cmd.deinit(gpa);
    try encodeInsertBatch(gpa, &cmd, "ttl_t", pts.items);
    try eng.applyCommand(cmd.items);
    try std.testing.expectEqual(@as(usize, 3000), eng.getTable("ttl_t").?.rowCount());

    try std.testing.expectEqual(@as(usize, 1500), eng.dropBefore("ttl_t", 1500).?);
    try std.testing.expectEqual(@as(usize, 1500), eng.getTable("ttl_t").?.rowCount());
    try std.testing.expectEqual(@as(i64, 1500), eng.getTable("ttl_t").?.minTs().?);
    try std.testing.expectEqual(@as(i64, 2999), eng.getTable("ttl_t").?.maxTs().?);
    const agg = eng.aggregate("ttl_t", 0, std.math.maxInt(i64)).?;
    try std.testing.expectEqual(@as(usize, 1500), agg.count);
    try std.testing.expectEqual(@as(i64, 1500), agg.first_ts);
    try std.testing.expectEqual(@as(i64, 2999), agg.last_ts);

    // 删空后继续写（块索引清空后从 0 重建）
    try std.testing.expectEqual(@as(usize, 1500), eng.dropBefore("ttl_t", 9999).?);
    try std.testing.expectEqual(@as(usize, 0), eng.getTable("ttl_t").?.rowCount());
    var one: std.ArrayList(u8) = .empty;
    defer one.deinit(gpa);
    try encodeInsert(gpa, &one, "ttl_t", 20000, 7.0);
    try eng.applyCommand(one.items);
    const agg2 = eng.aggregate("ttl_t", 0, std.math.maxInt(i64)).?;
    try std.testing.expectEqual(@as(usize, 1), agg2.count);
    try std.testing.expectEqual(@as(i64, 20000), agg2.first_ts);
    try std.testing.expectEqual(@as(i64, 20000), eng.getTable("ttl_t").?.minTs().?);

    // 表不存在 → null
    try std.testing.expect(eng.dropBefore("nope_t", 1) == null);
}

test "TTL：op_drop_before / op_drop_table 命令可被 apply；坏长度被拒" {
    const gpa = std.testing.allocator;
    var eng = Engine.init(gpa);
    defer eng.deinit();

    var cmd: std.ArrayList(u8) = .empty;
    defer cmd.deinit(gpa);
    try encodeInsertBatch(gpa, &cmd, "t2", &[_]Point{ .{ .ts = 1, .value = 1 }, .{ .ts = 2, .value = 2 }, .{ .ts = 3, .value = 3 } });
    try eng.applyCommand(cmd.items);

    var drop: std.ArrayList(u8) = .empty;
    defer drop.deinit(gpa);
    try encodeDropBefore(gpa, &drop, "t2", 3);
    try eng.applyCommand(drop.items);
    try std.testing.expectEqual(@as(usize, 1), eng.getTable("t2").?.rowCount());
    try std.testing.expectError(error.BadCommand, eng.applyCommand(drop.items[0 .. drop.items.len - 1]));

    var drop_all: std.ArrayList(u8) = .empty;
    defer drop_all.deinit(gpa);
    try encodeDropTable(gpa, &drop_all, "t2");
    try eng.applyCommand(drop_all.items);
    try std.testing.expect(eng.getTable("t2") == null);
    try std.testing.expectEqual(@as(usize, 0), eng.tableCount());
    try std.testing.expectError(error.Truncated, eng.applyCommand(drop_all.items[0..2]));
    // 表不存在时删表是空操作（不报错），保证重放幂等
    try eng.applyCommand(drop_all.items);
}

test "时间窗聚合（INTERVAL）：按 window 分桶，每桶 count/sum/avg/min/max/first_ts/last_ts 正确" {
    const gpa = std.testing.allocator;
    var eng = Engine.init(gpa);
    defer eng.deinit();

    // 10 个点：ts = 1000,2000,...,10000，value = 1..10
    var pts: std.ArrayList(Point) = .empty;
    defer pts.deinit(gpa);
    for (0..10) |i| {
        try pts.append(gpa, .{ .ts = @intCast((i + 1) * 1000), .value = @floatFromInt(i + 1) });
    }
    var cmd: std.ArrayList(u8) = .empty;
    defer cmd.deinit(gpa);
    try encodeInsertBatch(gpa, &cmd, "win_t", pts.items);
    try eng.applyCommand(cmd.items);

    var out: std.ArrayList(Bucket) = .empty;
    defer out.deinit(gpa);
    // window = 2500：桶 [0,2500) [2500,5000) [5000,7500) [7500,10000) [10000,12500)
    try std.testing.expect((try eng.aggregateWindowed("win_t", 0, 20000, 2500, &out)) != null);
    try std.testing.expectEqual(@as(usize, 5), out.items.len);
    try std.testing.expectEqual(@as(i64, 0), out.items[0].start_ts);
    try std.testing.expectEqual(@as(usize, 2), out.items[0].agg.count);
    try std.testing.expectEqual(@as(f64, 3.0), out.items[0].agg.sum);
    try std.testing.expectEqual(@as(f64, 1.5), out.items[0].agg.avg);
    try std.testing.expectEqual(@as(f64, 1.0), out.items[0].agg.min);
    try std.testing.expectEqual(@as(f64, 2.0), out.items[0].agg.max);
    try std.testing.expectEqual(@as(i64, 1000), out.items[0].agg.first_ts);
    try std.testing.expectEqual(@as(i64, 2000), out.items[0].agg.last_ts);
    // 第 3 桶 start=5000：ts 5000,6000,7000 → value 5,6,7（7000/2500=2.8 → 仍属桶 5000）
    try std.testing.expectEqual(@as(i64, 5000), out.items[2].start_ts);
    try std.testing.expectEqual(@as(usize, 3), out.items[2].agg.count);
    try std.testing.expectEqual(@as(f64, 18.0), out.items[2].agg.sum);
    try std.testing.expectEqual(@as(i64, 5000), out.items[2].agg.first_ts);
    try std.testing.expectEqual(@as(i64, 7000), out.items[2].agg.last_ts);
    // 第 4 桶 start=7500：ts 8000,9000 → value 8,9
    try std.testing.expectEqual(@as(i64, 7500), out.items[3].start_ts);
    try std.testing.expectEqual(@as(usize, 2), out.items[3].agg.count);
    try std.testing.expectEqual(@as(f64, 17.0), out.items[3].agg.sum);
    try std.testing.expectEqual(@as(i64, 8000), out.items[3].agg.first_ts);
    try std.testing.expectEqual(@as(i64, 9000), out.items[3].agg.last_ts);
    // 最后一桶 start=10000：ts 10000 → value 10
    try std.testing.expectEqual(@as(i64, 10000), out.items[4].start_ts);
    try std.testing.expectEqual(@as(usize, 1), out.items[4].agg.count);
    try std.testing.expectEqual(@as(f64, 10.0), out.items[4].agg.avg);

    // 区间过滤：只看 [2500, 5000] → 桶 2500 装 ts 3000,4000（5000 落在桶 5000）
    out.clearRetainingCapacity();
    try std.testing.expect((try eng.aggregateWindowed("win_t", 2500, 5000, 2500, &out)) != null);
    try std.testing.expectEqual(@as(usize, 2), out.items.len);
    try std.testing.expectEqual(@as(i64, 2500), out.items[0].start_ts);
    try std.testing.expectEqual(@as(usize, 2), out.items[0].agg.count); // ts 3000,4000
    try std.testing.expectEqual(@as(f64, 7.0), out.items[0].agg.sum);
    try std.testing.expectEqual(@as(i64, 5000), out.items[1].start_ts);
    try std.testing.expectEqual(@as(f64, 5.0), out.items[1].agg.sum);
}

test "时间窗聚合：window 覆盖全区间 == 普通聚合；window<=0 报错；表不存在返回 null" {
    const gpa = std.testing.allocator;
    var eng = Engine.init(gpa);
    defer eng.deinit();

    var pts: std.ArrayList(Point) = .empty;
    defer pts.deinit(gpa);
    for (0..50) |i| {
        try pts.append(gpa, .{ .ts = 1000 + @as(i64, @intCast(i)) * 10, .value = @floatFromInt(i % 7) });
    }
    var cmd: std.ArrayList(u8) = .empty;
    defer cmd.deinit(gpa);
    try encodeInsertBatch(gpa, &cmd, "win_eq", pts.items);
    try eng.applyCommand(cmd.items);

    var out: std.ArrayList(Bucket) = .empty;
    defer out.deinit(gpa);
    try std.testing.expect((try eng.aggregateWindowed("win_eq", 0, 1_000_000, 1_000_000, &out)) != null);
    try std.testing.expectEqual(@as(usize, 1), out.items.len);
    const agg = eng.aggregate("win_eq", 0, 1_000_000).?;
    try std.testing.expectEqual(agg.count, out.items[0].agg.count);
    try std.testing.expectEqual(agg.sum, out.items[0].agg.sum);
    try std.testing.expectEqual(agg.min, out.items[0].agg.min);
    try std.testing.expectEqual(agg.max, out.items[0].agg.max);
    try std.testing.expectEqual(agg.first_ts, out.items[0].agg.first_ts);
    try std.testing.expectEqual(agg.last_ts, out.items[0].agg.last_ts);

    try std.testing.expectError(error.BadWindow, eng.aggregateWindowed("win_eq", 0, 100, 0, &out));
    try std.testing.expectError(error.BadWindow, eng.aggregateWindowed("win_eq", 0, 100, -5, &out));
    try std.testing.expect((try eng.aggregateWindowed("no_such_tbl", 0, 100, 10, &out)) == null);
}

test "时间分区视图：listPartitions 按 partition_ms 归桶（含跨分区边界的块）" {
    const gpa = std.testing.allocator;
    var eng = Engine.init(gpa);
    defer eng.deinit();

    // 900 个点：ts = 0..899（partition_ms=400 → 分区 [0,400) 400 点、[400,800) 400 点、[800,1200) 100 点）
    // 900 点 > block_cap(512)，必然有块跨分区边界
    var pts: std.ArrayList(Point) = .empty;
    defer pts.deinit(gpa);
    for (0..900) |i| {
        try pts.append(gpa, .{ .ts = @intCast(i), .value = @floatFromInt(i % 13) });
    }
    var cmd: std.ArrayList(u8) = .empty;
    defer cmd.deinit(gpa);
    try encodeInsertBatch(gpa, &cmd, "part_t", pts.items);
    try eng.applyCommand(cmd.items);

    var parts: std.ArrayList(Partition) = .empty;
    defer parts.deinit(gpa);
    try std.testing.expect((try eng.listPartitions("part_t", 400, &parts)) != null);
    try std.testing.expectEqual(@as(usize, 3), parts.items.len);
    try std.testing.expectEqual(@as(i64, 0), parts.items[0].start_ts);
    try std.testing.expectEqual(@as(i64, 400), parts.items[0].end_ts);
    try std.testing.expectEqual(@as(usize, 400), parts.items[0].points);
    try std.testing.expectEqual(@as(i64, 0), parts.items[0].min_ts);
    try std.testing.expectEqual(@as(i64, 399), parts.items[0].max_ts);
    try std.testing.expectEqual(@as(i64, 400), parts.items[1].start_ts);
    try std.testing.expectEqual(@as(usize, 400), parts.items[1].points);
    try std.testing.expectEqual(@as(i64, 400), parts.items[1].min_ts);
    try std.testing.expectEqual(@as(i64, 799), parts.items[1].max_ts);
    try std.testing.expectEqual(@as(i64, 800), parts.items[2].start_ts);
    try std.testing.expectEqual(@as(i64, 1200), parts.items[2].end_ts);
    try std.testing.expectEqual(@as(usize, 100), parts.items[2].points);
    try std.testing.expectEqual(@as(i64, 800), parts.items[2].min_ts);
    try std.testing.expectEqual(@as(i64, 899), parts.items[2].max_ts);

    // 表不存在 → null；partition_ms<=0 → BadPartition
    try std.testing.expect((try eng.listPartitions("no_such_tbl", 400, &parts)) == null);
    try std.testing.expectError(error.BadPartition, eng.listPartitions("part_t", 0, &parts));
    try std.testing.expectError(error.BadPartition, eng.listPartitions("part_t", -1, &parts));
}

test "分区级 TTL：dropPartitionsBefore 只删整分区（cutoff 对齐到分区起点）" {
    const gpa = std.testing.allocator;
    var eng = Engine.init(gpa);
    defer eng.deinit();

    // 三个分区 [0,1000) [1000,2000) [2000,3000)，各 10 点
    var pts: std.ArrayList(Point) = .empty;
    defer pts.deinit(gpa);
    for (0..30) |i| {
        try pts.append(gpa, .{ .ts = @intCast(i * 100), .value = 1.0 });
    }
    var cmd: std.ArrayList(u8) = .empty;
    defer cmd.deinit(gpa);
    try encodeInsertBatch(gpa, &cmd, "pttl_t", pts.items);
    try eng.applyCommand(cmd.items);

    // cutoff = 2500 → 对齐到 2000 → 删掉 ts < 2000（两个整分区，20 点），剩下 ts 2000..2900
    try std.testing.expectEqual(@as(usize, 20), eng.dropPartitionsBefore("pttl_t", 1000, 2500).?);
    try std.testing.expectEqual(@as(usize, 10), eng.getTable("pttl_t").?.rowCount());
    try std.testing.expectEqual(@as(i64, 2000), eng.getTable("pttl_t").?.minTs().?);
    // 再删一次（同一 cutoff 已无整分区可删）→ 删 0 点
    try std.testing.expectEqual(@as(usize, 0), eng.dropPartitionsBefore("pttl_t", 1000, 2500).?);
    // 表不存在 → null
    try std.testing.expect(eng.dropPartitionsBefore("no_such_tbl", 1000, 2500) == null);
}

test "分区对齐：alignPartitionCutoff 向下取整（含负数与非法分区）" {
    try std.testing.expectEqual(@as(i64, 2000), Engine.alignPartitionCutoff(1000, 2500));
    try std.testing.expectEqual(@as(i64, 2000), Engine.alignPartitionCutoff(1000, 2000));
    try std.testing.expectEqual(@as(i64, 0), Engine.alignPartitionCutoff(1000, 999));
    try std.testing.expectEqual(@as(i64, -2000), Engine.alignPartitionCutoff(1000, -1500));
    try std.testing.expectEqual(@as(i64, 2500), Engine.alignPartitionCutoff(0, 2500));
    try std.testing.expectEqual(@as(i64, 2500), Engine.alignPartitionCutoff(-5, 2500));
}

test "SST：flushToSegment 落盘后内存变少，聚合/取行/窗口/快照仍一致" {
    const gpa = std.testing.allocator;
    var threaded = std.Io.Threaded.init(gpa, .{});
    defer threaded.deinit();
    const io = threaded.io();

    const dir = "zig-test-tmp/sx-sst-1";
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    var eng = Engine.init(gpa);
    defer eng.deinit();
    try eng.enableSegments(io, dir);

    // 2000 点 ts=0..1999；value = i%13
    var pts: std.ArrayList(Point) = .empty;
    defer pts.deinit(gpa);
    for (0..2000) |i| {
        try pts.append(gpa, .{ .ts = @intCast(i), .value = @floatFromInt(i % 13) });
    }
    var cmd: std.ArrayList(u8) = .empty;
    defer cmd.deinit(gpa);
    try encodeInsertBatch(gpa, &cmd, "sst_t", pts.items);
    try eng.applyCommand(cmd.items);

    const agg_before = eng.aggregate("sst_t", 0, 100_000).?;
    try std.testing.expectEqual(@as(usize, 2000), agg_before.count);

    // 落盘 ts < 1000 的整块（块 512 点：block0=0..511 落盘；block1=512..1023 的 lastTs≥1000 → 停）
    try std.testing.expectEqual(@as(usize, 512), (try eng.flushToSegment("sst_t", 1000)).?);
    const t = eng.getTable("sst_t").?;
    try std.testing.expectEqual(@as(usize, 1488), t.rowCount());
    try std.testing.expectEqual(@as(usize, 1), t.segments.items.len);
    try std.testing.expectEqual(@as(usize, 512), t.segPoints());
    try std.testing.expectEqual(@as(i64, 0), t.minTs().?);
    try std.testing.expectEqual(@as(i64, 1999), t.maxTs().?);

    // 聚合必须与落盘前一致（内存 + 段合并）
    const agg_after = eng.aggregate("sst_t", 0, 100_000).?;
    try std.testing.expectEqual(agg_before.count, agg_after.count);
    try std.testing.expectEqual(agg_before.sum, agg_after.sum);
    try std.testing.expectEqual(agg_before.min, agg_after.min);
    try std.testing.expectEqual(agg_before.max, agg_after.max);
    try std.testing.expectEqual(agg_before.first_ts, agg_after.first_ts);
    try std.testing.expectEqual(agg_before.last_ts, agg_after.last_ts);

    // 区间取行：前 100 行来自段
    var got: std.ArrayList(Point) = .empty;
    defer got.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 100), (try eng.appendRange("sst_t", 0, 100, 100, &got)).?);
    try std.testing.expectEqual(@as(i64, 0), got.items[0].ts);
    try std.testing.expectEqual(@as(i64, 99), got.items[99].ts);

    // 窗口聚合：段 + 内存一起分桶，桶数与总数一致
    var buckets: std.ArrayList(Bucket) = .empty;
    defer buckets.deinit(gpa);
    try std.testing.expect((try eng.aggregateWindowed("sst_t", 0, 100_000, 700, &buckets)) != null);
    var total: usize = 0;
    for (buckets.items) |bk| total += bk.agg.count;
    try std.testing.expectEqual(@as(usize, 2000), total);
    try std.testing.expectEqual(@as(i64, 0), buckets.items[0].start_ts);

    // 第52轮：快照只带段清单（不拷段内容）→ 新引擎开同段目录、回放快照：
    // 段被登记（数据留在段文件里）、内存只恢复内存部分、聚合仍一致
    var snap: std.ArrayList(u8) = .empty;
    defer snap.deinit(gpa);
    try eng.writeSnapshot(gpa, &snap);
    var eng2 = Engine.init(gpa);
    defer eng2.deinit();
    try eng2.enableSegments(io, dir);
    var pos: usize = 0;
    var saw_register = false;
    while (pos + 4 <= snap.items.len) {
        const clen = std.mem.readInt(u32, snap.items[pos..][0..4], .little);
        pos += 4;
        if (pos + clen > snap.items.len) break;
        if (snap.items[pos] == op_register_segment) saw_register = true;
        try eng2.applyCommand(snap.items[pos .. pos + clen]);
        pos += clen;
    }
    try std.testing.expect(saw_register);
    const t2 = eng2.getTable("sst_t").?;
    try std.testing.expectEqual(@as(usize, 1), t2.segments.items.len);
    try std.testing.expectEqual(@as(usize, 512), t2.segPoints());
    try std.testing.expectEqual(@as(usize, 1488), t2.rowCount());
    const agg2 = eng2.aggregate("sst_t", 0, 100_000).?;
    try std.testing.expectEqual(agg_before.count, agg2.count);
    try std.testing.expectEqual(agg_before.sum, agg2.sum);
    try std.testing.expectEqual(agg_before.first_ts, agg2.first_ts);
    try std.testing.expectEqual(agg_before.last_ts, agg2.last_ts);
}

test "SST：TTL dropBefore 处理段（部分过期读回内存；整段过期删文件）" {
    const gpa = std.testing.allocator;
    var threaded = std.Io.Threaded.init(gpa, .{});
    defer threaded.deinit();
    const io = threaded.io();

    const dir = "zig-test-tmp/sx-sst-2";
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    var eng = Engine.init(gpa);
    defer eng.deinit();
    try eng.enableSegments(io, dir);

    var pts: std.ArrayList(Point) = .empty;
    defer pts.deinit(gpa);
    for (0..2000) |i| {
        try pts.append(gpa, .{ .ts = @intCast(i), .value = 1.0 });
    }
    var cmd: std.ArrayList(u8) = .empty;
    defer cmd.deinit(gpa);
    try encodeInsertBatch(gpa, &cmd, "sst_ttl", pts.items);
    try eng.applyCommand(cmd.items);

    // 落盘 ts < 1024（block0 0..511 + block1 512..1023 = 1024 点）
    try std.testing.expectEqual(@as(usize, 1024), (try eng.flushToSegment("sst_ttl", 1024)).?);
    const seg_path = try gpa.dupe(u8, eng.getTable("sst_ttl").?.segments.items[0].path);
    defer gpa.free(seg_path);
    try std.testing.expect(zzig.fsio.exists(io, seg_path));

    // 部分过期：段 max_ts=1023 ≥ 100 且 min_ts=0 < 100 → 段读回内存、删文件与元数据，再按内存路径剪
    try std.testing.expectEqual(@as(usize, 100), eng.dropBefore("sst_ttl", 100).?);
    const t = eng.getTable("sst_ttl").?;
    try std.testing.expectEqual(@as(usize, 0), t.segments.items.len);
    try std.testing.expectEqual(@as(usize, 1900), t.rowCount());
    try std.testing.expectEqual(@as(i64, 100), t.minTs().?);
    try std.testing.expect(!zzig.fsio.exists(io, seg_path));

    // 再落盘一次，然后整段过期：段文件被删 + 段内点数计入删除数
    const flushed2 = (try eng.flushToSegment("sst_ttl", 1024)).?;
    try std.testing.expect(flushed2 > 0);
    try std.testing.expectEqual(@as(usize, 1900), eng.dropBefore("sst_ttl", 5000).?);
    try std.testing.expectEqual(@as(usize, 0), eng.getTable("sst_ttl").?.rowCount());
    try std.testing.expectEqual(@as(usize, 0), eng.getTable("sst_ttl").?.segments.items.len);
}

test "SST：未配置段存储时 flushToSegment 明确报错（不静默成功）" {
    const gpa = std.testing.allocator;
    var eng = Engine.init(gpa);
    defer eng.deinit();
    var cmd: std.ArrayList(u8) = .empty;
    defer cmd.deinit(gpa);
    try encodeInsert(gpa, &cmd, "t", 1, 1.0);
    try eng.applyCommand(cmd.items);
    // 没调 enableSegments → io 未设 → NoIo（先于表存在性检查）
    try std.testing.expectError(error.NoIo, eng.flushToSegment("t", 100));
}

test "SST：自动落盘（keep-last）—— 尾块留内存、段+内存一致；写盘期间表变化则放弃" {
    const gpa = std.testing.allocator;
    var threaded = std.Io.Threaded.init(gpa, .{});
    defer threaded.deinit();
    const io = threaded.io();

    const dir = "zig-test-tmp/sx-sst-3";
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    var eng = Engine.init(gpa);
    defer eng.deinit();
    try eng.enableSegments(io, dir);

    // 3000 点 = 6 个块（5×512 + 440）
    var pts: std.ArrayList(Point) = .empty;
    defer pts.deinit(gpa);
    for (0..3000) |i| {
        try pts.append(gpa, .{ .ts = @intCast(i), .value = @floatFromInt(i % 17) });
    }
    var cmd: std.ArrayList(u8) = .empty;
    defer cmd.deinit(gpa);
    try encodeInsertBatch(gpa, &cmd, "auto_sst", pts.items);
    try eng.applyCommand(cmd.items);
    const agg0 = eng.aggregate("auto_sst", 0, 100_000).?;
    try std.testing.expectEqual(@as(usize, 3000), agg0.count);

    // 表不存在 → null；keep 比块数多 → 没块可落
    try std.testing.expect((try eng.prepareSegmentKeepLast("no_such", 1, 1024)) == null);
    var none = (try eng.prepareSegmentKeepLast("auto_sst", 8, 1024)).?;
    try std.testing.expectEqual(@as(usize, 0), none.blocks);
    none.deinit(gpa);

    // keep_blocks=2 → 落最前 4 块（2048 点），内存余 2 块（952 点）
    var prep = (try eng.prepareSegmentKeepLast("auto_sst", 2, 1024)).?;
    defer prep.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 4), prep.blocks);
    try std.testing.expectEqual(@as(usize, 2048), prep.points);
    try std.testing.expectEqual(@as(i64, 0), prep.min_ts);
    try std.testing.expectEqual(@as(i64, 2047), prep.max_ts);
    const path = try Engine.writeSegmentFile(gpa, io, dir, "auto_sst", 1, &prep);
    try std.testing.expect(eng.commitSegment("auto_sst", &prep, path));
    const t = eng.getTable("auto_sst").?;
    try std.testing.expectEqual(@as(usize, 952), t.rowCount());
    try std.testing.expectEqual(@as(usize, 1), t.segments.items.len);
    try std.testing.expectEqual(@as(usize, 2048), t.segPoints());
    // 段 + 内存聚合一致（段走流式读）
    const agg1 = eng.aggregate("auto_sst", 0, 100_000).?;
    try std.testing.expectEqual(agg0.count, agg1.count);
    try std.testing.expectEqual(agg0.sum, agg1.sum);
    try std.testing.expectEqual(agg0.min, agg1.min);
    try std.testing.expectEqual(agg0.max, agg1.max);
    try std.testing.expectEqual(agg0.first_ts, agg1.first_ts);
    try std.testing.expectEqual(agg0.last_ts, agg1.last_ts);

    // 落盘后继续写（追加到内存尾块）→ 总数仍对
    var one: std.ArrayList(u8) = .empty;
    defer one.deinit(gpa);
    try encodeInsert(gpa, &one, "auto_sst", 3000, 5.0);
    try eng.applyCommand(one.items);
    try std.testing.expectEqual(@as(usize, 953), t.rowCount());
    try std.testing.expectEqual(@as(usize, 3001), eng.aggregate("auto_sst", 0, 100_000).?.count);

    // 写盘期间表变化（gen 变了）→ commit 必须放弃：内存不摘块、刚写的文件删掉
    var prep2 = (try eng.prepareSegmentKeepLast("auto_sst", 1, 1024)).?;
    defer prep2.deinit(gpa);
    try std.testing.expectEqual(@as(usize, 1), prep2.blocks);
    const path2 = try Engine.writeSegmentFile(gpa, io, dir, "auto_sst", 2, &prep2);
    try std.testing.expect(zzig.fsio.exists(io, path2));
    try eng.applyCommand(one.items); // 再写一点 → gen+1
    try std.testing.expect(!eng.commitSegment("auto_sst", &prep2, path2));
    try std.testing.expect(!zzig.fsio.exists(io, path2));
    try std.testing.expectEqual(@as(usize, 1), t.segments.items.len);
    try std.testing.expectEqual(@as(usize, 954), t.rowCount());
}

test "SST：DROP_TABLE 删除段文件（不再残留 sst 目录里的孤儿文件）" {
    const gpa = std.testing.allocator;
    var threaded = std.Io.Threaded.init(gpa, .{});
    defer threaded.deinit();
    const io = threaded.io();

    const dir = "zig-test-tmp/sx-sst-4";
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    var eng = Engine.init(gpa);
    defer eng.deinit();
    try eng.enableSegments(io, dir);

    var pts: std.ArrayList(Point) = .empty;
    defer pts.deinit(gpa);
    for (0..1500) |i| {
        try pts.append(gpa, .{ .ts = @intCast(i), .value = 1.0 });
    }
    var cmd: std.ArrayList(u8) = .empty;
    defer cmd.deinit(gpa);
    try encodeInsertBatch(gpa, &cmd, "drop_sst", pts.items);
    try eng.applyCommand(cmd.items);

    // 前 2 块（0..1023）= 1024 点落盘
    try std.testing.expectEqual(@as(usize, 1024), (try eng.flushToSegment("drop_sst", 1024)).?);
    const seg_path = try gpa.dupe(u8, eng.getTable("drop_sst").?.segments.items[0].path);
    defer gpa.free(seg_path);
    try std.testing.expect(zzig.fsio.exists(io, seg_path));

    // 走命令路径（op_drop_table）删表 → 段文件必须一起删
    var drop: std.ArrayList(u8) = .empty;
    defer drop.deinit(gpa);
    try encodeDropTable(gpa, &drop, "drop_sst");
    try eng.applyCommand(drop.items);
    try std.testing.expect(eng.getTable("drop_sst") == null);
    try std.testing.expect(!zzig.fsio.exists(io, seg_path));
}

test "SST：段文件被截断时流式读只 warn 不崩（已读部分仍返回）" {
    const gpa = std.testing.allocator;
    var threaded = std.Io.Threaded.init(gpa, .{});
    defer threaded.deinit();
    const io = threaded.io();

    const dir = "zig-test-tmp/sx-sst-5";
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    var eng = Engine.init(gpa);
    defer eng.deinit();
    try eng.enableSegments(io, dir);

    var pts: std.ArrayList(Point) = .empty;
    defer pts.deinit(gpa);
    for (0..2000) |i| {
        try pts.append(gpa, .{ .ts = @intCast(i), .value = @floatFromInt(i % 7) });
    }
    var cmd: std.ArrayList(u8) = .empty;
    defer cmd.deinit(gpa);
    try encodeInsertBatch(gpa, &cmd, "bad_sst", pts.items);
    try eng.applyCommand(cmd.items);

    // 前 2 块（1024 点）落盘 → 段文件 2 帧
    try std.testing.expectEqual(@as(usize, 1024), (try eng.flushToSegment("bad_sst", 1024)).?);
    const seg_path = try gpa.dupe(u8, eng.getTable("bad_sst").?.segments.items[0].path);
    defer gpa.free(seg_path);
    const full = try zzig.fsio.readFileAlloc(io, gpa, seg_path, 1 << 20);
    defer gpa.free(full);
    // 截掉后半（后面的帧读不全）
    try zzig.fsio.writeFile(io, seg_path, full[0 .. full.len / 2]);

    // 不崩：内存 976 点 + 段里读得出来的部分
    const agg = eng.aggregate("bad_sst", 0, 100_000).?;
    try std.testing.expect(agg.count >= 976);
    try std.testing.expect(agg.count < 2000);
    var got: std.ArrayList(Point) = .empty;
    defer got.deinit(gpa);
    _ = (try eng.appendRange("bad_sst", 0, 100_000, 5000, &got)).?;
    try std.testing.expect(got.items.len >= 976);
    try std.testing.expect(got.items.len < 2000);
    var buckets: std.ArrayList(Bucket) = .empty;
    defer buckets.deinit(gpa);
    try std.testing.expect((try eng.aggregateWindowed("bad_sst", 0, 100_000, 500, &buckets)) != null);
    var parts: std.ArrayList(Partition) = .empty;
    defer parts.deinit(gpa);
    try std.testing.expect((try eng.listPartitions("bad_sst", 500, &parts)) != null);
    var snap: std.ArrayList(u8) = .empty;
    defer snap.deinit(gpa);
    try eng.writeSnapshot(gpa, &snap);
    try std.testing.expect(snap.items.len > 0);
}

test "SST：段清单命令（op_register_segment）登记段；坏数据被拒" {
    const gpa = std.testing.allocator;
    var eng = Engine.init(gpa);
    defer eng.deinit();

    var cmd: std.ArrayList(u8) = .empty;
    defer cmd.deinit(gpa);
    try encodeRegisterSegment(gpa, &cmd, "t", "t.0.1.sst", 0, 511, 512);

    // 未启用段目录 → NoSstDir（不静默忽略）
    try std.testing.expectError(error.NoSstDir, eng.applyCommand(cmd.items));

    var threaded = std.Io.Threaded.init(gpa, .{});
    defer threaded.deinit();
    const io = threaded.io();
    const dir = "zig-test-tmp/sx-sst-7";
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    try eng.enableSegments(io, dir);

    try eng.applyCommand(cmd.items);
    const t = eng.getTable("t").?;
    try std.testing.expectEqual(@as(usize, 1), t.segments.items.len);
    try std.testing.expectEqual(@as(i64, 0), t.segments.items[0].min_ts);
    try std.testing.expectEqual(@as(i64, 511), t.segments.items[0].max_ts);
    try std.testing.expectEqual(@as(usize, 512), t.segments.items[0].points);
    // 路径由 段目录 + 清单里的文件名 拼出
    try std.testing.expect(std.mem.endsWith(u8, t.segments.items[0].path, "/t.0.1.sst"));

    // 文件名带路径分隔符 / 上跳 → 拒
    var bad: std.ArrayList(u8) = .empty;
    defer bad.deinit(gpa);
    try encodeRegisterSegment(gpa, &bad, "t", "../evil.sst", 0, 1, 1);
    try std.testing.expectError(error.BadCommand, eng.applyCommand(bad.items));
    bad.clearRetainingCapacity();
    try encodeRegisterSegment(gpa, &bad, "t", "sub/x.sst", 0, 1, 1);
    try std.testing.expectError(error.BadCommand, eng.applyCommand(bad.items));
    // 截断 / 长度对不上 → 拒
    try std.testing.expectError(error.Truncated, eng.applyCommand(cmd.items[0..4]));
    try std.testing.expectError(error.BadCommand, eng.applyCommand(cmd.items[0 .. cmd.items.len - 1]));
    // 范围倒挂（min > max）→ 编码时就拒
    bad.clearRetainingCapacity();
    try std.testing.expectError(error.BadRange, encodeRegisterSegment(gpa, &bad, "t", "a.sst", 10, 5, 1));
}

test "SST：启动清理孤儿段（pruneOrphanSegments 只删不被引用的、保留快照引用的）" {
    const gpa = std.testing.allocator;
    var threaded = std.Io.Threaded.init(gpa, .{});
    defer threaded.deinit();
    const io = threaded.io();
    const dir = "zig-test-tmp/sx-sst-8";
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    var eng = Engine.init(gpa);
    defer eng.deinit();
    try eng.enableSegments(io, dir);
    var pts: std.ArrayList(Point) = .empty;
    defer pts.deinit(gpa);
    for (0..1500) |i| {
        try pts.append(gpa, .{ .ts = @intCast(i), .value = 1.0 });
    }
    var cmd: std.ArrayList(u8) = .empty;
    defer cmd.deinit(gpa);
    try encodeInsertBatch(gpa, &cmd, "prune_t", pts.items);
    try eng.applyCommand(cmd.items);
    try std.testing.expectEqual(@as(usize, 1024), (try eng.flushToSegment("prune_t", 1024)).?);
    const seg_path = try gpa.dupe(u8, eng.getTable("prune_t").?.segments.items[0].path);
    defer gpa.free(seg_path);

    // 造两个干扰文件：孤儿 .sst（该删）、非 .sst（不该动）
    const orphan = try std.fmt.allocPrint(gpa, "{s}/orphan.0.9.sst", .{dir});
    defer gpa.free(orphan);
    try zzig.fsio.writeFile(io, orphan, "SXSST001........");
    const other = try std.fmt.allocPrint(gpa, "{s}/keep.txt", .{dir});
    defer gpa.free(other);
    try zzig.fsio.writeFile(io, other, "x");

    // 快照（只带段清单）→ 新引擎（模拟重启）回放 → 只引用 seg_path
    var snap: std.ArrayList(u8) = .empty;
    defer snap.deinit(gpa);
    try eng.writeSnapshot(gpa, &snap);
    var eng2 = Engine.init(gpa);
    defer eng2.deinit();
    try eng2.enableSegments(io, dir);
    var pos: usize = 0;
    while (pos + 4 <= snap.items.len) {
        const clen = std.mem.readInt(u32, snap.items[pos..][0..4], .little);
        pos += 4;
        if (pos + clen > snap.items.len) break;
        try eng2.applyCommand(snap.items[pos .. pos + clen]);
        pos += clen;
    }
    try std.testing.expectEqual(@as(usize, 1), eng2.getTable("prune_t").?.segments.items.len);

    // 孤儿 .sst 被删、被引用的保留、非 .sst 不动
    try std.testing.expectEqual(@as(usize, 1), eng2.pruneOrphanSegments());
    try std.testing.expect(!zzig.fsio.exists(io, orphan));
    try std.testing.expect(zzig.fsio.exists(io, seg_path));
    try std.testing.expect(zzig.fsio.exists(io, other));
    // 数据仍读得出（段 1024 + 内存 476 = 1500）
    try std.testing.expectEqual(@as(usize, 1500), eng2.aggregate("prune_t", 0, 100_000).?.count);
    // 再调一次已无孤儿 → 0
    try std.testing.expectEqual(@as(usize, 0), eng2.pruneOrphanSegments());
    // 段目录不存在（新组）→ 0，不报错
    var eng3 = Engine.init(gpa);
    defer eng3.deinit();
    try eng3.enableSegments(io, "zig-test-tmp/sx-sst-8-none");
    try std.testing.expectEqual(@as(usize, 0), eng3.pruneOrphanSegments());
}

test "第56轮 多列 schema：建表 + 宽帧写入 + 按列聚合/取行 + 乱序 + TTL + 快照回放" {
    const gpa = std.testing.allocator;
    var eng = Engine.init(gpa);
    defer eng.deinit();
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);

    // 建表（3 列）
    try encodeCreateTable(gpa, &buf, "mt", &.{ "cpu", "mem", "disk" });
    try eng.applyCommand(buf.items);
    const t = eng.getTable("mt").?;
    try std.testing.expectEqual(@as(u8, 3), t.ncols);
    try std.testing.expectEqualStrings("cpu", t.colName(0));
    try std.testing.expectEqualStrings("disk", t.colName(2));
    try std.testing.expectEqual(@as(?u8, 2), t.colIndex("disk"));
    try std.testing.expectEqual(@as(?u8, 0), t.colIndex("CPU")); // 不区分大小写
    try std.testing.expect(t.colIndex("nope") == null);

    // 700 行（> block_cap=512，必然拆块）：cpu=i, mem=i*10, disk=100+i
    const n: usize = 700;
    const pts = try gpa.alloc(Point, n);
    defer gpa.free(pts);
    const c1 = try gpa.alloc(f64, n);
    defer gpa.free(c1);
    const c2 = try gpa.alloc(f64, n);
    defer gpa.free(c2);
    for (0..n) |i| {
        pts[i] = .{ .ts = @intCast(i * 10), .value = @floatFromInt(i) };
        c1[i] = @floatFromInt(i * 10);
        c2[i] = @floatFromInt(100 + i);
    }
    buf.clearRetainingCapacity();
    try encodeInsertWide(gpa, &buf, "mt", pts, &.{ c1, c2 });
    try eng.applyCommand(buf.items);
    try std.testing.expectEqual(n, t.rowCount());

    // 按列聚合（列 0 兼容旧接口）
    const a0 = eng.aggregate("mt", 0, 6990).?;
    try std.testing.expectEqual(n, a0.count);
    try std.testing.expectEqual(@as(f64, 699.0), a0.max);
    const a1 = eng.aggregateCol("mt", 1, 0, 6990).?;
    try std.testing.expectEqual(n, a1.count);
    try std.testing.expectEqual(@as(f64, 6990.0), a1.max);
    try std.testing.expectEqual(@as(f64, 2446500.0), a1.sum);
    const a2 = eng.aggregateCol("mt", 2, 0, 6990).?;
    try std.testing.expectEqual(@as(f64, 100.0), a2.min);
    try std.testing.expectEqual(@as(f64, 799.0), a2.max);
    try std.testing.expect(eng.aggregateCol("mt", 3, 0, 6990) == null); // 列越界

    // 窗口聚合（按列）
    var buckets: std.ArrayList(Bucket) = .empty;
    defer buckets.deinit(gpa);
    _ = try eng.aggregateWindowedCol("mt", 2, 0, 999, 1000, &buckets);
    try std.testing.expectEqual(@as(usize, 1), buckets.items.len);
    try std.testing.expectEqual(@as(usize, 100), buckets.items[0].agg.count);
    try std.testing.expectEqual(@as(f64, 100.0), buckets.items[0].agg.min);
    try std.testing.expectEqual(@as(f64, 199.0), buckets.items[0].agg.max);

    // 宽行（SELECT * 用）
    var rows: std.ArrayList(WideRow) = .empty;
    defer rows.deinit(gpa);
    _ = try eng.appendRangeWide("mt", 100, 120, 10, &rows);
    try std.testing.expectEqual(@as(usize, 3), rows.items.len); // ts = 100 / 110 / 120
    try std.testing.expectEqual(@as(i64, 100), rows.items[0].ts);
    try std.testing.expectEqual(@as(f64, 10.0), rows.items[0].vals[0]);
    try std.testing.expectEqual(@as(f64, 100.0), rows.items[0].vals[1]);
    try std.testing.expectEqual(@as(f64, 110.0), rows.items[0].vals[2]);

    // 单列取行（第 2 列）
    var colrows: std.ArrayList(Point) = .empty;
    defer colrows.deinit(gpa);
    _ = try eng.appendRangeCol("mt", 2, 0, 6990, 5000, &colrows);
    try std.testing.expectEqual(n, colrows.items.len);
    try std.testing.expectEqual(@as(f64, 100.0), colrows.items[0].value);
    try std.testing.expectEqual(@as(f64, 799.0), colrows.items[n - 1].value);

    // 乱序宽帧（中间插入 3 行，走 insertAscendingMid / insertPoint 路径）
    const mid_pts = [_]Point{
        .{ .ts = 15, .value = 1.5 },
        .{ .ts = 25, .value = 2.5 },
        .{ .ts = 35, .value = 3.5 },
    };
    const m1 = [_]f64{ 15.0, 25.0, 35.0 };
    const m2 = [_]f64{ 115.0, 125.0, 135.0 };
    buf.clearRetainingCapacity();
    try encodeInsertWide(gpa, &buf, "mt", &mid_pts, &.{ &m1, &m2 });
    try eng.applyCommand(buf.items);
    try std.testing.expectEqual(n + 3, t.rowCount());
    rows.clearRetainingCapacity();
    _ = try eng.appendRangeWide("mt", 15, 35, 10, &rows);
    try std.testing.expectEqual(@as(usize, 5), rows.items.len); // 15/20/25/30/35
    try std.testing.expectEqual(@as(i64, 15), rows.items[0].ts);
    try std.testing.expectEqual(@as(f64, 15.0), rows.items[0].vals[1]);
    try std.testing.expectEqual(@as(f64, 115.0), rows.items[0].vals[2]);
    try std.testing.expectEqual(@as(i64, 25), rows.items[2].ts);
    try std.testing.expectEqual(@as(f64, 125.0), rows.items[2].vals[2]);
    try std.testing.expectEqual(@as(f64, 135.0), rows.items[4].vals[2]);

    // 降序宽帧（乱序整批）
    const desc_pts = [_]Point{
        .{ .ts = 95, .value = 9.5 },
        .{ .ts = 85, .value = 8.5 },
    };
    const d1 = [_]f64{ 95.0, 85.0 };
    const d2 = [_]f64{ 195.0, 185.0 };
    buf.clearRetainingCapacity();
    try encodeInsertWide(gpa, &buf, "mt", &desc_pts, &.{ &d1, &d2 });
    try eng.applyCommand(buf.items);
    try std.testing.expectEqual(n + 5, t.rowCount());
    rows.clearRetainingCapacity();
    _ = try eng.appendRangeWide("mt", 85, 95, 10, &rows);
    try std.testing.expectEqual(@as(usize, 3), rows.items.len); // 85/90/95
    try std.testing.expectEqual(@as(i64, 85), rows.items[0].ts);
    try std.testing.expectEqual(@as(f64, 185.0), rows.items[0].vals[2]);
    try std.testing.expectEqual(@as(i64, 95), rows.items[2].ts);
    try std.testing.expectEqual(@as(f64, 195.0), rows.items[2].vals[2]);
    try std.testing.expectEqual(@as(f64, 9.0), rows.items[1].vals[0]);

    // TTL：删 ts < 1000 的点（100 个整点 + 上面的 5 个乱序点）——列也一起剪
    const removed = eng.dropBefore("mt", 1000).?;
    try std.testing.expectEqual(@as(usize, 105), removed);
    try std.testing.expectEqual(n + 5 - 105, t.rowCount());
    rows.clearRetainingCapacity();
    _ = try eng.appendRangeWide("mt", 0, 100000, 1, &rows);
    try std.testing.expectEqual(@as(usize, 1), rows.items.len);
    try std.testing.expectEqual(@as(i64, 1000), rows.items[0].ts);
    try std.testing.expectEqual(@as(f64, 100.0), rows.items[0].vals[0]);
    try std.testing.expectEqual(@as(f64, 1000.0), rows.items[0].vals[1]);
    try std.testing.expectEqual(@as(f64, 200.0), rows.items[0].vals[2]);

    // 快照序列化 + 回放（列数/列名/数据都要保住）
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
    const t2 = eng2.getTable("mt").?;
    try std.testing.expectEqual(@as(u8, 3), t2.ncols);
    try std.testing.expectEqualStrings("mem", t2.colName(1));
    try std.testing.expectEqual(t.rowCount(), t2.rowCount());
    // TTL 之后的两边对拍（列 2）
    const a2_after = eng.aggregateCol("mt", 2, 0, 6990).?;
    const a2b = eng2.aggregateCol("mt", 2, 0, 6990).?;
    try std.testing.expectEqual(@as(usize, 600), a2_after.count);
    try std.testing.expectEqual(a2_after.count, a2b.count);
    try std.testing.expectEqual(a2_after.max, a2b.max);
    try std.testing.expectEqual(a2_after.sum, a2b.sum);
}

test "第56轮 多列 schema：宽帧/建表的坏数据与列数不匹配被拒" {
    const gpa = std.testing.allocator;
    var eng = Engine.init(gpa);
    defer eng.deinit();
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);

    // 编码期校验
    try std.testing.expectError(error.BadSchema, encodeCreateTable(gpa, &buf, "t", &.{}));
    var long_buf: [max_col_name + 1]u8 = @splat('x');
    const too_long: []const u8 = &long_buf;
    try std.testing.expectError(error.BadSchema, encodeCreateTable(gpa, &buf, "t", &.{too_long}));
    try std.testing.expectError(error.BadTableName, encodeCreateTable(gpa, &buf, "", &.{"a"}));
    const pts = [_]Point{.{ .ts = 1, .value = 1.0 }};
    const bad = [_]f64{std.math.inf(f64)};
    try std.testing.expectError(error.BadValue, encodeInsertWide(gpa, &buf, "t", &pts, &.{&bad}));
    const wrong_len = [_]f64{ 1.0, 2.0 };
    try std.testing.expectError(error.BadBatchSize, encodeInsertWide(gpa, &buf, "t", &pts, &.{&wrong_len}));

    // 宽写入目标表不存在 → SchemaMismatch
    const col1 = [_]f64{7.0};
    try encodeInsertWide(gpa, &buf, "nope", &pts, &.{&col1});
    try std.testing.expectError(error.SchemaMismatch, eng.applyCommand(buf.items));

    // 建表 2 列，再发 3 列的宽帧 → SchemaMismatch
    buf.clearRetainingCapacity();
    try encodeCreateTable(gpa, &buf, "m2", &.{ "a", "b" });
    try eng.applyCommand(buf.items);
    buf.clearRetainingCapacity();
    try encodeInsertWide(gpa, &buf, "m2", &pts, &.{ &col1, &col1 });
    try std.testing.expectError(error.SchemaMismatch, eng.applyCommand(buf.items));
    // 列数冲突的建表命令也被拒
    buf.clearRetainingCapacity();
    try encodeCreateTable(gpa, &buf, "m2", &.{"only"});
    try std.testing.expectError(error.SchemaMismatch, eng.applyCommand(buf.items));
    // 同 schema 重复建表是幂等的
    buf.clearRetainingCapacity();
    try encodeCreateTable(gpa, &buf, "m2", &.{ "a", "b" });
    try eng.applyCommand(buf.items);

    // 截断 / 多余字节的宽帧被拒
    buf.clearRetainingCapacity();
    try encodeInsertWide(gpa, &buf, "m2", &pts, &.{&col1});
    const good_len = buf.items.len;
    try std.testing.expectError(error.BadCommand, eng.applyCommand(buf.items[0 .. good_len - 1]));
    try std.testing.expectError(error.BadCommand, eng.applyCommand(buf.items[0 .. good_len - 3]));
}

test "第57轮 超级表：建 super table + 按 tag 写子表 + 子表各自聚合 + 快照回放" {
    const gpa = std.testing.allocator;
    var eng = Engine.init(gpa);
    defer eng.deinit();
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);

    // 建超级表：2 个值列（cpu/mem）+ 2 个 tag（host/idc）
    try encodeCreateStable(gpa, &buf, "st", &.{ "cpu", "mem" }, &.{ "host", "idc" });
    try eng.applyCommand(buf.items);
    const st = eng.getStable("st").?;
    try std.testing.expectEqual(@as(u8, 2), st.ncols);
    try std.testing.expectEqual(@as(u8, 2), st.ntags);
    try std.testing.expectEqualStrings("cpu", st.colName(0));
    try std.testing.expectEqualStrings("host", st.tagName(0));
    try std.testing.expectEqualStrings("idc", st.tagName(1));
    try std.testing.expectEqual(@as(?u8, 1), st.tagIndex("IDC")); // 不区分大小写
    try std.testing.expectEqual(@as(?u8, 1), st.colIndex("mem"));
    try std.testing.expect(st.tagIndex("nope") == null);
    // 重复建超级表幂等；列数冲突报错
    buf.clearRetainingCapacity();
    try encodeCreateStable(gpa, &buf, "st", &.{ "cpu", "mem" }, &.{ "host", "idc" });
    try eng.applyCommand(buf.items);
    buf.clearRetainingCapacity();
    try encodeCreateStable(gpa, &buf, "st", &.{"only"}, &.{"host"});
    try std.testing.expectError(error.SchemaMismatch, eng.applyCommand(buf.items));

    // 子表 1：host=h1, idc=i1（2 行）
    const pts1 = [_]Point{ .{ .ts = 1, .value = 1.0 }, .{ .ts = 2, .value = 2.0 } };
    const mem1 = [_]f64{ 10.0, 20.0 };
    buf.clearRetainingCapacity();
    try encodeInsertChild(gpa, &buf, "st", &.{ "h1", "i1" }, &pts1, &.{&mem1});
    try eng.applyCommand(buf.items);
    // 子表 2：host=h2, idc=i1（1 行）
    const pts2 = [_]Point{.{ .ts = 5, .value = 5.0 }};
    const mem2 = [_]f64{50.0};
    buf.clearRetainingCapacity();
    try encodeInsertChild(gpa, &buf, "st", &.{ "h2", "i1" }, &pts2, &.{&mem2});
    try eng.applyCommand(buf.items);
    // 同 tag 再写 → 落到同一个子表，不新建
    buf.clearRetainingCapacity();
    try encodeInsertChild(gpa, &buf, "st", &.{ "h1", "i1" }, &pts2, &.{&mem2});
    try eng.applyCommand(buf.items);

    try std.testing.expectEqual(@as(usize, 2), st.children.items.len);
    try std.testing.expectEqualStrings("h1", st.children.items[0].tagValue(0));
    try std.testing.expectEqualStrings("i1", st.children.items[0].tagValue(1));
    const c0 = eng.getTable(st.children.items[0].table).?;
    const c1 = eng.getTable(st.children.items[1].table).?;
    try std.testing.expect(c0.hidden and c1.hidden);
    try std.testing.expectEqual(@as(usize, 3), c0.rowCount()); // 2 + 1
    try std.testing.expectEqual(@as(usize, 1), c1.rowCount());
    // 子表按列聚合：子表 0 的 mem = 10+20+50 = 80，cpu = 1+2+5 = 8
    try std.testing.expectEqual(@as(f64, 80.0), eng.aggregateCol(c0.name, 1, 0, 100).?.sum);
    try std.testing.expectEqual(@as(f64, 8.0), eng.aggregateCol(c0.name, 0, 0, 100).?.sum);
    try std.testing.expectEqual(@as(f64, 50.0), eng.aggregateCol(c1.name, 1, 0, 100).?.sum);

    // tag 数不匹配 → BadTagCount；超级表不存在 → SchemaMismatch
    buf.clearRetainingCapacity();
    try encodeInsertChild(gpa, &buf, "st", &.{"h1"}, &pts2, &.{&mem2});
    try std.testing.expectError(error.BadTagCount, eng.applyCommand(buf.items));
    buf.clearRetainingCapacity();
    try encodeInsertChild(gpa, &buf, "nope", &.{ "a", "b" }, &pts2, &.{&mem2});
    try std.testing.expectError(error.SchemaMismatch, eng.applyCommand(buf.items));

    // 快照回放：超级表定义 + 子表 tag + 子表数据都要保住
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
    const st2 = eng2.getStable("st").?;
    try std.testing.expectEqual(@as(usize, 2), st2.children.items.len);
    try std.testing.expectEqualStrings("h2", st2.children.items[1].tagValue(0));
    try std.testing.expectEqual(@as(f64, 80.0), eng2.aggregateCol(st2.children.items[0].table, 1, 0, 100).?.sum);
    try std.testing.expectEqual(@as(f64, 50.0), eng2.aggregateCol(st2.children.items[1].table, 1, 0, 100).?.sum);

    // 删超级表 → 子表一并删除
    try std.testing.expect(eng2.dropTable("st"));
    try std.testing.expect(eng2.getStable("st") == null);
    try std.testing.expect(eng2.tableCount() == 0);
}

test "第59轮 子表哈希索引：按 tag 值 O(1) 定位子表（幂等 / 未命中 null / 删表后索引干净）" {
    const gpa = std.testing.allocator;
    var eng = Engine.init(gpa);
    defer eng.deinit();
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);

    try encodeCreateStable(gpa, &buf, "st", &.{ "cpu", "mem" }, &.{ "host", "idc" });
    try eng.applyCommand(buf.items);
    const st = eng.getStable("st").?;
    try std.testing.expectEqual(@as(usize, 0), st.child_index.count());

    const pts = [_]Point{.{ .ts = 1, .value = 1.0 }};
    const mem = [_]f64{10.0};
    const tag_sets = [_][2][]const u8{
        .{ "h1", "i1" },
        .{ "h2", "i1" },
        .{ "h1", "i2" }, // 与第一组只差第 2 个 tag
    };
    for (tag_sets) |ts| {
        buf.clearRetainingCapacity();
        try encodeInsertChild(gpa, &buf, "st", &.{ ts[0], ts[1] }, &pts, &.{&mem});
        try eng.applyCommand(buf.items);
    }
    try std.testing.expectEqual(@as(usize, 3), st.children.items.len);
    try std.testing.expectEqual(@as(usize, 3), st.child_index.count());

    // 命中：返回的正是那个子表的下标（表名与 children 一致）
    const ix0 = st.findChildIndex(&.{ "h1", "i1" }).?;
    const ix1 = st.findChildIndex(&.{ "h2", "i1" }).?;
    const ix2 = st.findChildIndex(&.{ "h1", "i2" }).?;
    try std.testing.expectEqual(@as(usize, 0), ix0);
    try std.testing.expectEqual(@as(usize, 1), ix1);
    try std.testing.expectEqual(@as(usize, 2), ix2);
    try std.testing.expectEqualStrings("h1", st.children.items[ix0].tagValue(0));
    try std.testing.expectEqualStrings("i2", st.children.items[ix2].tagValue(1));
    // 未命中 / 非法参数
    try std.testing.expect(st.findChildIndex(&.{ "h9", "i1" }) == null);
    try std.testing.expect(st.findChildIndex(&.{ "h1", "i9" }) == null);
    try std.testing.expect(st.findChildIndex(&.{"h1"}) == null); // tag 个数不对
    const too_long: [max_tag_len + 1]u8 = @splat('x');
    try std.testing.expect(st.findChildIndex(&.{ "h1", &too_long }) == null);

    // 幂等：同一组 tag 再写不新增子表、索引条数不变、表名不变
    const before = st.children.items.len;
    buf.clearRetainingCapacity();
    try encodeInsertChild(gpa, &buf, "st", &.{ "h1", "i1" }, &pts, &.{&mem});
    try eng.applyCommand(buf.items);
    try std.testing.expectEqual(before, st.children.items.len);
    try std.testing.expectEqual(before, st.child_index.count());
    try std.testing.expectEqual(@as(usize, 0), st.findChildIndex(&.{ "h1", "i1" }).?);
    try std.testing.expectEqual(@as(usize, 2), eng.getTable(st.children.items[0].table).?.rowCount());

    // 第 4 组 tag（表长大到需要扩容）后索引仍能命中
    buf.clearRetainingCapacity();
    try encodeInsertChild(gpa, &buf, "st", &.{ "h3", "i3" }, &pts, &.{&mem});
    try eng.applyCommand(buf.items);
    try std.testing.expectEqual(@as(usize, 4), st.children.items.len);
    try std.testing.expectEqual(@as(usize, 4), st.child_index.count());
    try std.testing.expectEqual(@as(usize, 3), st.findChildIndex(&.{ "h3", "i3" }).?);

    // 删超级表 → 子表与索引一起没了；重建同名超级表后索引是空的
    try std.testing.expect(eng.dropTable("st"));
    try std.testing.expect(eng.getStable("st") == null);
    try std.testing.expectEqual(@as(usize, 0), eng.tableCount());
    buf.clearRetainingCapacity();
    try encodeCreateStable(gpa, &buf, "st", &.{ "cpu", "mem" }, &.{ "host", "idc" });
    try eng.applyCommand(buf.items);
    const st2 = eng.getStable("st").?;
    try std.testing.expectEqual(@as(usize, 0), st2.children.items.len);
    try std.testing.expectEqual(@as(usize, 0), st2.child_index.count());
    try std.testing.expect(st2.findChildIndex(&.{ "h1", "i1" }) == null);
}

test "第62轮 块/段级预聚合摘要：跨块聚合正确 + 块被改后摘要失效 + 段摘要缓存" {
    const gpa = std.testing.allocator;
    var threaded = std.Io.Threaded.init(gpa, .{});
    defer threaded.deinit();
    const io = threaded.io();

    const dir = "zig-test-tmp/sx-stat62";
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    var eng = Engine.init(gpa);
    defer eng.deinit();
    try eng.enableSegments(io, dir);

    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);
    var pts: std.ArrayList(Point) = .empty;
    defer pts.deinit(gpa);

    // 1500 点（ts 0..1499，value = ts）→ 3 个块（512/512/476）
    for (0..1500) |i| try pts.append(gpa, .{ .ts = @intCast(i), .value = @floatFromInt(i) });
    try encodeInsertBatch(gpa, &buf, "st62", pts.items);
    try eng.applyCommand(buf.items);

    const a1 = eng.aggregate("st62", 0, 100_000).?;
    try std.testing.expectEqual(@as(usize, 1500), a1.count);
    try std.testing.expectEqual(@as(f64, 0.0), a1.min);
    try std.testing.expectEqual(@as(f64, 1499.0), a1.max);
    try std.testing.expectEqual(@as(f64, 1_124_250.0), a1.sum); // sum(0..1499)
    try std.testing.expectEqual(@as(i64, 0), a1.first_ts);
    try std.testing.expectEqual(@as(i64, 1499), a1.last_ts);
    // 块级摘要已缓存（3 个块，第 0 列摘要位置 1）
    {
        const t0 = eng.getTable("st62").?;
        try std.testing.expectEqual(@as(usize, 3), t0.n_blocks);
        try std.testing.expect((t0.blockAt(0).stat_mask & 1) != 0);
        try std.testing.expect((t0.blockAt(2).stat_mask & 1) != 0);
    }

    // 追加 300 点（1500..1799）→ 尾块被改，摘要必须失效后重算
    pts.clearRetainingCapacity();
    for (1500..1800) |i| try pts.append(gpa, .{ .ts = @intCast(i), .value = @floatFromInt(i) });
    buf.clearRetainingCapacity();
    try encodeInsertBatch(gpa, &buf, "st62", pts.items);
    try eng.applyCommand(buf.items);
    const a2 = eng.aggregate("st62", 0, 100_000).?;
    try std.testing.expectEqual(@as(usize, 1800), a2.count);
    try std.testing.expectEqual(@as(f64, 1799.0), a2.max);
    try std.testing.expectEqual(@as(i64, 1799), a2.last_ts);
    try std.testing.expectEqual(@as(f64, 1_124_250.0 + 494_850.0), a2.sum); // sum(1500..1799)=494850

    // 乱序（中间）插入 1 点：ts=100（重复 ts 允许），value=100 → 走 insertPoint 改块 0，摘要失效
    pts.clearRetainingCapacity();
    try pts.append(gpa, .{ .ts = 100, .value = 100.0 });
    buf.clearRetainingCapacity();
    try encodeInsertBatch(gpa, &buf, "st62", pts.items);
    try eng.applyCommand(buf.items);
    const a3 = eng.aggregate("st62", 0, 100_000).?;
    try std.testing.expectEqual(@as(usize, 1801), a3.count);
    try std.testing.expectEqual(@as(f64, 1_124_250.0 + 494_850.0 + 100.0), a3.sum);

    // 区间聚合（两端都切在块里）：中间整块走摘要、两端边界块逐点 —— 数值必须与逐点一致
    const mid = eng.aggregate("st62", 600, 1200).?;
    try std.testing.expectEqual(@as(usize, 601), mid.count);
    try std.testing.expectEqual(@as(f64, 600.0), mid.min);
    try std.testing.expectEqual(@as(f64, 1200.0), mid.max);
    try std.testing.expectEqual(@as(f64, 540_900.0), mid.sum); // sum(600..1200) = (600+1200)*601/2 = 540900

    // SST：把最旧的整块落盘（ts < 600），再聚合 → 段走摘要缓存，结果与落盘前一致
    _ = try eng.flushToSegment("st62", 600);
    const tseg = eng.getTable("st62").?;
    try std.testing.expectEqual(@as(usize, 1), tseg.segments.items.len);
    try std.testing.expectEqual(@as(u8, 0), tseg.segments.items[0].stat_mask); // 还没算过
    const a4 = eng.aggregate("st62", 0, 100_000).?;
    try std.testing.expectEqual(a3.count, a4.count);
    try std.testing.expectEqual(a3.min, a4.min);
    try std.testing.expectEqual(a3.max, a4.max);
    try std.testing.expectEqual(a3.sum, a4.sum);
    try std.testing.expectEqual(a3.first_ts, a4.first_ts);
    try std.testing.expectEqual(a3.last_ts, a4.last_ts);
    try std.testing.expect((tseg.segments.items[0].stat_mask & 1) != 0); // 段摘要已缓存
    // 再聚合一次（段摘要命中缓存）结果不变
    const a5 = eng.aggregate("st62", 0, 100_000).?;
    try std.testing.expectEqual(a4.count, a5.count);
    try std.testing.expectEqual(a4.sum, a5.sum);

    // 只有段在（内存被清空）时的聚合：整段命中摘要
    const a6 = eng.aggregate("st62", 0, 100).?; // 只在段内（块 0 的数据 0..255 等）
    try std.testing.expect(a6.count > 0);
    try std.testing.expectEqual(@as(f64, 0.0), a6.min);
}

test "第66轮 first/last 聚合：first_val/last_val 正确（内存 / 段 / need_bounds 跳过摘要 / 窗口桶同口径）" {
    const gpa = std.testing.allocator;
    var threaded = std.Io.Threaded.init(gpa, .{});
    defer threaded.deinit();
    const io = threaded.io();

    const dir = "zig-test-tmp/sx-fl66";
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    var eng = Engine.init(gpa);
    defer eng.deinit();
    try eng.enableSegments(io, dir);

    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);
    var pts: std.ArrayList(Point) = .empty;
    defer pts.deinit(gpa);
    var buckets: std.ArrayList(Bucket) = .empty;
    defer buckets.deinit(gpa);

    // 1500 点：ts = i，value = i % 7（0..6）→ 首末值跟 min/max 区分得开
    for (0..1500) |i| try pts.append(gpa, .{ .ts = @intCast(i), .value = @floatFromInt(i % 7) });
    try encodeInsertBatch(gpa, &buf, "t66", pts.items);
    try eng.applyCommand(buf.items);

    // 内存全表：first_ts=0 → 0%7=0；last_ts=1499 → 1499%7=1
    const a0 = eng.aggregateColBounds("t66", 0, 0, 100_000, true).?;
    try std.testing.expectEqual(@as(usize, 1500), a0.count);
    try std.testing.expectEqual(@as(i64, 0), a0.first_ts);
    try std.testing.expectEqual(@as(i64, 1499), a0.last_ts);
    try std.testing.expectEqual(@as(f64, 0.0), a0.first_val);
    try std.testing.expectEqual(@as(f64, 1.0), a0.last_val);
    try std.testing.expectEqual(@as(f64, 6.0), a0.max);

    // 区间（两端都切在块里）：600%7=5；1200%7=3
    const a1 = eng.aggregateColBounds("t66", 0, 600, 1200, true).?;
    try std.testing.expectEqual(@as(usize, 601), a1.count);
    try std.testing.expectEqual(@as(i64, 600), a1.first_ts);
    try std.testing.expectEqual(@as(i64, 1200), a1.last_ts);
    try std.testing.expectEqual(@as(f64, 5.0), a1.first_val);
    try std.testing.expectEqual(@as(f64, 3.0), a1.last_val);

    // 落盘一半（段 0..1023、内存 1024..1499）：need_bounds 必须跳过段级摘要（stat_mask 仍 0）且首末值正确
    _ = try eng.flushToSegment("t66", 1024);
    const a2 = eng.aggregateColBounds("t66", 0, 0, 100_000, true).?;
    try std.testing.expectEqual(@as(usize, 1500), a2.count);
    try std.testing.expectEqual(@as(f64, 0.0), a2.first_val);
    try std.testing.expectEqual(@as(f64, 1.0), a2.last_val);
    {
        const t0 = eng.getTable("t66").?;
        try std.testing.expectEqual(@as(u8, 0), t0.segments.items[0].stat_mask); // 摘要路径被跳过
    }
    // 不限 need_bounds 的同一查询仍走段级摘要（stat_mask 置位），count / first_ts 不受影响
    const a2b = eng.aggregate("t66", 0, 100_000).?;
    try std.testing.expectEqual(@as(usize, 1500), a2b.count);
    try std.testing.expectEqual(@as(i64, 0), a2b.first_ts);
    {
        const t0 = eng.getTable("t66").?;
        try std.testing.expect((t0.segments.items[0].stat_mask & 1) != 0);
    }

    // 窗口聚合（need_bounds）：桶 [0,1000) 首 0%7=0 / 末 999%7=5；桶 [1000,2000) 首 1000%7=6 / 末 1499%7=1
    _ = try eng.aggregateWindowedColBounds("t66", 0, 0, 100_000, 1000, true, &buckets);
    try std.testing.expectEqual(@as(usize, 2), buckets.items.len);
    try std.testing.expectEqual(@as(usize, 1000), buckets.items[0].agg.count);
    try std.testing.expectEqual(@as(f64, 0.0), buckets.items[0].agg.first_val);
    try std.testing.expectEqual(@as(f64, 5.0), buckets.items[0].agg.last_val);
    try std.testing.expectEqual(@as(usize, 500), buckets.items[1].agg.count);
    try std.testing.expectEqual(@as(f64, 6.0), buckets.items[1].agg.first_val);
    try std.testing.expectEqual(@as(f64, 1.0), buckets.items[1].agg.last_val);

    // 全落盘（只剩段）后再查：不是靠内存碰巧对
    _ = try eng.flushToSegment("t66", 100_000);
    const t1 = eng.getTable("t66").?;
    try std.testing.expectEqual(@as(usize, 0), t1.rowCount());
    const a3 = eng.aggregateColBounds("t66", 0, 0, 100_000, true).?;
    try std.testing.expectEqual(@as(usize, 1500), a3.count);
    try std.testing.expectEqual(@as(i64, 0), a3.first_ts);
    try std.testing.expectEqual(@as(i64, 1499), a3.last_ts);
    try std.testing.expectEqual(@as(f64, 0.0), a3.first_val);
    try std.testing.expectEqual(@as(f64, 1.0), a3.last_val);
    buckets.clearRetainingCapacity();
    _ = try eng.aggregateWindowedColBounds("t66", 0, 0, 100_000, 1000, true, &buckets);
    try std.testing.expectEqual(@as(usize, 2), buckets.items.len);
    try std.testing.expectEqual(@as(f64, 0.0), buckets.items[0].agg.first_val);
    try std.testing.expectEqual(@as(f64, 5.0), buckets.items[0].agg.last_val);
    try std.testing.expectEqual(@as(f64, 6.0), buckets.items[1].agg.first_val);
    try std.testing.expectEqual(@as(f64, 1.0), buckets.items[1].agg.last_val);
}

test "第65轮 尾部取行（ORDER BY ts DESC）：内存 / 混合（内存+段）/ 全段，与升序对拍" {
    const gpa = std.testing.allocator;
    var threaded = std.Io.Threaded.init(gpa, .{});
    defer threaded.deinit();
    const io = threaded.io();

    const dir = "zig-test-tmp/sx-tail65";
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    var eng = Engine.init(gpa);
    defer eng.deinit();
    try eng.enableSegments(io, dir);

    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);
    var pts: std.ArrayList(Point) = .empty;
    defer pts.deinit(gpa);
    var tail: std.ArrayList(WideRow) = .empty;
    defer tail.deinit(gpa);
    var all: std.ArrayList(WideRow) = .empty;
    defer all.deinit(gpa);

    // 1500 点（ts 0..1499，value = ts）→ 3 块
    for (0..1500) |i| try pts.append(gpa, .{ .ts = @intCast(i), .value = @floatFromInt(i) });
    try encodeInsertBatch(gpa, &buf, "t65", pts.items);
    try eng.applyCommand(buf.items);

    // 内存：尾部 5 行 = 1499..1495（降序）
    try std.testing.expectEqual(@as(usize, 5), (try eng.appendRangeWideTail("t65", 0, 100_000, 5, &tail)).?);
    for (0..5) |k| try std.testing.expectEqual(@as(i64, @intCast(1499 - k)), tail.items[k].ts);
    try std.testing.expectEqual(@as(f64, 1499.0), tail.items[0].vals[0]);

    // 区间 [1000, 1200] 的尾部 3 行 = 1200, 1199, 1198
    tail.clearRetainingCapacity();
    try std.testing.expectEqual(@as(usize, 3), (try eng.appendRangeWideTail("t65", 1000, 1200, 3, &tail)).?);
    try std.testing.expectEqual(@as(i64, 1200), tail.items[0].ts);
    try std.testing.expectEqual(@as(i64, 1199), tail.items[1].ts);
    try std.testing.expectEqual(@as(i64, 1198), tail.items[2].ts);

    // limit 大于行数 → 全表降序
    tail.clearRetainingCapacity();
    try std.testing.expectEqual(@as(usize, 1500), (try eng.appendRangeWideTail("t65", 0, 100_000, 10_000, &tail)).?);
    try std.testing.expectEqual(@as(i64, 1499), tail.items[0].ts);
    try std.testing.expectEqual(@as(i64, 0), tail.items[1499].ts);

    // 落盘前 1024 点（块 0/1 进段，内存余 ts 1024..1499）→ 尾部取 600 行必须跨「内存 + 段」两来源
    _ = try eng.flushToSegment("t65", 1024);
    tail.clearRetainingCapacity();
    try std.testing.expectEqual(@as(usize, 600), (try eng.appendRangeWideTail("t65", 0, 100_000, 600, &tail)).?);
    for (0..600) |k| try std.testing.expectEqual(@as(i64, @intCast(1499 - k)), tail.items[k].ts);

    // 与升序取行的尾部对拍（升序全量 → 取末尾 600 行反转）
    all.clearRetainingCapacity();
    _ = try eng.appendRangeWide("t65", 0, 100_000, 10_000, &all);
    try std.testing.expectEqual(@as(usize, 1500), all.items.len);
    for (0..600) |k| {
        try std.testing.expectEqual(all.items[1500 - 1 - k].ts, tail.items[k].ts);
        try std.testing.expectEqual(all.items[1500 - 1 - k].vals[0], tail.items[k].vals[0]);
    }

    // 全部落盘 → 只剩段（2 个段）
    _ = try eng.flushToSegment("t65", 100_000);
    const t2 = eng.getTable("t65").?;
    try std.testing.expectEqual(@as(usize, 0), t2.rowCount());
    tail.clearRetainingCapacity();
    try std.testing.expectEqual(@as(usize, 7), (try eng.appendRangeWideTail("t65", 0, 100_000, 7, &tail)).?);
    for (0..7) |k| try std.testing.expectEqual(@as(i64, @intCast(1499 - k)), tail.items[k].ts);

    // 段内区间尾部：区间 [200, 260] 取 4 行 → 260, 259, 258, 257
    tail.clearRetainingCapacity();
    try std.testing.expectEqual(@as(usize, 4), (try eng.appendRangeWideTail("t65", 200, 260, 4, &tail)).?);
    try std.testing.expectEqual(@as(i64, 260), tail.items[0].ts);
    try std.testing.expectEqual(@as(i64, 257), tail.items[3].ts);

    // 边界：表不存在 → null；limit=0 → 0 行；无满足条件的行 → 0 行
    try std.testing.expect((try eng.appendRangeWideTail("nope", 0, 100, 5, &tail)) == null);
    tail.clearRetainingCapacity();
    try std.testing.expectEqual(@as(usize, 0), (try eng.appendRangeWideTail("t65", 0, 100_000, 0, &tail)).?);
    try std.testing.expectEqual(@as(usize, 0), (try eng.appendRangeWideTail("t65", 5000, 6000, 5, &tail)).?);
}

test "第64轮 窗口聚合整块/整段摘要下推：同桶 O(1) 合并 + 跨桶与逐点一致 + 落盘后一致" {
    const gpa = std.testing.allocator;
    var threaded = std.Io.Threaded.init(gpa, .{});
    defer threaded.deinit();
    const io = threaded.io();

    const dir = "zig-test-tmp/sx-win64";
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    var eng = Engine.init(gpa);
    defer eng.deinit();
    try eng.enableSegments(io, dir);

    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);
    var pts: std.ArrayList(Point) = .empty;
    defer pts.deinit(gpa);
    var buckets: std.ArrayList(Bucket) = .empty;
    defer buckets.deinit(gpa);

    // 1500 点（ts 0..1499，value = i）→ 3 块（512/512/476）
    for (0..1500) |i| try pts.append(gpa, .{ .ts = @intCast(i), .value = @floatFromInt(i) });
    try encodeInsertBatch(gpa, &buf, "w64", pts.items);
    try eng.applyCommand(buf.items);

    // 粗窗口（1000）：块/段整体落在同一桶 → 走摘要合并。2 桶：[0,1000) 1000 点、[1000,2000) 500 点
    _ = try eng.aggregateWindowed("w64", 0, 100_000, 1000, &buckets);
    try std.testing.expectEqual(@as(usize, 2), buckets.items.len);
    try std.testing.expectEqual(@as(i64, 0), buckets.items[0].start_ts);
    try std.testing.expectEqual(@as(usize, 1000), buckets.items[0].agg.count);
    try std.testing.expectEqual(@as(f64, 499_500.0), buckets.items[0].agg.sum); // sum(0..999)
    try std.testing.expectEqual(@as(f64, 0.0), buckets.items[0].agg.min);
    try std.testing.expectEqual(@as(f64, 999.0), buckets.items[0].agg.max);
    try std.testing.expectEqual(@as(i64, 0), buckets.items[0].agg.first_ts);
    try std.testing.expectEqual(@as(i64, 999), buckets.items[0].agg.last_ts);
    try std.testing.expectEqual(@as(usize, 500), buckets.items[1].agg.count);
    try std.testing.expectEqual(@as(f64, 624_750.0), buckets.items[1].agg.sum); // sum(1000..1499)
    try std.testing.expectEqual(@as(f64, 1000.0), buckets.items[1].agg.min);
    try std.testing.expectEqual(@as(f64, 1499.0), buckets.items[1].agg.max);
    try std.testing.expectEqual(@as(f64, 499.5), buckets.items[0].agg.avg);
    {
        // 块级摘要已被下推路径算出并缓存
        const t0 = eng.getTable("w64").?;
        try std.testing.expectEqual(@as(usize, 3), t0.n_blocks);
        try std.testing.expect((t0.blockAt(0).stat_mask & 1) != 0);
        try std.testing.expect((t0.blockAt(2).stat_mask & 1) != 0);
    }

    // 细窗口（100）：块跨桶 → 走逐点路径，必须仍正确（15 桶 × 100 点）
    buckets.clearRetainingCapacity();
    _ = try eng.aggregateWindowed("w64", 0, 100_000, 100, &buckets);
    try std.testing.expectEqual(@as(usize, 15), buckets.items.len);
    var sum_all: f64 = 0;
    for (buckets.items, 0..) |bk, bi| {
        try std.testing.expectEqual(@as(i64, @intCast(bi * 100)), bk.start_ts);
        try std.testing.expectEqual(@as(usize, 100), bk.agg.count);
        try std.testing.expectEqual(@as(f64, @floatFromInt(bi * 100)), bk.agg.min);
        try std.testing.expectEqual(@as(f64, @floatFromInt(bi * 100 + 99)), bk.agg.max);
        sum_all += bk.agg.sum;
    }
    try std.testing.expectEqual(@as(f64, 1_124_250.0), sum_all); // sum(0..1499)

    // 落盘（块 0 = ts 0..511 进段）→ 段整段同桶走段级摘要路径，合并后与落盘前一致
    _ = try eng.flushToSegment("w64", 1000);
    const t1 = eng.getTable("w64").?;
    try std.testing.expectEqual(@as(usize, 1), t1.segments.items.len);
    try std.testing.expectEqual(@as(u64, 512), t1.segments.items[0].points);
    buckets.clearRetainingCapacity();
    _ = try eng.aggregateWindowed("w64", 0, 100_000, 1000, &buckets);
    try std.testing.expectEqual(@as(usize, 2), buckets.items.len);
    try std.testing.expectEqual(@as(i64, 0), buckets.items[0].start_ts);
    try std.testing.expectEqual(@as(usize, 1000), buckets.items[0].agg.count);
    try std.testing.expectEqual(@as(f64, 499_500.0), buckets.items[0].agg.sum);
    try std.testing.expectEqual(@as(f64, 0.0), buckets.items[0].agg.min);
    try std.testing.expectEqual(@as(f64, 999.0), buckets.items[0].agg.max);
    try std.testing.expectEqual(@as(i64, 0), buckets.items[0].agg.first_ts);
    try std.testing.expectEqual(@as(i64, 999), buckets.items[0].agg.last_ts);
    try std.testing.expectEqual(@as(usize, 500), buckets.items[1].agg.count);
    try std.testing.expect((t1.segments.items[0].stat_mask & 1) != 0); // 段摘要已算出

    // 段在细窗口下逐帧正确（15 桶不变）
    buckets.clearRetainingCapacity();
    _ = try eng.aggregateWindowed("w64", 0, 100_000, 100, &buckets);
    try std.testing.expectEqual(@as(usize, 15), buckets.items.len);
    var sum2: f64 = 0;
    for (buckets.items) |bk| {
        try std.testing.expectEqual(@as(usize, 100), bk.agg.count);
        sum2 += bk.agg.sum;
    }
    try std.testing.expectEqual(@as(f64, 1_124_250.0), sum2);

    // 整段（3 帧）再落盘 → 段跨多桶，段级摘要不适用，但帧级摘要仍可用（同桶帧走摘要、跨桶帧逐帧解码）
    _ = try eng.flushToSegment("w64", 100_000);
    const t2 = eng.getTable("w64").?;
    try std.testing.expectEqual(@as(usize, 2), t2.segments.items.len);
    buckets.clearRetainingCapacity();
    _ = try eng.aggregateWindowed("w64", 0, 100_000, 1000, &buckets);
    try std.testing.expectEqual(@as(usize, 2), buckets.items.len);
    try std.testing.expectEqual(@as(usize, 1000), buckets.items[0].agg.count);
    try std.testing.expectEqual(@as(f64, 499_500.0), buckets.items[0].agg.sum);
    try std.testing.expectEqual(@as(i64, 0), buckets.items[0].agg.first_ts);
    try std.testing.expectEqual(@as(i64, 999), buckets.items[0].agg.last_ts);
    try std.testing.expectEqual(@as(usize, 500), buckets.items[1].agg.count);
    try std.testing.expectEqual(@as(f64, 624_750.0), buckets.items[1].agg.sum);
    try std.testing.expectEqual(@as(i64, 1000), buckets.items[1].agg.first_ts);
    try std.testing.expectEqual(@as(i64, 1499), buckets.items[1].agg.last_ts);

    // 帧摘要快路径直接断言：同桶帧 → 返回摘要并跳过（不解码）；跨桶帧 → null 回落 next()
    {
        const sg0 = &t2.segments.items[0]; // 单帧（ts 0..511），整帧在桶 [0,1000) 内
        var rd0 = eng.segmentReader(sg0, 0xffff).?;
        defer rd0.deinit();
        const fs0 = rd0.tryStatFrame(0, 100_000, 1000, 0) orelse return error.TestUnexpectedResult;
        try std.testing.expectEqual(@as(i64, 0), fs0.bs);
        try std.testing.expectEqual(@as(usize, 512), fs0.stat.count);
        try std.testing.expectEqual(@as(f64, 130_816.0), fs0.stat.sum); // sum(0..511)
        try std.testing.expectEqual(@as(f64, 0.0), fs0.stat.min);
        try std.testing.expectEqual(@as(f64, 511.0), fs0.stat.max);
        try std.testing.expectEqual(@as(i64, 0), fs0.min_ts);
        try std.testing.expectEqual(@as(i64, 511), fs0.max_ts);
        try std.testing.expect(rd0.next() == null); // 唯一一帧已被跳过

        const sg1 = &t2.segments.items[1]; // 两帧：512..1023（跨桶）/ 1024..1499（同桶）
        var rd1 = eng.segmentReader(sg1, 0xffff).?;
        defer rd1.deinit();
        try std.testing.expect(rd1.tryStatFrame(0, 100_000, 1000, 0) == null); // 第 0 帧跨桶 → 不适用
        const fr0 = rd1.next() orelse return error.TestUnexpectedResult;
        try std.testing.expectEqual(@as(usize, 512), fr0.len);
        try std.testing.expectEqual(@as(i64, 512), fr0.ts[0]);
        const fs1 = rd1.tryStatFrame(0, 100_000, 1000, 0) orelse return error.TestUnexpectedResult;
        try std.testing.expectEqual(@as(i64, 1000), fs1.bs); // 桶起点
        try std.testing.expectEqual(@as(usize, 476), fs1.stat.count);
        try std.testing.expectEqual(@as(f64, 600_474.0), fs1.stat.sum); // sum(1024..1499)
        try std.testing.expectEqual(@as(i64, 1024), fs1.min_ts);
        try std.testing.expectEqual(@as(i64, 1499), fs1.max_ts);
        try std.testing.expect(rd1.next() == null);
        try std.testing.expect(rd1.intact());
    }
}

test "第63轮 v3 段：段头带列级摘要（重启后首查直接读摘要）+ 摘要与数据一致" {
    const gpa = std.testing.allocator;
    var threaded = std.Io.Threaded.init(gpa, .{});
    defer threaded.deinit();
    const io = threaded.io();

    const dir = "zig-test-tmp/sx-sst63";
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    var eng = Engine.init(gpa);
    defer eng.deinit();
    try eng.enableSegments(io, dir);

    // 1000 点（ts 0..999，value = i%13）
    var pts: std.ArrayList(Point) = .empty;
    defer pts.deinit(gpa);
    var want_sum: f64 = 0;
    for (0..1000) |i| {
        const v: f64 = @floatFromInt(i % 13);
        want_sum += v;
        try pts.append(gpa, .{ .ts = @intCast(i), .value = v });
    }
    var cmd: std.ArrayList(u8) = .empty;
    defer cmd.deinit(gpa);
    try encodeInsertBatch(gpa, &cmd, "t63", pts.items);
    try eng.applyCommand(cmd.items);
    try std.testing.expectEqual(@as(usize, 1000), (try eng.flushToSegment("t63", 1_000_000)).?);

    const t = eng.getTable("t63").?;
    const sg = &t.segments.items[0];
    const data = try zzig.fsio.readFileAlloc(io, gpa, sg.path, 1 << 24);
    defer gpa.free(data);

    // 布局：magic v3 + ncols + 摘要区 [u64 file_len][count/sum/min/max]
    try std.testing.expectEqualStrings(segment_magic_v5, data[0..8]); // 第73轮：v5（v4 + 值列子块）
    try std.testing.expectEqual(@as(u8, 1), data[8]); // ncols
    try std.testing.expectEqual(@as(u64, data.len), std.mem.readInt(u64, data[20..][0..8], .little));
    const st_cnt = std.mem.readInt(u64, data[20 + seg_stat_hdr ..][0..8], .little);
    const st_sum: f64 = @bitCast(std.mem.readInt(u64, data[28 + seg_stat_hdr ..][0..8], .little));
    const st_min: f64 = @bitCast(std.mem.readInt(u64, data[36 + seg_stat_hdr ..][0..8], .little));
    const st_max: f64 = @bitCast(std.mem.readInt(u64, data[44 + seg_stat_hdr ..][0..8], .little));
    try std.testing.expectEqual(@as(u64, 1000), st_cnt);
    try std.testing.expectEqual(@as(f64, 0.0), st_min);
    try std.testing.expectEqual(@as(f64, 12.0), st_max);
    try std.testing.expectEqual(want_sum, st_sum); // 全为整数 → 求和精确

    // 清掉内存缓存（模拟进程重启）→ 再聚合应从段文件头读回摘要（不解码数据），结果不变
    sg.stat_mask = 0;
    const a1 = eng.aggregate("t63", 0, 100_000).?;
    try std.testing.expectEqual(@as(usize, 1000), a1.count);
    try std.testing.expectEqual(@as(f64, 0.0), a1.min);
    try std.testing.expectEqual(@as(f64, 12.0), a1.max);
    try std.testing.expectEqual(want_sum, a1.sum);
    try std.testing.expectEqual(@as(i64, 0), a1.first_ts);
    try std.testing.expectEqual(@as(i64, 999), a1.last_ts);
    try std.testing.expect((sg.stat_mask & 1) != 0); // 摘要已从文件头读回并缓存

    // 区间聚合（部分段）仍逐帧解码 —— 与整段摘要无关也正确
    const a2 = eng.aggregate("t63", 100, 200).?;
    try std.testing.expectEqual(@as(usize, 101), a2.count);
    try std.testing.expectEqual(@as(i64, 100), a2.first_ts);
    try std.testing.expectEqual(@as(i64, 200), a2.last_ts);
}

test "第68轮 stddev 聚合：内存 / 段（need_bounds 跳摘要）/ 区间 / 窗口桶 / 常量" {
    const gpa = std.testing.allocator;
    var threaded = std.Io.Threaded.init(gpa, .{});
    defer threaded.deinit();
    const io = threaded.io();

    const dir = "zig-test-tmp/sx-sd68";
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    var eng = Engine.init(gpa);
    defer eng.deinit();
    try eng.enableSegments(io, dir);

    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);
    var pts: std.ArrayList(Point) = .empty;
    defer pts.deinit(gpa);
    var buckets: std.ArrayList(Bucket) = .empty;
    defer buckets.deinit(gpa);

    // 1000 点：ts = i，value = i（0..999）→ 总体标准差 sqrt((n^2-1)/12) = sqrt(83333.25)
    for (0..1000) |i| try pts.append(gpa, .{ .ts = @intCast(i), .value = @floatFromInt(i) });
    try encodeInsertBatch(gpa, &buf, "t68", pts.items);
    try eng.applyCommand(buf.items);

    const want_sd: f64 = @sqrt(83333.25);
    const a0 = eng.aggregateColBounds("t68", 0, 0, 100_000, true).?;
    try std.testing.expectEqual(@as(usize, 1000), a0.count);
    try std.testing.expectApproxEqAbs(want_sd, a0.stddev, 1e-9);
    try std.testing.expectApproxEqAbs(@as(f64, 499.5), a0.avg, 1e-12);

    // need_bounds=false（普通聚合）：不算 stddev，其它量照旧（走摘要快路径）
    const a0b = eng.aggregate("t68", 0, 100_000).?;
    try std.testing.expectEqual(@as(f64, 0.0), a0b.stddev);
    try std.testing.expectEqual(@as(usize, 1000), a0b.count);

    // 区间 [100,199]：100 个连续整数（起点无关）→ sd = sqrt((100^2-1)/12) = sqrt(833.25)
    const a2 = eng.aggregateColBounds("t68", 0, 100, 199, true).?;
    try std.testing.expectEqual(@as(usize, 100), a2.count);
    try std.testing.expectApproxEqAbs(@sqrt(@as(f64, 833.25)), a2.stddev, 1e-9);

    // 落盘一半（段 0..511 + 内存 512..999）：need_bounds 跳过段摘要（stat_mask 仍 0）且 stddev 正确
    _ = try eng.flushToSegment("t68", 512);
    const a1 = eng.aggregateColBounds("t68", 0, 0, 100_000, true).?;
    try std.testing.expectEqual(@as(usize, 1000), a1.count);
    try std.testing.expectApproxEqAbs(want_sd, a1.stddev, 1e-9);
    {
        const t0 = eng.getTable("t68").?;
        try std.testing.expectEqual(@as(u8, 0), t0.segments.items[0].stat_mask);
    }

    // 窗口聚合（need_bounds）：window=250 → 4 桶 × 250 个连续整数 → sd = sqrt((250^2-1)/12) = sqrt(5208.25)
    _ = try eng.aggregateWindowedColBounds("t68", 0, 0, 100_000, 250, true, &buckets);
    try std.testing.expectEqual(@as(usize, 4), buckets.items.len);
    for (buckets.items) |bk| {
        try std.testing.expectEqual(@as(usize, 250), bk.agg.count);
        try std.testing.expectApproxEqAbs(@sqrt(@as(f64, 5208.25)), bk.agg.stddev, 1e-9);
    }

    // 全落盘（只剩段）后仍正确
    buckets.clearRetainingCapacity();
    _ = try eng.flushToSegment("t68", 100_000);
    const t1 = eng.getTable("t68").?;
    try std.testing.expectEqual(@as(usize, 0), t1.rowCount());
    const a3 = eng.aggregateColBounds("t68", 0, 0, 100_000, true).?;
    try std.testing.expectApproxEqAbs(want_sd, a3.stddev, 1e-9);
    _ = try eng.aggregateWindowedColBounds("t68", 0, 0, 100_000, 250, true, &buckets);
    try std.testing.expectEqual(@as(usize, 4), buckets.items.len);
    try std.testing.expectApproxEqAbs(@sqrt(@as(f64, 5208.25)), buckets.items[3].agg.stddev, 1e-9);

    // 常量列：stddev = 0
    points_reset: {
        pts.clearRetainingCapacity();
        try pts.append(gpa, .{ .ts = 0, .value = 7.0 });
        try pts.append(gpa, .{ .ts = 1, .value = 7.0 });
        buf.clearRetainingCapacity();
        try encodeInsertBatch(gpa, &buf, "t68c", pts.items);
        try eng.applyCommand(buf.items);
        const c0 = eng.aggregateColBounds("t68c", 0, 0, 100, true).?;
        try std.testing.expectEqual(@as(usize, 2), c0.count);
        try std.testing.expectEqual(@as(f64, 0.0), c0.stddev);
        break :points_reset;
    }
}

test "第67轮 值列 cenc_scaled（十进制量化差）：两位小数无损往返 + 比 raw 小得多 + 坏数据拒绝" {
    const gpa = std.testing.allocator;
    const n: usize = 500;
    var vals: [n]f64 = undefined;
    var rnd: u64 = 0x9E3779B97F4A7C15;
    for (0..n) |i| {
        rnd ^= rnd >> 12;
        rnd ^= rnd << 25;
        rnd ^= rnd >> 27;
        const x = rnd *% 0x2545F4914F6CDD1D;
        const u = @as(f64, @floatFromInt(x >> 11)) / 9007199254740992.0;
        const base = 20.0 + 5.0 * @sin(@as(f64, @floatFromInt(i % 1000)) / 50.0);
        vals[i] = @round((base + (u - 0.5) * 0.1) * 100.0) / 100.0; // 两位小数
    }

    var blob: std.ArrayList(u8) = .empty;
    defer blob.deinit(gpa);
    try encodeValBlob(gpa, &blob, &vals);
    try std.testing.expectEqual(cenc_scaled, blob.items[0]); // 量化档位编码被选中
    try std.testing.expect(blob.items.len < n * 8 / 2); // 至少比 raw 小一半（raw = 8B/点）
    try std.testing.expectEqual(@as(u8, 2), blob.items[1]); // 档位 = 10^2（两位小数）

    var out: [n]f64 = undefined;
    try decodeValBlob(blob.items, n, &out);
    for (0..n) |i| try std.testing.expectEqual(vals[i], out[i]); // 位级相等（无损）

    // 不可量化（无理数）→ 不选 cenc_scaled，解码仍无损
    for (0..n) |i| vals[i] = @sin(@as(f64, @floatFromInt(i)) / 7.0) * 1.0e-3 + 0.1;
    blob.clearRetainingCapacity();
    try encodeValBlob(gpa, &blob, &vals);
    try std.testing.expect(blob.items[0] != cenc_scaled);
    try decodeValBlob(blob.items, n, &out);
    for (0..n) |i| try std.testing.expectEqual(vals[i], out[i]);

    // 整数列（int_delta 应胜过 scaled）
    for (0..n) |i| vals[i] = @floatFromInt(i);
    blob.clearRetainingCapacity();
    try encodeValBlob(gpa, &blob, &vals);
    try std.testing.expectEqual(cenc_int_delta, blob.items[0]);
    try decodeValBlob(blob.items, n, &out);
    for (0..n) |i| try std.testing.expectEqual(vals[i], out[i]);

    // 坏数据：档位越界 / 截断 → decodeValBlob 报错
    {
        var bad = [_]u8{ cenc_scaled, 200 };
        var o2: [4]f64 = undefined;
        try std.testing.expectError(error.BadSegment, decodeValBlob(&bad, 4, &o2));
    }
    {
        const cut = blob.items[0..1];
        var o2: [4]f64 = undefined;
        if (decodeValBlob(cut, 4, &o2)) |_| {
            return error.TestUnexpectedResult; // 截断的载荷必须报错
        } else |_| {}
    }
}

test "第58轮 列式 SST：段文件按列存 + 逐列压缩 + 只读所需列 + 与内存对拍" {
    const gpa = std.testing.allocator;
    var threaded = std.Io.Threaded.init(gpa, .{});
    defer threaded.deinit();
    const io = threaded.io();

    const dir = "zig-test-tmp/sx-sst-col";
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    var eng = Engine.init(gpa);
    defer eng.deinit();
    try eng.enableSegments(io, dir);

    try eng.createTable("col_t", &.{ "cpu", "mem", "disk" });
    const n: usize = 2000;
    const pts = try gpa.alloc(Point, n);
    defer gpa.free(pts);
    const mem = try gpa.alloc(f64, n);
    defer gpa.free(mem);
    const disk = try gpa.alloc(f64, n);
    defer gpa.free(disk);
    for (0..n) |i| {
        pts[i] = .{ .ts = @intCast(i * 1000), .value = @floatFromInt(i) };
        mem[i] = 50.0 + @as(f64, @floatFromInt(i)) * 0.125; // 平滑递增（XOR 编码友好）
        const r = (i * 7919 + 13) % 100003;
        disk[i] = @as(f64, @floatFromInt(r)) / 100.0;
    }
    var cmd: std.ArrayList(u8) = .empty;
    defer cmd.deinit(gpa);
    try encodeInsertWide(gpa, &cmd, "col_t", pts, &.{ mem, disk });
    try eng.applyCommand(cmd.items);

    // 落盘前快照（内存全量）
    const a0_mem = eng.aggregateCol("col_t", 0, 0, 99_999_999).?;
    const a1_mem = eng.aggregateCol("col_t", 1, 0, 99_999_999).?;
    const a2_mem = eng.aggregateCol("col_t", 2, 0, 99_999_999).?;
    // 第62轮：块级预聚合摘要改变 f64 求和结合顺序（块内连加 + 块间相加）→ sum 比较用相对容差 1e-9
    // （实测差 ~3e-16；count/min/max 仍精确相等）
    const approxSum = struct {
        fn eq(a: f64, b: f64) bool {
            const d = @abs(a - b);
            const m = @max(@abs(a), @abs(b));
            return d <= 1e-9 * @max(@as(f64, 1.0), m);
        }
    }.eq;
    var wide_mem: std.ArrayList(WideRow) = .empty;
    defer wide_mem.deinit(gpa);
    _ = try eng.appendRangeWide("col_t", 0, 99_999_999, 5, &wide_mem);

    // 全量落盘（4 块）
    try std.testing.expectEqual(@as(usize, n), (try eng.flushToSegment("col_t", 99_999_999)).?);
    const t = eng.getTable("col_t").?;
    try std.testing.expectEqual(@as(usize, 0), t.rowCount());
    try std.testing.expectEqual(@as(usize, 1), t.segments.items.len);
    const sg = &t.segments.items[0];

    // 段文件是 v2（列式）且比原始行式小
    const data = try zzig.fsio.readFileAlloc(io, gpa, sg.path, 1 << 30);
    defer gpa.free(data);
    try std.testing.expectEqualStrings(segment_magic_v5, data[0..8]); // 第73轮：v5（v4 + 值列子块）
    try std.testing.expectEqual(@as(u8, 3), data[8]); // ncols
    const raw_bytes: usize = n * (8 + 3 * 8);
    try std.testing.expect(data.len < raw_bytes * 3 / 4); // 逐列压缩生效（整体明显小于行式）
    {
        // 目录第一帧（v4：头 20 + 段级摘要区 3×32 + 帧摘要区 4×(8+3×24)）：看每列的 blob 长度 → ts / 整数列压到 ~1B/点
        const eoff: usize = 20 + seg_stat_hdr + 3 * seg_stat_bytes + 4 * (frame_stat_hdr + 3 * frame_stat_col);
        const count0 = std.mem.readInt(u32, data[eoff + 8 ..][0..4], .little);
        try std.testing.expectEqual(@as(u32, 512), count0);
        const len_ts = std.mem.readInt(u32, data[eoff + 12 + 8 ..][0..4], .little);
        const len_cpu = std.mem.readInt(u32, data[eoff + 24 + 8 ..][0..4], .little);
        const off_cpu = std.mem.readInt(u64, data[eoff + 24 ..][0..8], .little);
        try std.testing.expect(len_ts < count0 + 64); // 等步长 ts：每点 < 1 字节（含 1 字节 codec + 首值）
        // 第73轮：值列 blob 变成「按 64 点子块的复合 blob」→ 首字节是 cenc_chunked，
        // 长度 = 子块头（3 + 8×(24+4) = 227）+ 各子块数据（原 1B/点）→ 仍远小于 raw（8B/点）
        try std.testing.expectEqual(cenc_chunked, data[off_cpu]);
        try std.testing.expect(len_cpu < 227 + count0 + 64 * 3);
    }

    // 按列聚合（只读 ts + 该列）必须与内存一致
    const a0 = eng.aggregateCol("col_t", 0, 0, 99_999_999).?;
    const a1 = eng.aggregateCol("col_t", 1, 0, 99_999_999).?;
    const a2 = eng.aggregateCol("col_t", 2, 0, 99_999_999).?;
    try std.testing.expectEqual(a0_mem.count, a0.count);
    try std.testing.expect(approxSum(a0_mem.sum, a0.sum));
    try std.testing.expectEqual(a0_mem.max, a0.max);
    try std.testing.expect(approxSum(a1_mem.sum, a1.sum));
    try std.testing.expectEqual(a1_mem.min, a1.min);
    try std.testing.expectEqual(a1_mem.max, a1.max);
    try std.testing.expect(approxSum(a2_mem.sum, a2.sum));
    try std.testing.expectEqual(a2_mem.max, a2.max);

    // 整行（SELECT * 路径）与内存一致
    var wide_seg: std.ArrayList(WideRow) = .empty;
    defer wide_seg.deinit(gpa);
    _ = try eng.appendRangeWide("col_t", 0, 99_999_999, 5, &wide_seg);
    try std.testing.expectEqual(wide_mem.items.len, wide_seg.items.len);
    for (wide_mem.items, wide_seg.items) |a, b| {
        try std.testing.expectEqual(a.ts, b.ts);
        try std.testing.expectEqual(a.vals[0], b.vals[0]);
        try std.testing.expectEqual(a.vals[1], b.vals[1]);
        try std.testing.expectEqual(a.vals[2], b.vals[2]);
    }

    // 窗口聚合（第 1 列）
    var bk_mem: std.ArrayList(Bucket) = .empty;
    defer bk_mem.deinit(gpa);
    _ = try eng.aggregateWindowedCol("col_t", 1, 0, 99_999_999, 100_000, &bk_mem);

    // 「只读所需列」：只要 ts + 第 2 列（disk），col0/col1 必须没解
    {
        var rd = eng.segmentReader(sg, 1 | (@as(u16, 1) << 3)).?;
        defer rd.deinit();
        var frames: usize = 0;
        var first_disk: f64 = 0;
        while (rd.next()) |fr| {
            try std.testing.expectEqual(@as(usize, 0), fr.vals[0].len);
            try std.testing.expectEqual(@as(usize, 0), fr.vals[1].len);
            try std.testing.expectEqual(fr.len, fr.vals[2].len);
            try std.testing.expectEqual(fr.len, fr.ts.len);
            if (frames == 0) first_disk = fr.vals[2][0];
            frames += 1;
        }
        try std.testing.expectEqual(@as(usize, 4), frames); // 2000 行 = 4 块
        try std.testing.expectEqual(disk[0], first_disk);
        try std.testing.expect(rd.intact());
    }

    // 窗口聚合结果（落盘后，内存已空 → 全部来自段）与内存结果一致
    var bk_seg2: std.ArrayList(Bucket) = .empty;
    defer bk_seg2.deinit(gpa);
    _ = try eng.aggregateWindowedCol("col_t", 1, 0, 99_999_999, 100_000, &bk_seg2);
    try std.testing.expectEqual(bk_mem.items.len, bk_seg2.items.len);
    for (bk_mem.items, bk_seg2.items) |a, b| {
        try std.testing.expectEqual(a.start_ts, b.start_ts);
        try std.testing.expectEqual(a.agg.count, b.agg.count);
        try std.testing.expectEqual(a.agg.sum, b.agg.sum);
    }

    // TTL 从段读回（要全部列）→ 只剩 ts >= 1_500_000 的点，且三列值都对
    const removed = eng.dropBefore("col_t", 1_500_000).?;
    try std.testing.expectEqual(@as(usize, 1500), removed);
    try std.testing.expectEqual(@as(usize, 500), t.rowCount());
    var back: std.ArrayList(WideRow) = .empty;
    defer back.deinit(gpa);
    _ = try eng.appendRangeWide("col_t", 0, 99_999_999, 1, &back);
    try std.testing.expectEqual(@as(i64, 1_500_000), back.items[0].ts);
    try std.testing.expectEqual(@as(f64, 1500.0), back.items[0].vals[0]);
    try std.testing.expectEqual(mem[1500], back.items[0].vals[1]);
    try std.testing.expectEqual(disk[1500], back.items[0].vals[2]);
}

test "第71轮 DISTINCT：distinctColSet 去重（段/内存一致 + 区间 + 多列 + 键归一）" {
    const gpa = std.testing.allocator;
    var threaded = std.Io.Threaded.init(gpa, .{});
    defer threaded.deinit();
    const io = threaded.io();

    const dir = "zig-test-tmp/sx-sd71";
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    var eng = Engine.init(gpa);
    defer eng.deinit();
    try eng.enableSegments(io, dir);

    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);
    var pts: std.ArrayList(Point) = .empty;
    defer pts.deinit(gpa);
    var set = std.AutoHashMap(u64, void).init(gpa);
    defer set.deinit();

    // 1000 点：value = i % 10 → 只有 10 个不重复值
    for (0..1000) |i| try pts.append(gpa, .{ .ts = @intCast(i), .value = @floatFromInt(i % 10) });
    try encodeInsertBatch(gpa, &buf, "t71", pts.items);
    try eng.applyCommand(buf.items);

    _ = try eng.distinctColSet("t71", 0, 0, 100_000, &set);
    try std.testing.expectEqual(@as(usize, 10), set.count());

    // 区间 [0,4] → i%10 = 0..4 → 5 个
    set.clearRetainingCapacity();
    _ = try eng.distinctColSet("t71", 0, 0, 4, &set);
    try std.testing.expectEqual(@as(usize, 5), set.count());

    // 落盘一半（段 0..511 + 内存 512..999）→ 结果不变
    _ = try eng.flushToSegment("t71", 512);
    set.clearRetainingCapacity();
    _ = try eng.distinctColSet("t71", 0, 0, 100_000, &set);
    try std.testing.expectEqual(@as(usize, 10), set.count());

    // 全落盘（只剩段）→ 结果不变
    _ = try eng.flushToSegment("t71", 100_000);
    set.clearRetainingCapacity();
    _ = try eng.distinctColSet("t71", 0, 0, 100_000, &set);
    try std.testing.expectEqual(@as(usize, 10), set.count());

    // 区间只覆盖段内（[100,103]）：i%10 = 0,1,2,3 → 4 个
    set.clearRetainingCapacity();
    _ = try eng.distinctColSet("t71", 0, 100, 103, &set);
    try std.testing.expectEqual(@as(usize, 4), set.count());

    // 键归一：-0.0 与 0.0 算同一个值；所有 NaN 算一个值；不同数值不同键
    try std.testing.expectEqual(Engine.distinctKey(0.0), Engine.distinctKey(-0.0));
    try std.testing.expectEqual(Engine.distinctKey(std.math.nan(f64)), Engine.distinctKey(-std.math.nan(f64)));
    try std.testing.expect(Engine.distinctKey(1.5) != Engine.distinctKey(1.25));
    try std.testing.expectEqual(@as(u64, 0), Engine.distinctKey(-0.0));

    // 表不存在 / 列越界 → null
    const r_none = try eng.distinctColSet("nope", 0, 0, 10, &set);
    try std.testing.expect(r_none == null);
    const r_oob = try eng.distinctColSet("t71", 3, 0, 10, &set);
    try std.testing.expect(r_oob == null);

    // 多列表：第 1 列 700 点（10 个不同值），第 2 列 i（700 个）—— 按列去重各读各的
    buf.clearRetainingCapacity();
    try encodeCreateTable(gpa, &buf, "mt71", &.{ "a", "b" });
    try eng.applyCommand(buf.items);
    const n: usize = 700;
    const wp = try gpa.alloc(Point, n);
    defer gpa.free(wp);
    const c1 = try gpa.alloc(f64, n);
    defer gpa.free(c1);
    for (0..n) |i| {
        wp[i] = .{ .ts = @intCast(i), .value = @floatFromInt(i % 10) };
        c1[i] = @floatFromInt(i); // 时间戳步长 1，b 列 = i（700 个不同值）
    }
    buf.clearRetainingCapacity();
    try encodeInsertWide(gpa, &buf, "mt71", wp, &.{c1});
    try eng.applyCommand(buf.items);
    set.clearRetainingCapacity();
    _ = try eng.distinctColSet("mt71", 1, 0, 100_000, &set);
    try std.testing.expectEqual(@as(usize, 700), set.count());
    set.clearRetainingCapacity();
    _ = try eng.distinctColSet("mt71", 0, 0, 100_000, &set);
    try std.testing.expectEqual(@as(usize, 10), set.count());
    // 落盘后（多列段）按列去重仍一致
    _ = try eng.flushToSegment("mt71", 100_000);
    set.clearRetainingCapacity();
    _ = try eng.distinctColSet("mt71", 1, 0, 100_000, &set);
    try std.testing.expectEqual(@as(usize, 700), set.count());
    set.clearRetainingCapacity();
    _ = try eng.distinctColSet("mt71", 0, 0, 100_000, &set);
    try std.testing.expectEqual(@as(usize, 10), set.count());
}

test "第73轮 v5 值列子块 + 跨桶帧子块快路径（只解边界子块，结果与内存一致）" {
    const gpa = std.testing.allocator;
    var threaded = std.Io.Threaded.init(gpa, .{});
    defer threaded.deinit();
    const io = threaded.io();

    const dir = "zig-test-tmp/sx-sst73";
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    var eng = Engine.init(gpa);
    defer eng.deinit();
    try eng.enableSegments(io, dir);

    // 1500 点：ts = i，value = i（不同值、可精确求和）→ 3 块（512/512/476）
    var pts: std.ArrayList(Point) = .empty;
    defer pts.deinit(gpa);
    for (0..1500) |i| try pts.append(gpa, .{ .ts = @intCast(i), .value = @floatFromInt(i) });
    var cmd: std.ArrayList(u8) = .empty;
    defer cmd.deinit(gpa);
    try encodeInsertBatch(gpa, &cmd, "t73", pts.items);
    try eng.applyCommand(cmd.items);

    var buckets: std.ArrayList(Bucket) = .empty;
    defer buckets.deinit(gpa);
    // 内存口径（窗口 1000 → 桶 [0,1000) 与 [1000,2000)）
    _ = try eng.aggregateWindowedColBounds("t73", 0, 0, 100_000, 1000, false, &buckets);
    try std.testing.expectEqual(@as(usize, 2), buckets.items.len);
    const mem0_sum = buckets.items[0].agg.sum;
    const mem1_sum = buckets.items[1].agg.sum;

    // 全落盘（v5 段，值列按 64 点子块切）
    try std.testing.expectEqual(@as(usize, 1500), (try eng.flushToSegment("t73", 1_000_000)).?);
    const t = eng.getTable("t73").?;
    try std.testing.expectEqual(@as(usize, 1), t.segments.items.len);

    // 段文件：第一帧的值列 blob 是 cenc_chunked，且 decodeValBlob 能整帧解回（与内存逐点相等）
    {
        const data = try zzig.fsio.readFileAlloc(io, gpa, t.segments.items[0].path, 1 << 24);
        defer gpa.free(data);
        try std.testing.expectEqualStrings(segment_magic_v5, data[0..8]);
        const eoff: usize = 20 + seg_stat_hdr + 1 * seg_stat_bytes + 3 * (frame_stat_hdr + 1 * frame_stat_col);
        const vso = eoff + 12 + 12; // 槽 1 = 值列
        const voff = std.mem.readInt(u64, data[vso..][0..8], .little);
        const vlen = std.mem.readInt(u32, data[vso + 8 ..][0..4], .little);
        try std.testing.expectEqual(cenc_chunked, data[voff]);
        try std.testing.expectEqual(@as(u16, 8), std.mem.readInt(u16, data[voff + 1 ..][0..2], .little)); // 512/64 = 8 子块
        var out: [512]f64 = undefined;
        try decodeValBlob(data[voff .. voff + vlen], 512, &out);
        for (0..512) |i| try std.testing.expectEqual(@as(f64, @floatFromInt(i)), out[i]);
        // 坏数据：截断的 chunked blob 必须报错
        try std.testing.expectError(error.BadSegment, decodeValBlob(data[voff .. voff + vlen - 1], 512, &out));
    }

    // 段口径的窗口聚合（跨桶帧第 0 帧 0..511 里 [0,1000) 全在桶 0 → 走帧摘要；
    // 第 1 帧 512..1023 跨桶,512..999 → 桶 0 / 1000..1023 → 桶 1 → 走子块快路径）
    buckets.clearRetainingCapacity();
    _ = try eng.aggregateWindowedColBounds("t73", 0, 0, 100_000, 1000, false, &buckets);
    try std.testing.expectEqual(@as(usize, 2), buckets.items.len);
    try std.testing.expectEqual(@as(usize, 1000), buckets.items[0].agg.count);
    try std.testing.expectEqual(@as(usize, 500), buckets.items[1].agg.count);
    try std.testing.expectEqual(mem0_sum, buckets.items[0].agg.sum);
    try std.testing.expectEqual(mem1_sum, buckets.items[1].agg.sum);
    try std.testing.expectEqual(@as(f64, 0.0), buckets.items[0].agg.min);
    try std.testing.expectEqual(@as(f64, 999.0), buckets.items[0].agg.max);
    try std.testing.expectEqual(@as(f64, 1000.0), buckets.items[1].agg.min);
    try std.testing.expectEqual(@as(f64, 1499.0), buckets.items[1].agg.max);
    try std.testing.expectEqual(@as(i64, 1000), buckets.items[1].agg.first_ts);
    try std.testing.expectEqual(@as(i64, 1499), buckets.items[1].agg.last_ts);

    // 子块快路径直接断言：跨桶帧 consumeChunkedWindowed 返回 true 并推进帧（同一帧再 next() 不会重复读）
    {
        var rd = eng.segmentReader(&t.segments.items[0], 0xffff).?;
        defer rd.deinit();
        // 第 0 帧（0..511）：整帧同桶 → tryStatFrame 命中（不消耗子块路径）
        try std.testing.expect(rd.tryStatFrame(0, 100_000, 1000, 0) != null);
        // 第 1 帧（512..1023）：跨桶 → tryStatFrame 返回 null，子块快路径接管
        try std.testing.expect(rd.tryStatFrame(0, 100_000, 1000, 0) == null);
        var tmp: std.ArrayList(Bucket) = .empty;
        defer tmp.deinit(gpa);
        try std.testing.expect(try rd.consumeChunkedWindowed(0, 100_000, 1000, 0, &tmp));
        try std.testing.expectEqual(@as(usize, 2), tmp.items.len);
        try std.testing.expectEqual(@as(i64, 0), tmp.items[0].start_ts);
        try std.testing.expectEqual(@as(usize, 488), tmp.items[0].agg.count); // 512..999
        try std.testing.expectEqual(@as(i64, 1000), tmp.items[1].start_ts);
        try std.testing.expectEqual(@as(usize, 24), tmp.items[1].agg.count); // 1000..1023
        // 区间外：返回 false（交回 next()）
        tmp.clearRetainingCapacity();
        try std.testing.expect(!try rd.consumeChunkedWindowed(1_000_000, 2_000_000, 1000, 0, &tmp));
        // need_bounds 路径（首末值 / stddev）仍走整帧解码，结果与上面一致
        buckets.clearRetainingCapacity();
        _ = try eng.aggregateWindowedColBounds("t73", 0, 0, 100_000, 1000, true, &buckets);
        try std.testing.expectEqual(@as(usize, 2), buckets.items.len);
        try std.testing.expectEqual(@as(usize, 1000), buckets.items[0].agg.count);
        try std.testing.expectEqual(@as(f64, 0.0), buckets.items[0].agg.first_val);
        try std.testing.expectEqual(@as(f64, 999.0), buckets.items[0].agg.last_val);
        try std.testing.expectEqual(@as(f64, 1000.0), buckets.items[1].agg.first_val);
        try std.testing.expectEqual(@as(f64, 1499.0), buckets.items[1].agg.last_val);
    }

    // 细窗口（250ms）：每桶 250 点，帧内 4 桶 → 整段 + 帧 + 子块三种路径混跑，结果必须与内存一致
    {
        buckets.clearRetainingCapacity();
        _ = try eng.aggregateWindowedColBounds("t73", 0, 0, 100_000, 250, false, &buckets);
        try std.testing.expectEqual(@as(usize, 6), buckets.items.len);
        var sum_all: f64 = 0;
        for (buckets.items) |bk| {
            try std.testing.expectEqual(@as(usize, 250), bk.agg.count);
            sum_all += bk.agg.sum;
        }
        try std.testing.expectEqual(@as(f64, 1_124_250.0), sum_all); // sum(0..1499)
        try std.testing.expectEqual(@as(i64, 1250), buckets.items[5].start_ts);
        try std.testing.expectEqual(@as(f64, 1250.0), buckets.items[5].agg.min);
        try std.testing.expectEqual(@as(f64, 1499.0), buckets.items[5].agg.max);
    }

    // 落盘后的 add 行：再写 100 点（新段）→ 跨段窗口聚合仍正确（旧段 v5 + 内存）
    for (1500..1600) |i| try pts.append(gpa, .{ .ts = @intCast(i), .value = @floatFromInt(i) });
    cmd.clearRetainingCapacity();
    try encodeInsertBatch(gpa, &cmd, "t73", pts.items[1500..1600]);
    try eng.applyCommand(cmd.items);
    buckets.clearRetainingCapacity();
    _ = try eng.aggregateWindowedColBounds("t73", 0, 0, 100_000, 1000, false, &buckets);
    try std.testing.expectEqual(@as(usize, 2), buckets.items.len);
    try std.testing.expectEqual(@as(usize, 1000), buckets.items[0].agg.count);
    try std.testing.expectEqual(@as(usize, 600), buckets.items[1].agg.count);
    // 新写的 100 点（1500..1599）也在桶 1：sum(1500..1599) = (1500+1599)*100/2 = 154950
    try std.testing.expectEqual(mem1_sum + @as(f64, 154950), buckets.items[1].agg.sum);
}

test "第74轮 值列过滤：aggregateColFiltered / 窗口 / 取行（内存 vs 段一致 + need_bounds）" {
    const gpa = std.testing.allocator;
    var threaded = std.Io.Threaded.init(gpa, .{});
    defer threaded.deinit();
    const io = threaded.io();

    const dir = "zig-test-tmp/sx-nd74";
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    var eng = Engine.init(gpa);
    defer eng.deinit();
    try eng.enableSegments(io, dir);

    // 1000 点：ts = i，value = i
    var pts: std.ArrayList(Point) = .empty;
    defer pts.deinit(gpa);
    for (0..1000) |i| try pts.append(gpa, .{ .ts = @intCast(i), .value = @floatFromInt(i) });
    var cmd: std.ArrayList(u8) = .empty;
    defer cmd.deinit(gpa);
    try encodeInsertBatch(gpa, &cmd, "t74", pts.items);
    try eng.applyCommand(cmd.items);

    // 谓词：value >= 100 AND value < 200（同一列两条 AND）
    var pred: Engine.ValPred = .{ .col = 0, .n = 2 };
    pred.cmp[0] = .{ .op = .ge, .rhs = 100 };
    pred.cmp[1] = .{ .op = .lt, .rhs = 200 };
    try std.testing.expect(pred.match(100));
    try std.testing.expect(!pred.match(99));
    try std.testing.expect(!pred.match(200));

    // 聚合（内存）：count 100、sum(100..199)=14950、min 100、max 199、first/last 100/199
    {
        const a = eng.aggregateColFiltered("t74", 0, 0, 100_000, &pred, true).?;
        try std.testing.expectEqual(@as(usize, 100), a.count);
        try std.testing.expectEqual(@as(f64, 14950.0), a.sum);
        try std.testing.expectEqual(@as(f64, 100.0), a.min);
        try std.testing.expectEqual(@as(f64, 199.0), a.max);
        try std.testing.expectEqual(@as(i64, 100), a.first_ts);
        try std.testing.expectEqual(@as(i64, 199), a.last_ts);
        try std.testing.expectEqual(@as(f64, 100.0), a.first_val);
        try std.testing.expectEqual(@as(f64, 199.0), a.last_val);
        try std.testing.expectApproxEqAbs(@as(f64, 149.5), a.avg, 1e-12);
        try std.testing.expectApproxEqAbs(@sqrt(@as(f64, 833.25)), a.stddev, 1e-9);
    }
    // 谓词为空 ≡ aggregateColBounds（既有快路径）
    {
        const a0 = eng.aggregateColFiltered("t74", 0, 0, 100_000, null, false).?;
        const a1 = eng.aggregateColBounds("t74", 0, 0, 100_000, false).?;
        try std.testing.expectEqual(a1.count, a0.count);
        try std.testing.expectEqual(a1.sum, a0.sum);
    }
    // 时间区间 + 值过滤一起收窄：ts in [150, 400] 且 value >= 300 → 300..400 共 101 点
    {
        var pred2: Engine.ValPred = .{ .col = 0, .n = 1 };
        pred2.cmp[0] = .{ .op = .ge, .rhs = 300 };
        const a = eng.aggregateColFiltered("t74", 0, 150, 400, &pred2, false).?;
        try std.testing.expectEqual(@as(usize, 101), a.count);
        try std.testing.expectEqual(@as(f64, 300.0), a.min);
        try std.testing.expectEqual(@as(f64, 400.0), a.max);
    }

    // 窗口聚合（内存）：win=250，value >= 100（4 桶；首个桶只算 100..249）
    var pred_w: Engine.ValPred = .{ .col = 0, .n = 1 };
    pred_w.cmp[0] = .{ .op = .ge, .rhs = 100 };
    var mem_b: std.ArrayList(Bucket) = .empty;
    defer mem_b.deinit(gpa);
    _ = try eng.aggregateWindowedColFiltered("t74", 0, 0, 100_000, 250, &pred_w, false, &mem_b);
    try std.testing.expectEqual(@as(usize, 4), mem_b.items.len);
    try std.testing.expectEqual(@as(usize, 150), mem_b.items[0].agg.count); // 100..249
    try std.testing.expectEqual(@as(f64, 26175.0), mem_b.items[0].agg.sum);
    try std.testing.expectEqual(@as(usize, 250), mem_b.items[1].agg.count);
    try std.testing.expectEqual(@as(f64, 93625.0), mem_b.items[1].agg.sum);
    try std.testing.expectEqual(@as(f64, 156125.0), mem_b.items[2].agg.sum);
    try std.testing.expectEqual(@as(f64, 218625.0), mem_b.items[3].agg.sum);
    try std.testing.expectEqual(@as(i64, 100), mem_b.items[0].agg.first_ts);
    try std.testing.expectEqual(@as(i64, 249), mem_b.items[0].agg.last_ts);

    // 取行（内存）：filter value >= 998 → 2 行（ts 998/999）
    var rows: std.ArrayList(WideRow) = .empty;
    defer rows.deinit(gpa);
    var pred_hi: Engine.ValPred = .{ .col = 0, .n = 1 };
    pred_hi.cmp[0] = .{ .op = .ge, .rhs = 998 };
    _ = try eng.appendRangeWideFiltered("t74", 0, 100_000, &pred_hi, 10, &rows);
    try std.testing.expectEqual(@as(usize, 2), rows.items.len);
    try std.testing.expectEqual(@as(i64, 998), rows.items[0].ts);
    try std.testing.expectEqual(@as(f64, 999.0), rows.items[1].vals[0]);
    rows.clearRetainingCapacity();
    _ = try eng.appendRangeWideFiltered("t74", 0, 100_000, &pred_hi, 1, &rows); // limit 是过滤后的行数
    try std.testing.expectEqual(@as(usize, 1), rows.items.len);
    try std.testing.expectEqual(@as(i64, 998), rows.items[0].ts);

    // 全落盘（内存空、全在段里）→ 结果必须与内存口径一致
    _ = try eng.flushToSegment("t74", 1_000_000);
    try std.testing.expectEqual(@as(usize, 0), eng.getTable("t74").?.rowCount());
    {
        const a = eng.aggregateColFiltered("t74", 0, 0, 100_000, &pred, true).?;
        try std.testing.expectEqual(@as(usize, 100), a.count);
        try std.testing.expectEqual(@as(f64, 14950.0), a.sum);
        try std.testing.expectEqual(@as(f64, 100.0), a.min);
        try std.testing.expectEqual(@as(f64, 199.0), a.max);
        try std.testing.expectEqual(@as(i64, 100), a.first_ts);
        try std.testing.expectEqual(@as(i64, 199), a.last_ts);
        try std.testing.expectEqual(@as(f64, 100.0), a.first_val);
        try std.testing.expectEqual(@as(f64, 199.0), a.last_val);
        try std.testing.expectApproxEqAbs(@sqrt(@as(f64, 833.25)), a.stddev, 1e-9);
    }
    {
        var seg_b: std.ArrayList(Bucket) = .empty;
        defer seg_b.deinit(gpa);
        _ = try eng.aggregateWindowedColFiltered("t74", 0, 0, 100_000, 250, &pred_w, false, &seg_b);
        try std.testing.expectEqual(mem_b.items.len, seg_b.items.len);
        for (mem_b.items, seg_b.items) |m, s2| {
            try std.testing.expectEqual(m.start_ts, s2.start_ts);
            try std.testing.expectEqual(m.agg.count, s2.agg.count);
            try std.testing.expectEqual(m.agg.sum, s2.agg.sum);
            try std.testing.expectEqual(m.agg.min, s2.agg.min);
            try std.testing.expectEqual(m.agg.max, s2.agg.max);
            try std.testing.expectEqual(m.agg.first_ts, s2.agg.first_ts);
            try std.testing.expectEqual(m.agg.last_ts, s2.agg.last_ts);
        }
    }
    rows.clearRetainingCapacity();
    _ = try eng.appendRangeWideFiltered("t74", 0, 100_000, &pred_hi, 10, &rows);
    try std.testing.expectEqual(@as(usize, 2), rows.items.len);
    try std.testing.expectEqual(@as(i64, 999), rows.items[1].ts);

    // 没有匹配的点 → count=0（不是 null）
    var pred_none: Engine.ValPred = .{ .col = 0, .n = 1 };
    pred_none.cmp[0] = .{ .op = .gt, .rhs = 1.0e9 };
    const an = eng.aggregateColFiltered("t74", 0, 0, 100_000, &pred_none, false).?;
    try std.testing.expectEqual(@as(usize, 0), an.count);

    // 列越界 → null
    var pred_bad: Engine.ValPred = .{ .col = 3, .n = 1 };
    pred_bad.cmp[0] = .{ .op = .ge, .rhs = 0 };
    try std.testing.expect(eng.aggregateColFiltered("t74", 0, 0, 100_000, &pred_bad, false) == null);
}

test "第77轮 twa 时间加权平均：等/不等间隔 + 单点 + 跨块/跨段一致 + 空区间" {
    const gpa = std.testing.allocator;
    var threaded = std.Io.Threaded.init(gpa, .{});
    defer threaded.deinit();
    const io = threaded.io();

    const dir = "zig-test-tmp/sx-nd77";
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    var eng = Engine.init(gpa);
    defer eng.deinit();
    try eng.enableSegments(io, dir);

    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);
    var pts: std.ArrayList(Point) = .empty;
    defer pts.deinit(gpa);

    // 1) 等间隔：ts 0,10,20,30；v 1,2,3,4 → area = 10+20+30 = 60；span 30 → twa = 2
    for ([_]i64{ 0, 10, 20, 30 }, [_]f64{ 1, 2, 3, 4 }) |t0, v0| try pts.append(gpa, .{ .ts = t0, .value = v0 });
    try encodeInsertBatch(gpa, &buf, "t77", pts.items);
    try eng.applyCommand(buf.items);
    try std.testing.expectApproxEqAbs(@as(f64, 2.0), eng.aggregateColTwa("t77", 0, 0, 100).?, 1e-12);
    // 区间收窄到 [0,20]：v 1,2,3 → area = 10+20 = 30；span 20 → 1.5
    try std.testing.expectApproxEqAbs(@as(f64, 1.5), eng.aggregateColTwa("t77", 0, 0, 20).?, 1e-12);
    // 全落盘（只剩段）→ 结果一致
    _ = try eng.flushToSegment("t77", 1_000_000);
    try std.testing.expectApproxEqAbs(@as(f64, 2.0), eng.aggregateColTwa("t77", 0, 0, 100).?, 1e-12);

    // 2) 不等间隔：ts 0,1,11；v 0,10,20 → area = 0*1 + 10*10 = 100；span 11 → 100/11
    pts.clearRetainingCapacity();
    for ([_]i64{ 0, 1, 11 }, [_]f64{ 0, 10, 20 }) |t0, v0| try pts.append(gpa, .{ .ts = t0, .value = v0 });
    buf.clearRetainingCapacity();
    try encodeInsertBatch(gpa, &buf, "t77b", pts.items);
    try eng.applyCommand(buf.items);
    try std.testing.expectApproxEqAbs(@as(f64, 100.0 / 11.0), eng.aggregateColTwa("t77b", 0, 0, 100).?, 1e-12);

    // 3) 单点 → 就是该点值
    pts.clearRetainingCapacity();
    try pts.append(gpa, .{ .ts = 5, .value = 7.25 });
    buf.clearRetainingCapacity();
    try encodeInsertBatch(gpa, &buf, "t77c", pts.items);
    try eng.applyCommand(buf.items);
    try std.testing.expectEqual(@as(f64, 7.25), eng.aggregateColTwa("t77c", 0, 0, 100).?);

    // 4) 跨块（1500 点 = 3 块：ts=i, v=i）→ Σ i (i=0..1498) / 1499 = 749
    pts.clearRetainingCapacity();
    for (0..1500) |i| try pts.append(gpa, .{ .ts = @intCast(i), .value = @floatFromInt(i) });
    buf.clearRetainingCapacity();
    try encodeInsertBatch(gpa, &buf, "t77d", pts.items);
    try eng.applyCommand(buf.items);
    try std.testing.expectApproxEqAbs(@as(f64, 749.0), eng.aggregateColTwa("t77d", 0, 0, 100_000).?, 1e-9);
    // 落盘一半（段 + 内存）→ 一致
    _ = try eng.flushToSegment("t77d", 512);
    try std.testing.expectApproxEqAbs(@as(f64, 749.0), eng.aggregateColTwa("t77d", 0, 0, 100_000).?, 1e-9);

    // 5) 空区间 → 0；表不存在 / 列越界 → null
    try std.testing.expectEqual(@as(f64, 0), eng.aggregateColTwa("t77", 0, 1000, 2000).?);
    try std.testing.expect(eng.aggregateColTwa("nope", 0, 0, 100) == null);
    try std.testing.expect(eng.aggregateColTwa("t77", 3, 0, 100) == null);
}
