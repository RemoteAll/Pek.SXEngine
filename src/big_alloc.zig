//! 大块缓存分配器（写入热路径用）。
//!
//! 实测（ReleaseFast，本机 i9-14900K / 32 线程）：
//!   - 复用缓冲 memcpy 810KB：**17.7µs**（46.8GB/s）
//!   - 每次新分配 810KB（smp_allocator 对 >64KB 直接 mmap/munmap）：**203µs**（系统调用 + 缺页）
//! 写入路径每批有 3–4 次这种 800KB 级新分配（Raft 条目 `dupe`、两个对端的条目 `clone`、
//! follower 解码 `dupe`），合计 ~600µs/批且都在节点锁内 → 全部走缓存复用后降到 ~20µs/批。
//!
//! 实现：≥ 64KB 的分配走「按 2 的幂分桶的空闲链表」；每块头部 32 字节记 {magic, bucket, base, total}，
//! 由 base 回收给父分配器（返回指针 = base 之后按对齐要求前推，所以任意对齐都成立）。
//! < 64KB 的分配直接透传父分配器（不带头部、无额外开销）。
//! 每桶最多保留 `max_per_bucket` 块，缓存总量上限 `max_total_bytes`，超出就还给父分配器。

const std = @import("std");

const Alignment = std.mem.Alignment;
const Allocator = std.mem.Allocator;

const header_bytes: usize = 32;
const magic: u32 = 0x53474241; // 'SGBA'
const no_bucket: u32 = 0xFFFF_FFFF;

/// 小于该字节数的分配不进缓存（直接透传父分配器）
pub const min_cached_bytes: usize = 64 * 1024;
const min_bucket: u6 = 16; // 2^16 = 64KB
const max_bucket: u6 = 26; // 2^26 = 64MB
const bucket_count: usize = max_bucket - min_bucket + 1;
const max_per_bucket: usize = 16;
const max_total_bytes: usize = 256 * 1024 * 1024;
const base_align: usize = 16;
/// 临时诊断开关（定位崩溃用；查完就关）
const trace: bool = false;
/// 能进缓存的最大请求（= 最大桶的容量）；超过就走不缓存的直接分配
const max_cached_len: usize = @as(usize, 1) << max_bucket;

const Header = extern struct {
    magic: u32,
    bucket: u32,
    base: usize,
    total: usize,
};

comptime {
    std.debug.assert(@sizeOf(Header) <= header_bytes);
    std.debug.assert(header_bytes % base_align == 0);
}

pub const BigCache = struct {
    parent: Allocator,
    mutex: std.atomic.Mutex = .unlocked,
    buckets: [bucket_count]std.ArrayList([]u8) = @splat(.empty),
    cached_bytes: usize = 0,

    pub fn init(parent: Allocator) BigCache {
        var self = BigCache{ .parent = parent };
        // 桶容量预分配：之后锁内只做 appendAssumeCapacity / orderedRemove，
        // 不在自旋锁里调父分配器（否则持锁线程一被抢占，其它线程全部空转 → 实测把 leader 卡成 80ms 级）
        for (&self.buckets) |*b| {
            b.ensureTotalCapacity(parent, max_per_bucket) catch {};
        }
        return self;
    }

    /// 释放缓存里留着的块（测试 / 进程退出用；正常运行不调用）
    pub fn deinit(self: *BigCache) void {
        for (&self.buckets) |*b| {
            for (b.items) |blk| self.parent.rawFree(blk, Alignment.fromByteUnits(base_align), @returnAddress());
            b.deinit(self.parent);
            b.* = .empty;
        }
        self.cached_bytes = 0;
    }

    pub fn allocator(self: *BigCache) Allocator {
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

    fn lock(self: *BigCache) void {
        var spins: usize = 0;
        while (!self.mutex.tryLock()) {
            spins += 1;
            if (spins % 128 == 0) std.Thread.yield() catch {};
            std.atomic.spinLoopHint();
        }
    }

    fn unlock(self: *BigCache) void {
        self.mutex.unlock();
    }

    fn bucketFor(len: usize) usize {
        const want = @max(len, min_cached_bytes);
        const bits: u6 = @intCast(std.math.log2_int_ceil(usize, want));
        const clamped: u6 = @min(@max(bits, min_bucket), max_bucket);
        return clamped - min_bucket;
    }

    fn bucketSize(bucket: usize) usize {
        const shift: u6 = @intCast(bucket + min_bucket);
        return @as(usize, 1) << shift;
    }
};

fn allocImpl(ctx: *anyopaque, len: usize, alignment: Alignment, ra: usize) ?[*]u8 {
    const self: *BigCache = @ptrCast(@alignCast(ctx));
    const align_bytes = alignment.toByteUnits();
    if (len < min_cached_bytes) return self.parent.rawAlloc(len, alignment, ra);

    if (align_bytes <= base_align and len <= max_cached_len) {
        const bucket = BigCache.bucketFor(len);
        const cap_bytes = BigCache.bucketSize(bucket);
        const total = header_bytes + cap_bytes;

        // 先从缓存取一块
        var reused: ?[]u8 = null;
        self.lock();
        const list = &self.buckets[bucket];
        if (list.items.len > 0) {
            reused = list.orderedRemove(list.items.len - 1);
            self.cached_bytes -= reused.?.len;
        }
        self.unlock();

        var blk: []u8 = undefined;
        if (reused) |r| {
            const rhdr: *const Header = @ptrCast(@alignCast(r.ptr));
            if (rhdr.magic != magic or rhdr.bucket != bucket) {
                std.debug.print("[big_alloc] 缓存块头部异常：magic=0x{x} bucket={d}（期望 {d}）\n", .{ rhdr.magic, rhdr.bucket, bucket });
            }
            blk = r;
        } else {
            const p = self.parent.rawAlloc(total, Alignment.fromByteUnits(base_align), ra) orelse return null;
            blk = p[0..total];
        }
        const base = blk.ptr;
        const hdr: *Header = @ptrCast(@alignCast(base));
        hdr.* = .{ .magic = magic, .bucket = @intCast(bucket), .base = @intFromPtr(base), .total = blk.len };
        if (trace) std.debug.print("[ba] alloc len={d} bucket={d} cap={d} total={d} -> 0x{x}\n", .{ len, bucket, cap_bytes, blk.len, @intFromPtr(base) + header_bytes });
        return base + header_bytes;
    }

    // 对齐要求 > 16（罕见）：照旧带头部，但单独分配、不进缓存
    const total = header_bytes + align_bytes + len;
    const base = self.parent.rawAlloc(total, Alignment.fromByteUnits(base_align), ra) orelse return null;
    const aligned = std.mem.alignForward(usize, @intFromPtr(base) + header_bytes, align_bytes);
    const hdr: *Header = @ptrFromInt(aligned - header_bytes);
    hdr.* = .{ .magic = magic, .bucket = no_bucket, .base = @intFromPtr(base), .total = total };
    return @ptrFromInt(aligned);
}

fn resizeImpl(ctx: *anyopaque, buf: []u8, alignment: Alignment, new_len: usize, ra: usize) bool {
    const self: *BigCache = @ptrCast(@alignCast(ctx));
    // ★ 不能跨 64KB 档位：free 是按 buf.len 决定「透传父分配器 / 走自己的头」的，
    //   跨档后 free 会走错分支（实测：跨档会让 smp_allocator 拿到错长度 → 改损坏 → 段错误）
    if (buf.len < min_cached_bytes) {
        if (new_len >= min_cached_bytes) return false;
        return self.parent.rawResize(buf, alignment, new_len, ra);
    }
    if (new_len < min_cached_bytes) return false;
    const hdr: *const Header = @ptrCast(@alignCast(buf.ptr - header_bytes));
    if (hdr.magic != magic) return false;
    // 块的实际可用容量 = base + total - 起点
    const end = hdr.base + hdr.total;
    const start = @intFromPtr(buf.ptr);
    return start <= end and new_len <= end - start;
}

fn remapImpl(ctx: *anyopaque, memory: []u8, alignment: Alignment, new_len: usize, ra: usize) ?[*]u8 {
    const self: *BigCache = @ptrCast(@alignCast(ctx));
    // ★ 不能跨 64KB 档位（与 resizeImpl 同一条规矩）：free 按 buf.len 决定走「透传父分配器」还是「自己的头」。
    //   跨档后指针语义不一致：<64KB 的块 remap 成 ≥64KB 会交给父分配器拿到无头指针，
    //   之后按 ≥64KB 释放时去读 ptr-32 的 hdr 拿到垃圾 → 走错分支 → 堆损坏/段错误。
    //   实测（§41）：Linux 上 batch=2000（32KB 载荷，< 64KB 不进缓存）+ 多连接时 ArrayList 跨档 → 稳定段错误。
    if (memory.len < min_cached_bytes) {
        if (new_len >= min_cached_bytes) return null;
        return self.parent.rawRemap(memory, alignment, new_len, ra);
    }
    if (new_len < min_cached_bytes) return null;
    // 块内还装得下就直接给回同一指针（ArrayList 增长时不用 alloc + copy + free；
    // 之前一律返回 null，每个批都白白多一次 800KB 拷贝）
    const hdr: *const Header = @ptrCast(@alignCast(memory.ptr - header_bytes));
    if (hdr.magic != magic) return null;
    const end = hdr.base + hdr.total;
    const start = @intFromPtr(memory.ptr);
    if (start <= end and new_len <= end - start) return memory.ptr;
    return null;
}

fn freeImpl(ctx: *anyopaque, buf: []u8, alignment: Alignment, ra: usize) void {
    const self: *BigCache = @ptrCast(@alignCast(ctx));
    if (buf.len < min_cached_bytes) {
        self.parent.rawFree(buf, alignment, ra);
        return;
    }
    const hdr: *const Header = @ptrCast(@alignCast(buf.ptr - header_bytes));
    if (hdr.magic != magic) {
        // 不是我们发的块（不该发生）：原样还给父分配器，别吞掉
        std.debug.print("[big_alloc] free 时头部 magic 不对（len={d} ptr=0x{x} magic=0x{x}）：按透传处理\n", .{ buf.len, @intFromPtr(buf.ptr), hdr.magic });
        self.parent.rawFree(buf, alignment, ra);
        return;
    }
    const base: [*]u8 = @ptrFromInt(hdr.base);
    const total = hdr.total;
    const bucket = hdr.bucket;
    if (trace) std.debug.print("[ba] free len={d} bucket={d} total={d} ptr=0x{x}\n", .{ buf.len, bucket, total, @intFromPtr(buf.ptr) });

    if (bucket < bucket_count) {
        var kept = false;
        self.lock();
        const list = &self.buckets[bucket];
        if (list.items.len < max_per_bucket and list.capacity > list.items.len and
            self.cached_bytes + total <= max_total_bytes)
        {
            list.appendAssumeCapacity(base[0..total]);
            self.cached_bytes += total;
            kept = true;
        }
        self.unlock();
        if (kept) return;
    }
    self.parent.rawFree(base[0..total], Alignment.fromByteUnits(base_align), ra);
}

test "大块缓存分配器：复用同一块、对齐正确、deinit 不泄漏" {
    const gpa = std.testing.allocator;
    var bc = BigCache.init(gpa);
    defer bc.deinit();
    const a = bc.allocator();

    // 1) 800KB 块：free 后应被缓存复用（拿到同一地址）
    const p1 = try a.alloc(u8, 810 * 1024);
    const addr1 = @intFromPtr(p1.ptr);
    @memset(p1, 0xAB);
    a.free(p1);

    const p2 = try a.alloc(u8, 810 * 1024);
    try std.testing.expectEqual(addr1, @intFromPtr(p2.ptr));
    try std.testing.expectEqual(p1.len, p2.len);
    @memset(p2, 0xCD); // 复用块可正常读写
    try std.testing.expectEqual(@as(u8, 0xCD), p2[p2.len - 1]);
    a.free(p2);

    // 2) 小分配透传父分配器（不带头部、不浪费）
    const s = try a.alloc(u8, 128);
    @memset(s, 1);
    a.free(s);

    // 3) 大对齐（> 16）：返回指针仍满足对齐
    const big_align: Alignment = .fromByteUnits(4096);
    const q = a.rawAlloc(200 * 1024, big_align, @returnAddress()).?;
    try std.testing.expect(@intFromPtr(q) % 4096 == 0);
    a.rawFree(q[0 .. 200 * 1024], big_align, @returnAddress());
}

test "大块缓存分配器：remap 不得跨 64KB 档位（否则 free 会走错分支 → Linux 段错误）" {
    const gpa = std.testing.allocator;
    var bc = BigCache.init(gpa);
    defer bc.deinit();
    const a = bc.allocator();

    // <64KB → ≥64KB：必须拒绝（返回 null，让调用方走 alloc + copy + free）
    const p = try a.alloc(u8, 32 * 1024);
    defer a.free(p);
    try std.testing.expect(a.remap(p, 128 * 1024) == null);

    // ≥64KB → <64KB：也必须拒绝（否则 free 会按 <64KB 透传给父分配器）
    const q = try a.alloc(u8, 128 * 1024);
    defer a.free(q);
    try std.testing.expect(a.remap(q, 32 * 1024) == null);
}
