//! Raft 持久化存储：硬状态（term / voted_for）+ 日志 WAL。
//!
//! - `MemoryStore`：测试用内存日志（可用来模拟"重启"：新 Raft 从同一个 store 恢复）。
//! - `FileStore`：目录下 `meta`（原子替换）+ `log.wal`（CRC 追加记录，容忍尾部撕裂写）。

const std = @import("std");
const zzig = @import("zzig");
const log = @import("../log_tag.zig");
const types = @import("types.zig");
const Entry = types.Entry;
const EntryKind = types.EntryKind;
const Index = types.Index;
const NodeId = types.NodeId;
const Term = types.Term;

pub const HardState = struct {
    term: Term = 0,
    voted_for: ?NodeId = null,
};

pub const Loaded = struct {
    gpa: std.mem.Allocator,
    hard_state: HardState = .{},
    entries: []Entry = &.{},

    pub fn deinit(self: *Loaded) void {
        for (self.entries) |*e| e.deinit(self.gpa);
        if (self.entries.len > 0) self.gpa.free(self.entries);
        self.entries = &.{};
    }
};

fn crc32(bytes: []const u8) u32 {
    return std.hash.Crc32.hash(bytes);
}

/// WAL 记录校验：用 XxHash64（实测 15GB/s，800KB 0.05ms；XXH3 在本项目 baseline 目标下只有 512MB/s、CRC32 472MB/s） 而不是 CRC32。
/// 实测（2026-12-31，ReleaseFast）：800KB 负载 `std.hash.Crc32` 要 1.7 ms，
/// 而同一记录的一次写+fsync 才 0.25+0.8 ms —— 校验成了 WAL 的大头。
/// 注：旧 WAL（CRC32）与本格式不兼容（开发阶段无历史数据需兼容）；meta 20 字节仍用 CRC32。
fn recordHash(bytes: []const u8) u32 {
    return @truncate(std.hash.XxHash64.hash(0, bytes));
}

// ------------------------- 内存存储 -------------------------

pub const MemoryStore = struct {
    gpa: std.mem.Allocator,
    hard_state: HardState = .{},
    entries: std.ArrayList(Entry) = .empty,

    pub fn init(gpa: std.mem.Allocator) !*MemoryStore {
        const self = try gpa.create(MemoryStore);
        self.* = .{ .gpa = gpa };
        return self;
    }

    pub fn deinit(self: *MemoryStore) void {
        for (self.entries.items) |*e| e.deinit(self.gpa);
        self.entries.deinit(self.gpa);
        self.gpa.destroy(self);
    }

    pub fn saveHardState(self: *MemoryStore, hs: HardState) !void {
        self.hard_state = hs;
    }

    pub fn appendEntries(self: *MemoryStore, entries: []const Entry) !void {
        for (entries) |e| {
            try self.entries.append(self.gpa, try e.clone(self.gpa));
        }
    }

    /// 内存存储没有落盘要求：与 appendEntries 同义
    pub fn appendEntriesNoSync(self: *MemoryStore, entries: []const Entry) !void {
        try self.appendEntries(entries);
    }

    /// 内存存储无落盘语义：空操作
    pub fn syncWal(self: *MemoryStore) !void {
        _ = self;
    }

    /// 内存存储的「WAL 截断」：只保留给定条目（测试用）
    pub fn compactWal(self: *MemoryStore, entries: []const Entry) !void {
        var fresh: std.ArrayList(Entry) = .empty;
        errdefer {
            for (fresh.items) |*e| e.deinit(self.gpa);
            fresh.deinit(self.gpa);
        }
        for (entries) |e| try fresh.append(self.gpa, try e.clone(self.gpa));
        for (self.entries.items) |*e| e.deinit(self.gpa);
        self.entries.deinit(self.gpa);
        self.entries = fresh;
    }

    pub fn truncateFrom(self: *MemoryStore, from: Index) !void {
        while (self.entries.items.len > 0) {
            const last = self.entries.items[self.entries.items.len - 1];
            if (last.index < from) break;
            var e = self.entries.pop().?;
            e.deinit(self.gpa);
        }
    }

    // 测试辅助：模拟直接从 store 恢复
    pub fn load(self: *MemoryStore, gpa: std.mem.Allocator) !Loaded {
        const entries = try gpa.alloc(Entry, self.entries.items.len);
        var built: usize = 0;
        errdefer {
            for (entries[0..built]) |*e| e.deinit(gpa);
            gpa.free(entries);
        }
        for (self.entries.items, 0..) |e, i| {
            entries[i] = try e.clone(gpa);
            built = i + 1;
        }
        return .{ .gpa = gpa, .hard_state = self.hard_state, .entries = entries };
    }
};

/// 快照：状态机序列化串（实现上是一串可回放的命令）+ 它覆盖到哪一条日志
pub const Snapshot = struct {
    gpa: std.mem.Allocator,
    index: Index,
    term: Term,
    payload: []u8,

    pub fn deinit(self: *Snapshot) void {
        if (self.payload.len > 0) self.gpa.free(self.payload);
        self.payload = &.{};
    }
};

// ------------------------- 文件存储 -------------------------

const meta_magic = "SXM1";
const meta_size = 20;

const wal_op_append: u8 = 1;
const wal_op_truncate: u8 = 2;
/// 第39轮：共享 WAL 里「按组丢弃 ≤ upto 的条目」（等价于快照后的 WAL 截断，但不重写整文件）
const wal_op_drop_prefix: u8 = 3;
/// WAL 记录头长度（u32 负载长度 + u32 校验）——头和负载同一次 write 写出
const rec_hdr_len: usize = 8;

/// 第35轮：免拷贝 WAL 记录的「片」 —— 头字节在 pc_hdr 里，负载直接引用条目 data
const PcRef = struct {
    hdr_off: u32 = 0,
    hdr_len: u32 = 0,
    data: []const u8 = &.{},
};

pub const FileStore = struct {
    gpa: std.mem.Allocator,
    io: std.Io,
    meta_path: []const u8,
    wal_path: []const u8,
    wal_file: std.Io.File,
    /// 下一条 WAL 记录的写入位置（0.17 的 File 没有 seek，一律用位置写）
    wal_offset: u64,
    /// WAL 记录组装缓冲（复用，避免每个批都重新增长/缺页——实测 800KB 批量下有明显开销）
    rec_buf: std.ArrayList(u8) = .empty,
    /// 是否有已写入但尚未 fsync 的数据（时间窗组提交：后台线程只刷脏的）
    wal_dirty: std.atomic.Value(bool) = .init(false),
    /// 第35轮：免拷贝 pending —— 记录的小头存 pc_hdr，条目负载只存切片引用（不 memcpy 810KB）
    /// §31 实测：buildRecord 里 appendSlice 拷贝占 leader 292µs / follower 228µs，都在关键路径上。
    pc_hdr: std.ArrayList(u8) = .empty,
    pc_refs: std.ArrayList(PcRef) = .empty,
    /// ping-pong 的另一半（flushPending 换手到这里写出，写完清空留容量）
    pc_flush_hdr: std.ArrayList(u8) = .empty,
    pc_flush_refs: std.ArrayList(PcRef) = .empty,
    /// 保护 pending / wal_offset / WAL 文件写（后台刷盘线程与调用线程并发）
    wmutex: std.Io.Mutex = .init,
    /// 串行化 flushPending（带上 flushing 缓冲后，不能两个线程同时换出）
    fmutex: std.Io.Mutex = .init,
    /// 串行化 syncWal：并发时 A 把记录从 pending 换出正在 write、B 的 fsync 先返回 →
    /// B 就会错误地认为「已落盘」而回包（A 的写还没进盘）
    smutex: std.Io.Mutex = .init,
    /// 诊断：时间窗模式 append 的次数 / 总纳秒 / 等锁纳秒（node.stop 时打印）
    prof_append_calls: std.atomic.Value(u64) = .init(0),
    prof_append_ns: std.atomic.Value(u64) = .init(0),
    prof_append_lock_ns: std.atomic.Value(u64) = .init(0),
    /// 诊断：pending 缓冲扩容次数与当前容量（判断 buildRecord 慢是不是每次都在重新长缓冲）
    prof_grow_calls: std.atomic.Value(u64) = .init(0),
    prof_cap_now: std.atomic.Value(u64) = .init(0),
    /// 诊断：buildRecord 内部细分（appendSlice 拷贝 / 哈希）
    prof_slice_ns: std.atomic.Value(u64) = .init(0),
    prof_hash_ns: std.atomic.Value(u64) = .init(0),
    /// 诊断：syncWal 次数与总纳秒（= flushPending + fsync；判断一次 fsync 盖了几批）
    prof_sync_calls: std.atomic.Value(u64) = .init(0),
    prof_sync_ns: std.atomic.Value(u64) = .init(0),
    /// 快照文件路径（`<dir>/snapshot`）
    snapshot_path: []const u8,
    /// 已被 fsync 覆盖到的文件偏移（组提交用：pending 空且 offset 已被覆盖 → 不必再 fsync）
    synced_offset: u64 = 0,
    /// 共享 WAL 模式（第39轮 NodeWal）：本组的 WAL 不写自己的 `log.wal`，而是写节点级的
    /// `nodewal/node.wal`（记录里带 gid）→ **一次 fsync 覆盖本节点所有组**。
    /// `host` 指向节点级 WAL 宿主（宿主自己 host == null）。
    host: ?*FileStore = null,
    /// 共享 WAL 模式下本组的组号（记录里带它）
    gid: u32 = 0,

    /// 打开一个组的存储目录（`<dir>/meta` + `<dir>/log.wal` + `<dir>/snapshot`）
    pub fn open(gpa: std.mem.Allocator, io: std.Io, dir_path: []const u8) !*FileStore {
        return openImpl(gpa, io, dir_path, "log.wal", null, 0);
    }

    /// 打开节点级共享 WAL 宿主（记录带 gid；宿主自己不写 meta/snapshot）
    pub fn openHost(gpa: std.mem.Allocator, io: std.Io, dir_path: []const u8, wal_name: []const u8) !*FileStore {
        return openImpl(gpa, io, dir_path, wal_name, null, 0);
    }

    /// 打开一个「用共享 WAL 的组」：meta/snapshot 仍在自己的目录，WAL 写进 `host`（带本组 gid）
    pub fn openShared(gpa: std.mem.Allocator, io: std.Io, dir_path: []const u8, host: *FileStore, gid: u32) !*FileStore {
        return openImpl(gpa, io, dir_path, "log.wal", host, gid);
    }

    fn openImpl(gpa: std.mem.Allocator, io: std.Io, dir_path: []const u8, wal_name: []const u8, host: ?*FileStore, gid: u32) !*FileStore {
        const self = try gpa.create(FileStore);
        errdefer gpa.destroy(self);

        // 目录创建复用 zzig.fsio.makePath（不走 statx，旧内核对 Linux 友好）
        zzig.fsio.makePath(io, dir_path) catch |e| {
            log.err("打开存储失败：创建数据目录 {s} 出错：{s}", .{ dir_path, @errorName(e) });
            return e;
        };

        const meta_path = try std.fs.path.join(gpa, &.{ dir_path, "meta" });
        errdefer gpa.free(meta_path);
        const snapshot_path = try std.fs.path.join(gpa, &.{ dir_path, "snapshot" });
        errdefer gpa.free(snapshot_path);

        var wal_path: []const u8 = undefined;
        var wal_file: std.Io.File = undefined;
        var wal_offset: u64 = 0;
        if (host) |h| {
            // 共享 WAL：不建自己的 log.wal，路径/句柄都借用宿主的（本对象不读写也不关闭它）
            wal_path = try gpa.dupe(u8, h.wal_path);
            wal_file = h.wal_file;
        } else {
            wal_path = try std.fs.path.join(gpa, &.{ dir_path, wal_name });
            errdefer gpa.free(wal_path);
            const wf = std.Io.Dir.cwd().createFile(io, wal_path, .{ .truncate = false, .read = true }) catch |e| {
                log.err("打开存储失败：打开 WAL 文件 {s} 出错：{s}", .{ wal_path, @errorName(e) });
                return e;
            };
            errdefer wf.close(io);
            wal_offset = wf.length(io) catch |e| {
                log.err("打开存储失败：读取 WAL 文件 {s} 长度出错：{s}", .{ wal_path, @errorName(e) });
                return e;
            };
            wal_file = wf;
        }

        self.* = .{
            .gpa = gpa,
            .io = io,
            .meta_path = meta_path,
            .wal_path = wal_path,
            .snapshot_path = snapshot_path,
            .wal_file = wal_file,
            .wal_offset = wal_offset,
            .synced_offset = wal_offset,
            .host = host,
            .gid = gid,
        };
        return self;
    }

    pub fn close(self: *FileStore) void {
        self.rec_buf.deinit(self.gpa);
        self.pc_hdr.deinit(self.gpa);
        self.pc_refs.deinit(self.gpa);
        self.pc_flush_hdr.deinit(self.gpa);
        self.pc_flush_refs.deinit(self.gpa);
        // 共享 WAL 的组借用宿主的句柄 → 不能在这里关（否则宿主 WAL 被关掉）
        if (self.host == null) self.wal_file.close(self.io);
        self.gpa.free(self.meta_path);
        self.gpa.free(self.wal_path);
        self.gpa.free(self.snapshot_path);
        self.gpa.destroy(self);
    }

    pub fn saveHardState(self: *FileStore, hs: HardState) !void {
        var buf: [meta_size]u8 = undefined;
        @memcpy(buf[0..4], meta_magic);
        std.mem.writeInt(u64, buf[4..12], hs.term, .little);
        std.mem.writeInt(u32, buf[12..16], hs.voted_for orelse 0, .little);
        std.mem.writeInt(u32, buf[16..20], crc32(buf[0..16]), .little);

        // 原子写 + fsync 复用 zzig.fsio.writeFileDurable（写 tmp → sync → 替换）
        zzig.fsio.writeFileDurable(self.io, self.gpa, self.meta_path, &buf) catch |e| {
            log.err("持久化 Raft 硬状态失败：写 {s} 出错：{s}（term={d} voted_for={?d}）", .{
                self.meta_path, @errorName(e), hs.term, hs.voted_for,
            });
            return e;
        };
    }

    /// 写快照文件（原子 + fsync）：[SXS1][index u64][term u64][len u32][payload][crc32]
    pub fn saveSnapshot(self: *FileStore, index: Index, term: Term, payload: []const u8) !void {
        var buf: std.ArrayList(u8) = .empty;
        defer buf.deinit(self.gpa);
        try buf.appendSlice(self.gpa, "SXS1");
        try appendU64(&buf, self.gpa, @intCast(index));
        try appendU64(&buf, self.gpa, @intCast(term));
        try appendU32(&buf, self.gpa, @intCast(payload.len));
        try buf.appendSlice(self.gpa, payload);
        try appendU32(&buf, self.gpa, crc32(buf.items));
        zzig.fsio.writeFileDurable(self.io, self.gpa, self.snapshot_path, buf.items) catch |e| {
            log.err("写快照失败：{s} index={d} 出错：{s}", .{ self.snapshot_path, index, @errorName(e) });
            return e;
        };
    }

    /// 读快照；文件不存在返回 null（首次启动）
    pub fn loadSnapshot(self: *FileStore, gpa: std.mem.Allocator) !?Snapshot {
        const raw = zzig.fsio.readFileAlloc(self.io, gpa, self.snapshot_path, 1 << 31) catch |e| switch (e) {
            error.FileNotFound => return null,
            else => {
                log.err("读快照失败：{s} 出错：{s}", .{ self.snapshot_path, @errorName(e) });
                return e;
            },
        };
        defer gpa.free(raw);
        if (raw.len < 24 + 4 or !std.mem.eql(u8, raw[0..4], "SXS1")) return error.CorruptSnapshot;
        const index = std.mem.readInt(u64, raw[4..12], .little);
        const term = std.mem.readInt(u64, raw[12..20], .little);
        const plen = std.mem.readInt(u32, raw[20..24], .little);
        if (raw.len != 24 + @as(usize, plen) + 4) return error.CorruptSnapshot;
        const want = std.mem.readInt(u32, raw[24 + plen ..][0..4], .little);
        if (want != crc32(raw[0 .. 24 + plen])) return error.CorruptSnapshot;
        const payload = try gpa.dupe(u8, raw[24 .. 24 + plen]);
        return .{ .gpa = gpa, .index = index, .term = term, .payload = payload };
    }

    /// 快照后截断 WAL：
    /// - 组内 WAL（非共享）：用剩余条目重写 log.wal（原子替换后重新打开）
    /// - 共享 WAL：给本组写一条「丢弃 ≤ upto」的墓碑记录（不重写整个节点文件）
    pub fn compactWal(self: *FileStore, upto: Index, entries: []const Entry) !void {
        if (self.host) |h| return h.writeDropPrefix(self.gid, upto);
        self.wmutex.lockUncancelable(self.io);
        defer self.wmutex.unlock(self.io);
        self.rec_buf.clearRetainingCapacity();
        if (entries.len > 0) {
            var need: usize = rec_hdr_len + 1 + 4;
            for (entries) |e| need += 8 + 8 + 1 + 4 + e.data.len;
            try self.rec_buf.ensureTotalCapacity(self.gpa, need);
            try self.rec_buf.resize(self.gpa, rec_hdr_len);
            const payload = &self.rec_buf;
            try payload.append(self.gpa, wal_op_append);
            try appendU32(payload, self.gpa, @intCast(entries.len));
            for (entries) |e| {
                try appendU64(payload, self.gpa, e.index);
                try appendU64(payload, self.gpa, e.term);
                try payload.append(self.gpa, @backingInt(e.kind));
                try appendU32(payload, self.gpa, @intCast(e.data.len));
                try payload.appendSlice(self.gpa, e.data);
            }
            const buf = self.rec_buf.items;
            std.mem.writeInt(u32, buf[0..4], @intCast(buf.len - rec_hdr_len), .little);
            std.mem.writeInt(u32, buf[4..8], recordHash(buf[rec_hdr_len..]), .little);
        }
        self.wal_file.close(self.io);
        const wd = zzig.fsio.writeFileDurable(self.io, self.gpa, self.wal_path, self.rec_buf.items);
        self.wal_file = std.Io.Dir.cwd().createFile(self.io, self.wal_path, .{ .truncate = false, .read = true }) catch |e2| {
            log.err("截断 WAL 后重开失败：{s}：{s}", .{ self.wal_path, @errorName(e2) });
            return e2;
        };
        wd catch |e| {
            log.err("截断 WAL 失败：写 {s} 出错：{s}", .{ self.wal_path, @errorName(e) });
            return e;
        };
        self.wal_offset = self.rec_buf.items.len;
        self.synced_offset = self.wal_offset; // writeFileDurable 已 fsync
        self.pc_hdr.clearRetainingCapacity();
        self.pc_refs.clearRetainingCapacity(); // pending 里的字节已包含在重写后的 WAL 里
        self.pc_flush_hdr.clearRetainingCapacity();
        self.pc_flush_refs.clearRetainingCapacity();
        self.wal_dirty.store(false, .release);
    }

    /// 共享 WAL：写一条「本组丢弃 ≤ upto 的条目」的墓碑记录。
    /// 不用 fsync：崩溃后重放会多出 ≤ 快照覆盖点的条目，Raft.init 会把 ≤ snapshot_index 的过滤掉。
    fn writeDropPrefix(self: *FileStore, gid: u32, upto: Index) !void {
        try self.flushPending(); // 顺序：先落掉攒着的记录，墓碑接在文件尾
        self.rec_buf.clearRetainingCapacity();
        try self.rec_buf.resize(self.gpa, rec_hdr_len);
        const payload = &self.rec_buf;
        try payload.append(self.gpa, wal_op_drop_prefix);
        try appendU32(payload, self.gpa, gid);
        try appendU64(payload, self.gpa, upto);
        try self.finishRecord(false);
    }

    pub fn appendEntries(self: *FileStore, entries: []const Entry) !void {
        return self.appendEntriesImpl(entries, true);
    }

    /// 只写 WAL 不 fsync（组提交：由调用方稍后统一 `syncWal` 一次）
    pub fn appendEntriesNoSync(self: *FileStore, entries: []const Entry) !void {
        return self.appendEntriesImpl(entries, false);
    }

    /// 共享 WAL：pending 已清空且文件偏移已被 fsync 覆盖 → 不必再 fsync（组提交判断）
    pub fn isFullySynced(self: *FileStore) bool {
        self.wmutex.lockUncancelable(self.io);
        defer self.wmutex.unlock(self.io);
        return self.pc_refs.items.len == 0 and self.synced_offset >= self.wal_offset;
    }

    /// 把已写入 WAL 的记录刷到磁盘（组提交：一次 fsync 覆盖之前写入的所有条目）
    /// 时间窗模式下先把 pending 里攒着的字节写进文件，再 fsync。
    pub fn syncWal(self: *FileStore) !void {
        if (self.host) |h| return h.syncWal();
        self.smutex.lockUncancelable(self.io);
        defer self.smutex.unlock(self.io);
        const s0: u64 = @intCast(std.Io.Clock.real.now(self.io).nanoseconds);
        try self.flushPending();
        // 本次 fsync 能覆盖到的偏移（必须在 fsync 之前取：其后追加的记录不包含在内）
        var covered: u64 = 0;
        {
            self.wmutex.lockUncancelable(self.io);
            covered = self.wal_offset;
            self.wmutex.unlock(self.io);
        }
        self.wal_file.sync(self.io) catch |e| {
            log.err("WAL 落盘失败：{s} offset={d} fsync 出错：{s}", .{ self.wal_path, self.wal_offset, @errorName(e) });
            return e;
        };
        const s1: u64 = @intCast(std.Io.Clock.real.now(self.io).nanoseconds);
        const el_ns: u64 = s1 - s0;
        _ = self.prof_sync_calls.fetchAdd(1, .monotonic);
        _ = self.prof_sync_ns.fetchAdd(el_ns, .monotonic);
        // 第38轮：慢 fsync 告警 —— §37 的 strict 塌陷（0.51M）实测就是本机盘 fsync 从 30ms 抖动到 0.7–1.15s，
        //   当时日志里看不到任何线索（无换主/超时），加这条方便事后一眼确认是盘而不是代码。
        if (el_ns > 200 * std.time.ns_per_ms) {
            log.warn("WAL 落盘很慢（疑似本机盘长尾）：{s} offset={d} 本次 fsync={d}ms（单流中位约 3ms）", .{
                self.wal_path, self.wal_offset, el_ns / std.time.ns_per_ms,
            });
        }
        // 只有 pending 真的空才清 dirty：fsync 期间可能又有新记录攒进来（下一轮再刷）
        self.wmutex.lockUncancelable(self.io);
        if (covered > self.synced_offset) self.synced_offset = covered;
        const empty = self.pc_refs.items.len == 0;
        self.wmutex.unlock(self.io);
        if (empty) self.wal_dirty.store(false, .release);
    }

    /// 把 pending 里攒着的 WAL 字节写进文件（不 fsync）。
    /// 时间窗模式下 `appendEntriesNoSync` 只在内存里攒，800KB 的 write 系统调用从调用线程挪到这里。
    /// 锁内只做「换出缓冲 + 预订文件位置」，真正的 write 在锁外做 ——
    /// 否则 write 期间 appender 全被 wmutex 挡在外面（实测 follower 的 step 会被卡 2.5–3.5ms）。
    pub fn flushPending(self: *FileStore) !void {
        if (self.host) |h| return h.flushPending();
        self.fmutex.lockUncancelable(self.io);
        defer self.fmutex.unlock(self.io);
        var start_off: u64 = 0;
        {
            self.wmutex.lockUncancelable(self.io);
            defer self.wmutex.unlock(self.io);
            if (self.pc_refs.items.len == 0) return;
            // ping-pong 换手：pc_* → pc_flush_*（两边容量都留着）
            std.mem.swap(std.ArrayList(u8), &self.pc_hdr, &self.pc_flush_hdr);
            std.mem.swap(std.ArrayList(PcRef), &self.pc_refs, &self.pc_flush_refs);
            start_off = self.wal_offset;
            var total: usize = 0;
            for (self.pc_flush_refs.items) |r| total += @as(usize, r.hdr_len) + r.data.len;
            self.wal_offset += total;
        }
        defer {
            self.wmutex.lockUncancelable(self.io);
            self.pc_flush_hdr.clearRetainingCapacity();
            self.pc_flush_refs.clearRetainingCapacity();
            self.wmutex.unlock(self.io);
        }

        // 第35轮：分段写出（头一小段 + 负载一大段），不再先把 810KB 拷进一块连续缓冲
        var off = start_off;
        for (self.pc_flush_refs.items) |r| {
            if (r.hdr_len > 0) {
                const hs = self.pc_flush_hdr.items[r.hdr_off .. r.hdr_off + r.hdr_len];
                self.wal_file.writePositionalAll(self.io, hs, off) catch |err| {
                    log.err("写 WAL 失败（后台刷 pending 记录头）：{s} offset={d} 写 {d} 字节出错：{s}", .{ self.wal_path, off, hs.len, @errorName(err) });
                    return err;
                };
                off += hs.len;
            }
            if (r.data.len > 0) {
                self.wal_file.writePositionalAll(self.io, r.data, off) catch |err| {
                    log.err("写 WAL 失败（后台刷 pending 负载）：{s} offset={d} 写 {d} 字节出错：{s}", .{ self.wal_path, off, r.data.len, @errorName(err) });
                    return err;
                };
                off += r.data.len;
            }
        }
    }

    fn appendEntriesImpl(self: *FileStore, entries: []const Entry, sync: bool) !void {
        if (self.host) |h| return h.appendEntriesImplGid(self.gid, entries, sync);
        return self.appendEntriesImplGid(null, entries, sync);
    }

    /// `gid` 非空 = 共享 WAL 记录（负载里带组号）
    fn appendEntriesImplGid(self: *FileStore, gid: ?u32, entries: []const Entry, sync: bool) !void {
        if (entries.len == 0) return;
        if (!sync) {
            // ★ 时间窗/strict：只把「小头 + 负载引用」攒进 pending（不拷贝 810KB），
            //   write 与 fsync 交给后台线程。
            const t0: u64 = @intCast(std.Io.Clock.real.now(self.io).nanoseconds);
            self.wmutex.lockUncancelable(self.io);
            defer self.wmutex.unlock(self.io);
            const t1: u64 = @intCast(std.Io.Clock.real.now(self.io).nanoseconds);
            const cap0 = self.pc_hdr.capacity;
            try self.buildRecordRefs(entries, gid);
            if (self.pc_hdr.capacity != cap0) _ = self.prof_grow_calls.fetchAdd(1, .monotonic);
            self.prof_cap_now.store(self.pc_hdr.capacity, .monotonic);
            self.wal_dirty.store(true, .release);
            const t2: u64 = @intCast(std.Io.Clock.real.now(self.io).nanoseconds);
            _ = self.prof_append_lock_ns.fetchAdd(t1 - t0, .monotonic);
            _ = self.prof_append_ns.fetchAdd(t2 - t1, .monotonic);
            _ = self.prof_append_calls.fetchAdd(1, .monotonic);
            return;
        }
        try self.flushPending(); // 严格模式：先把 pending 写掉，新记录接在文件尾
        self.rec_buf.clearRetainingCapacity();
        try self.buildRecord(&self.rec_buf, entries, gid);
        try self.finishRecord(true);
    }

    /// 把一批条目拼成一条 WAL 记录追加进 `buf`（前 8 字节记录头 + 负载；头拼完回填）
    fn buildRecord(self: *FileStore, buf: *std.ArrayList(u8), entries: []const Entry, gid: ?u32) !void {
        const start = buf.items.len;
        try buf.resize(self.gpa, start + rec_hdr_len);
        try buf.append(self.gpa, wal_op_append);
        if (gid) |g| try appendU32(buf, self.gpa, g);
        try appendU32(buf, self.gpa, @intCast(entries.len));
        for (entries) |e| {
            try appendU64(buf, self.gpa, e.index);
            try appendU64(buf, self.gpa, e.term);
            try buf.append(self.gpa, @backingInt(e.kind));
            try appendU32(buf, self.gpa, @intCast(e.data.len));
            const s0: u64 = @intCast(std.Io.Clock.real.now(self.io).nanoseconds);
            try buf.appendSlice(self.gpa, e.data);
            const s1: u64 = @intCast(std.Io.Clock.real.now(self.io).nanoseconds);
            _ = self.prof_slice_ns.fetchAdd(s1 - s0, .monotonic);
        }
        const rec = buf.items[start..];
        std.mem.writeInt(u32, rec[0..4], @intCast(rec.len - rec_hdr_len), .little);
        const h0: u64 = @intCast(std.Io.Clock.real.now(self.io).nanoseconds);
        const hval = recordHash(rec[rec_hdr_len..]);
        const h1: u64 = @intCast(std.Io.Clock.real.now(self.io).nanoseconds);
        _ = self.prof_hash_ns.fetchAdd(h1 - h0, .monotonic);
        std.mem.writeInt(u32, rec[4..8], hval, .little);
    }

    /// 第35轮：免拷贝拼 WAL 记录 —— 小头追加进 pc_hdr，条目负载只存切片引用；
    /// 记录头（payload 长度 + XxHash64）用流式哈希算，不把 810KB 拼成一整块。
    fn buildRecordRefs(self: *FileStore, entries: []const Entry, gid: ?u32) !void {
        const rec_start = self.pc_hdr.items.len;
        const ref_start = self.pc_refs.items.len;
        try self.pc_hdr.resize(self.gpa, rec_start + rec_hdr_len);
        try self.pc_hdr.append(self.gpa, wal_op_append);
        if (gid) |g| try appendU32(&self.pc_hdr, self.gpa, g);
        try appendU32(&self.pc_hdr, self.gpa, @intCast(entries.len));
        var hdr_start = rec_start;
        for (entries) |entry| {
            try appendU64(&self.pc_hdr, self.gpa, entry.index);
            try appendU64(&self.pc_hdr, self.gpa, entry.term);
            try self.pc_hdr.append(self.gpa, @backingInt(entry.kind));
            try appendU32(&self.pc_hdr, self.gpa, @intCast(entry.data.len));
            try self.pc_refs.append(self.gpa, .{
                .hdr_off = @intCast(hdr_start),
                .hdr_len = @intCast(self.pc_hdr.items.len - hdr_start),
            });
            try self.pc_refs.append(self.gpa, .{ .data = entry.data });
            hdr_start = self.pc_hdr.items.len;
        }
        var h = std.hash.XxHash64.init(0);
        var skip: usize = rec_hdr_len; // 记录头 8 字节本身不进哈希
        var total: usize = 0;
        for (self.pc_refs.items[ref_start..]) |r| {
            if (r.hdr_len > 0) {
                var hs = self.pc_hdr.items[r.hdr_off .. r.hdr_off + r.hdr_len];
                if (skip > 0) {
                    const k = @min(skip, hs.len);
                    hs = hs[k..];
                    skip -= k;
                }
                if (hs.len > 0) {
                    h.update(hs);
                    total += hs.len;
                }
            }
            if (r.data.len > 0) {
                h.update(r.data);
                total += r.data.len;
            }
        }
        std.mem.writeInt(u32, self.pc_hdr.items[rec_start..][0..4], @intCast(total), .little);
        std.mem.writeInt(u32, self.pc_hdr.items[rec_start + 4 ..][0..4], @truncate(h.final()), .little);
    }

    pub fn truncateFrom(self: *FileStore, from: Index) !void {
        if (self.host) |h| return h.truncateFromGid(self.gid, from);
        return self.truncateFromGid(null, from);
    }

    fn truncateFromGid(self: *FileStore, gid: ?u32, from: Index) !void {
        try self.flushPending(); // 先落掉攒着的记录，再写截断标记（顺序不能反）
        self.rec_buf.clearRetainingCapacity();
        try self.rec_buf.resize(self.gpa, rec_hdr_len);
        const payload = &self.rec_buf;
        try payload.append(self.gpa, wal_op_truncate);
        if (gid) |g| try appendU32(payload, self.gpa, g);
        try appendU64(payload, self.gpa, from);
        try self.finishRecord(true);
    }

    /// 补上记录头（长度 + 校验）并把 `rec_buf` 整体一次写出；`sync` 为真时顺手 fsync
    fn finishRecord(self: *FileStore, sync: bool) !void {
        const buf = self.rec_buf.items;
        const payload_len = buf.len - rec_hdr_len;
        std.mem.writeInt(u32, buf[0..4], @intCast(payload_len), .little);
        std.mem.writeInt(u32, buf[4..8], recordHash(buf[rec_hdr_len..]), .little);

        {
            self.wmutex.lockUncancelable(self.io);
            defer self.wmutex.unlock(self.io);
            self.wal_file.writePositionalAll(self.io, buf, self.wal_offset) catch |e| {
                log.err("写 WAL 失败：{s} offset={d} 写记录 {d} 字节出错：{s}", .{ self.wal_path, self.wal_offset, buf.len, @errorName(e) });
                return e;
            };
            self.wal_offset += buf.len;
        }
        if (sync) {
            try self.syncWal();
        } else {
            self.wal_dirty.store(true, .release);
        }
    }

    /// 读取并重放 WAL + meta；尾部撕裂/CRC 错误处停止（容忍未完成写）
    /// 共享 WAL 模式下：meta 仍读本组目录的，WAL 读节点级 node.wal（只取本组 gid 的记录）
    pub fn load(self: *FileStore, gpa: std.mem.Allocator) !Loaded {
        var loaded: Loaded = .{ .gpa = gpa };

        // 1) meta（文件读复用 zzig.fsio.readFileAlloc）
        if (zzig.fsio.readFileAlloc(self.io, gpa, self.meta_path, meta_size)) |mbuf| {
            defer gpa.free(mbuf);
            if (mbuf.len == meta_size and std.mem.eql(u8, mbuf[0..4], meta_magic)) {
                const expect = std.mem.readInt(u32, mbuf[16..20], .little);
                if (expect == crc32(mbuf[0..16])) {
                    loaded.hard_state.term = std.mem.readInt(u64, mbuf[4..12], .little);
                    const vf = std.mem.readInt(u32, mbuf[12..16], .little);
                    loaded.hard_state.voted_for = if (vf == 0) null else vf;
                } else {
                    log.warn("加载 Raft meta 失败：{s} CRC 校验不通过（按首次启动处理）", .{self.meta_path});
                }
            }
        } else |e| switch (e) {
            error.FileNotFound => {},
            else => {
                log.err("加载 Raft meta 失败：读 {s} 出错：{s}", .{ self.meta_path, @errorName(e) });
                return e;
            },
        }

        // 2) WAL
        if (self.host) |h| {
            loaded.entries = try h.replayWalFile(gpa, self.gid);
        } else {
            loaded.entries = try self.replayWalFile(gpa, null);
        }
        return loaded;
    }

    /// 读本对象的 WAL 文件并重放；`filter_gid` 非空 = 共享 WAL（只取该组记录，记录里带 gid）
    fn replayWalFile(self: *FileStore, gpa: std.mem.Allocator, filter_gid: ?u32) ![]Entry {
        const raw = zzig.fsio.readFileAlloc(self.io, gpa, self.wal_path, 1 << 30) catch |e| switch (e) {
            error.FileNotFound => return &.{},
            else => {
                log.err("加载 WAL 失败：读 {s} 出错：{s}", .{ self.wal_path, @errorName(e) });
                return e;
            },
        };
        defer gpa.free(raw);
        if (raw.len == 0) return &.{};

        var entries: std.ArrayList(Entry) = .empty;
        errdefer {
            for (entries.items) |*e| e.deinit(gpa);
            entries.deinit(gpa);
        }

        var pos: usize = 0;
        while (pos + 8 <= raw.len) {
            const len = std.mem.readInt(u32, raw[pos..][0..4], .little);
            const crc = std.mem.readInt(u32, raw[pos + 4 ..][0..4], .little);
            if (pos + 8 + len > raw.len) {
                log.warn("重放 WAL 停止：{s} offset={d} 记录声明 {d} 字节但文件仅剩 {d} 字节（撕裂写）", .{ self.wal_path, pos, len, raw.len - pos - 8 });
                break; // 撕裂尾
            }
            const payload = raw[pos + 8 .. pos + 8 + len];
            if (recordHash(payload) != crc) {
                log.warn("重放 WAL 停止：{s} offset={d} 记录 {d} 字节 CRC 校验失败（损坏或撕裂写）", .{ self.wal_path, pos, len });
                break; // 损坏，停止
            }
            pos += 8 + len;
            if (payload.len == 0) continue;

            const op = payload[0];
            var cur: usize = 1;
            var gid: u32 = 0;
            if (filter_gid != null) {
                if (cur + 4 > payload.len) break;
                gid = std.mem.readInt(u32, payload[cur..][0..4], .little);
                cur += 4;
            }
            const mine = filter_gid == null or filter_gid.? == gid;

            if (op == wal_op_append) {
                if (cur + 4 > payload.len) break;
                const count = std.mem.readInt(u32, payload[cur..][0..4], .little);
                cur += 4;
                var i: u32 = 0;
                while (i < count) : (i += 1) {
                    if (cur + 21 > payload.len) break;
                    const idx = std.mem.readInt(u64, payload[cur..][0..8], .little);
                    const term = std.mem.readInt(u64, payload[cur + 8 ..][0..8], .little);
                    const kind_raw = payload[cur + 16];
                    const kind = std.enums.fromInt(EntryKind, kind_raw) orelse return error.CorruptWal;
                    const dlen = std.mem.readInt(u32, payload[cur + 17 ..][0..4], .little);
                    cur += 21;
                    if (cur + dlen > payload.len) break;
                    if (mine) {
                        const d = try gpa.dupe(u8, payload[cur .. cur + dlen]);
                        try entries.append(gpa, .{ .index = idx, .term = term, .kind = kind, .data = d });
                    }
                    cur += dlen;
                }
            } else if (op == wal_op_truncate) {
                if (cur + 8 > payload.len) break;
                const from = std.mem.readInt(u64, payload[cur..][0..8], .little);
                if (mine) {
                    while (entries.items.len > 0) {
                        const last = entries.items[entries.items.len - 1];
                        if (last.index < from) break;
                        var e = entries.pop().?;
                        e.deinit(gpa);
                    }
                }
            } else if (op == wal_op_drop_prefix) {
                if (cur + 8 > payload.len) break;
                const upto = std.mem.readInt(u64, payload[cur..][0..8], .little);
                if (mine) {
                    var k: usize = 0;
                    while (k < entries.items.len and entries.items[k].index <= upto) : (k += 1) {
                        entries.items[k].deinit(gpa);
                    }
                    if (k > 0) {
                        const remain = entries.items.len - k;
                        std.mem.copyForwards(Entry, entries.items[0..remain], entries.items[k..]);
                        entries.shrinkRetainingCapacity(remain);
                    }
                }
            }
        }

        return entries.toOwnedSlice(gpa);
    }
};

fn appendU32(list: *std.ArrayList(u8), gpa: std.mem.Allocator, v: u32) !void {
    var buf: [4]u8 = undefined;
    std.mem.writeInt(u32, &buf, v, .little);
    try list.appendSlice(gpa, &buf);
}

fn appendU64(list: *std.ArrayList(u8), gpa: std.mem.Allocator, v: u64) !void {
    var buf: [8]u8 = undefined;
    std.mem.writeInt(u64, &buf, v, .little);
    try list.appendSlice(gpa, &buf);
}

// ------------------------- 统一句柄 -------------------------

pub const Store = union(enum) {
    memory: *MemoryStore,
    file: *FileStore,

    pub fn saveHardState(self: Store, hs: HardState) !void {
        switch (self) {
            .memory => |m| try m.saveHardState(hs),
            .file => |f| try f.saveHardState(hs),
        }
    }

    pub fn appendEntries(self: Store, entries: []const Entry) !void {
        switch (self) {
            .memory => |m| try m.appendEntries(entries),
            .file => |f| try f.appendEntries(entries),
        }
    }

    pub fn appendEntriesNoSync(self: Store, entries: []const Entry) !void {
        switch (self) {
            .memory => |m| try m.appendEntriesNoSync(entries),
            .file => |f| try f.appendEntriesNoSync(entries),
        }
    }

    /// 第35轮：把 pending 记录写进文件（不 fsync）—— 释放日志条目前必须先调，否则免拷贝引用会悬空
    pub fn flushPending(self: Store) !void {
        switch (self) {
            .memory => {},
            .file => |fs| try fs.flushPending(),
        }
    }

    pub fn syncWal(self: Store) !void {
        switch (self) {
            .memory => |m| try m.syncWal(),
            .file => |f| try f.syncWal(),
        }
    }

    pub fn truncateFrom(self: Store, from: Index) !void {
        switch (self) {
            .memory => |m| try m.truncateFrom(from),
            .file => |f| try f.truncateFrom(from),
        }
    }

    /// `upto` = 已被快照覆盖到哪（共享 WAL 写「丢弃 ≤ upto」墓碑；组内 WAL 重写文件，只用 entries）
    pub fn compactWal(self: Store, upto: Index, entries: []const Entry) !void {
        switch (self) {
            .memory => |s| try s.compactWal(entries),
            .file => |s| try s.compactWal(upto, entries),
        }
    }

    pub fn load(self: Store, gpa: std.mem.Allocator) !Loaded {
        switch (self) {
            .memory => |m| return m.load(gpa),
            .file => |f| return f.load(gpa),
        }
    }
};

// ------------------------- 测试 -------------------------

test "内存存储：加载与重启一致性" {
    const gpa = std.testing.allocator;
    const ms = try MemoryStore.init(gpa);
    defer ms.deinit();
    const store: Store = .{ .memory = ms };

    try store.saveHardState(.{ .term = 5, .voted_for = 2 });
    const e1 = Entry{ .index = 1, .term = 5, .data = try gpa.dupe(u8, "a") };
    const e2 = Entry{ .index = 2, .term = 5 };
    try store.appendEntries(&.{ e1, e2 });
    var owned = [_]Entry{ e1, e2 };
    for (&owned) |*e| e.deinit(gpa);

    var loaded = try store.load(gpa);
    defer loaded.deinit();
    try std.testing.expectEqual(@as(Term, 5), loaded.hard_state.term);
    try std.testing.expectEqual(@as(?NodeId, 2), loaded.hard_state.voted_for);
    try std.testing.expectEqual(@as(usize, 2), loaded.entries.len);
    try std.testing.expectEqualStrings("a", loaded.entries[0].data);

    // 截断
    try store.truncateFrom(2);
    var loaded2 = try store.load(gpa);
    defer loaded2.deinit();
    try std.testing.expectEqual(@as(usize, 1), loaded2.entries.len);
}

test "文件存储：写入后重开文件恢复（含截断）" {
    const gpa = std.testing.allocator;
    var threaded = std.Io.Threaded.init(gpa, .{});
    defer threaded.deinit();
    const io = threaded.io();

    const dir = "zig-test-tmp/sxengine-filestore-test";
    defer {
        std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    }
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    {
        const fs = try FileStore.open(gpa, io, dir);
        defer fs.close();
        const store: Store = .{ .file = fs };
        try store.saveHardState(.{ .term = 7, .voted_for = 3 });
        const e1 = Entry{ .index = 1, .term = 7, .kind = .command, .data = try gpa.dupe(u8, "row-1") };
        const e2 = Entry{ .index = 2, .term = 7, .kind = .noop };
        try store.appendEntries(&.{ e1, e2 });
        var owned = [_]Entry{ e1, e2 };
        for (&owned) |*e| e.deinit(gpa);
        try store.truncateFrom(2);
        const e3 = Entry{ .index = 2, .term = 8, .kind = .command, .data = try gpa.dupe(u8, "row-2") };
        try store.appendEntries(&.{e3});
        var o3 = [_]Entry{e3};
        for (&o3) |*e| e.deinit(gpa);
    }

    // 重新打开（模拟重启）
    {
        const fs = try FileStore.open(gpa, io, dir);
        defer fs.close();
        const store: Store = .{ .file = fs };
        var loaded = try store.load(gpa);
        defer loaded.deinit();
        try std.testing.expectEqual(@as(Term, 7), loaded.hard_state.term);
        try std.testing.expectEqual(@as(?NodeId, 3), loaded.hard_state.voted_for);
        try std.testing.expectEqual(@as(usize, 2), loaded.entries.len);
        try std.testing.expectEqualStrings("row-1", loaded.entries[0].data);
        try std.testing.expectEqual(@as(Term, 8), loaded.entries[1].term);
        try std.testing.expectEqualStrings("row-2", loaded.entries[1].data);
    }
}

test "快照与 WAL 截断：存快照 → 重写 WAL 只留剩余条目 → 重开恢复" {
    const gpa = std.testing.allocator;
    var threaded = std.Io.Threaded.init(gpa, .{});
    defer threaded.deinit();
    const io = threaded.io();

    const dir = "zig-test-tmp/sxengine-snapshot-test";
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    var fs = try FileStore.open(gpa, io, dir);

    // 写 3 条日志（带载荷）
    var i: usize = 0;
    while (i < 3) : (i += 1) {
        const data = try gpa.alloc(u8, 32);
        @memset(data, @intCast(i));
        const e = Entry{ .index = @intCast(i + 1), .term = 1, .data = data };
        defer {
            var ee = e;
            ee.deinit(gpa);
        }
        try fs.appendEntries(&.{e});
    }

    // 写快照（覆盖到 index=2），并把 WAL 截断为只留 index=3
    try fs.saveSnapshot(2, 1, "hello-snapshot");
    {
        const data = try gpa.dupe(u8, "third");
        const e = Entry{ .index = 3, .term = 1, .data = data };
        defer {
            var ee = e;
            ee.deinit(gpa);
        }
        try fs.compactWal(2, &.{e});
    }

    // 读快照
    var snap = (try fs.loadSnapshot(gpa)).?;
    defer snap.deinit();
    try std.testing.expectEqual(@as(Index, 2), snap.index);
    try std.testing.expectEqual(@as(Term, 1), snap.term);
    try std.testing.expectEqualStrings("hello-snapshot", snap.payload);

    // 重开后只能读到 index=3 一条（前面的已被快照覆盖）
    fs.close();
    var fs2 = try FileStore.open(gpa, io, dir);
    defer fs2.close();
    var loaded = try fs2.load(gpa);
    defer loaded.deinit();
    try std.testing.expectEqual(@as(usize, 1), loaded.entries.len);
    try std.testing.expectEqual(@as(Index, 3), loaded.entries[0].index);
    try std.testing.expectEqualStrings("third", loaded.entries[0].data);
}

test "WAL 异步写（时间窗）：appendEntriesNoSync 只攒 pending，syncWal 才落文件" {
    const gpa = std.testing.allocator;
    var threaded = std.Io.Threaded.init(gpa, .{});
    defer threaded.deinit();
    const io = threaded.io();

    const dir = "zig-test-tmp/sxengine-wal-async-test";
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    {
        const fs = try FileStore.open(gpa, io, dir);
        defer fs.close();
        const e1 = Entry{ .index = 1, .term = 1, .kind = .command, .data = try gpa.dupe(u8, "async-1") };
        defer {
            var t = e1;
            t.deinit(gpa);
        }
        try fs.appendEntriesNoSync(&.{e1});
        // 还没写进文件：只在 pending 里攒着（调用线程不再等 800KB 的 write）
        try std.testing.expectEqual(@as(u64, 0), fs.wal_offset);
        try std.testing.expect(fs.pc_refs.items.len > 0);
        try std.testing.expect(fs.wal_dirty.load(.acquire));
        // flushPending 才把 pending 写进文件
        try fs.flushPending();
        try std.testing.expectEqual(@as(usize, 0), fs.pc_refs.items.len);
        try std.testing.expect(fs.wal_offset > 0);
        // 再攒一条 + syncWal（写 pending + fsync）
        const e2 = Entry{ .index = 2, .term = 1, .kind = .command, .data = try gpa.dupe(u8, "async-2") };
        defer {
            var t = e2;
            t.deinit(gpa);
        }
        try fs.appendEntriesNoSync(&.{e2});
        try fs.syncWal();
        try std.testing.expect(!fs.wal_dirty.load(.acquire));
    }

    // 重开文件：两条都在
    {
        const fs2 = try FileStore.open(gpa, io, dir);
        defer fs2.close();
        var loaded = try fs2.load(gpa);
        defer loaded.deinit();
        try std.testing.expectEqual(@as(usize, 2), loaded.entries.len);
        try std.testing.expectEqualStrings("async-1", loaded.entries[0].data);
        try std.testing.expectEqualStrings("async-2", loaded.entries[1].data);
    }
}

test "共享 WAL（节点级）：多组写同一文件，一次 fsync 覆盖全部，重开按 gid 各自恢复" {
    const gpa = std.testing.allocator;
    var threaded = std.Io.Threaded.init(gpa, .{});
    defer threaded.deinit();
    const io = threaded.io();

    const dir = "zig-test-tmp/sxengine-sharedwal-test";
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};

    const nw_dir = dir ++ "/nodewal";
    const d1 = dir ++ "/group-1";
    const d2 = dir ++ "/group-2";

    {
        const host = try FileStore.openHost(gpa, io, nw_dir, "node.wal");
        defer host.close();
        const s1 = try FileStore.openShared(gpa, io, d1, host, 1);
        defer s1.close();
        const s2 = try FileStore.openShared(gpa, io, d2, host, 2);
        defer s2.close();

        // ★ pending 是免拷贝引用（直接指着条目的 data）→ 落盘前不能释放这些 data
        const data_g1a = try gpa.dupe(u8, "g1-a");
        defer gpa.free(data_g1a);
        const e1 = Entry{ .index = 1, .term = 1, .kind = .command, .data = data_g1a };
        try s1.appendEntriesNoSync(&.{e1});

        const data_g2a = try gpa.dupe(u8, "g2-a");
        defer gpa.free(data_g2a);
        const e2 = Entry{ .index = 1, .term = 1, .kind = .command, .data = data_g2a };
        try s2.appendEntriesNoSync(&.{e2});

        // 一次 fsync 覆盖两个组
        try host.syncWal();
        try std.testing.expect(host.isFullySynced());

        // 组 1 再追加一条（不 fsync）；组 2 截断到 index 1 后换成别的载荷
        const data_g1b = try gpa.dupe(u8, "g1-b");
        defer gpa.free(data_g1b);
        const e3 = Entry{ .index = 2, .term = 1, .kind = .command, .data = data_g1b };
        try s1.appendEntriesNoSync(&.{e3});
        try s2.truncateFrom(1);
        const data_g2b = try gpa.dupe(u8, "g2-b");
        defer gpa.free(data_g2b);
        const e4 = Entry{ .index = 1, .term = 2, .kind = .command, .data = data_g2b };
        try s2.appendEntries(&.{e4});

        // 组 1 快照后截断：共享 WAL 写一条「丢弃 ≤ 1」的墓碑（不重写整文件）
        try s1.compactWal(1, &.{});
    }

    // 重开：组 1 只剩 index 2（index 1 被墓碑丢掉）；组 2 只剩 index 1 term=2
    {
        const host = try FileStore.openHost(gpa, io, nw_dir, "node.wal");
        defer host.close();
        const s1 = try FileStore.openShared(gpa, io, d1, host, 1);
        defer s1.close();
        const s2 = try FileStore.openShared(gpa, io, d2, host, 2);
        defer s2.close();

        var l1 = try s1.load(gpa);
        defer l1.deinit();
        try std.testing.expectEqual(@as(usize, 1), l1.entries.len);
        try std.testing.expectEqual(@as(Index, 2), l1.entries[0].index);
        try std.testing.expectEqualStrings("g1-b", l1.entries[0].data);

        var l2 = try s2.load(gpa);
        defer l2.deinit();
        try std.testing.expectEqual(@as(usize, 1), l2.entries.len);
        try std.testing.expectEqual(@as(Term, 2), l2.entries[0].term);
        try std.testing.expectEqualStrings("g2-b", l2.entries[0].data);
    }
}
