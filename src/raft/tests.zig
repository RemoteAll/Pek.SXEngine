//! Raft 内存集群模拟测试（确定性、无网络）。
//!
//! 用内存消息队列模拟网络：可以任意丢包、乱序、分区、宕机、重启；
//! 校验选举唯一性、日志复制、提交推进、冲突截断与安全不变量。

const std = @import("std");
const types = @import("types.zig");
const storage = @import("storage.zig");
const raft_mod = @import("raft.zig");

const NodeId = types.NodeId;
const Message = types.Message;
const Raft = raft_mod.Raft;

const ApplyCtx = struct {
    gpa: std.mem.Allocator,
    list: *std.ArrayList([]u8),

    fn cb(ctx: *ApplyCtx, e: *const types.Entry) anyerror!void {
        if (e.kind == .command) {
            try ctx.list.append(ctx.gpa, try ctx.gpa.dupe(u8, e.data));
        }
    }
};

const Delivery = struct {
    to: NodeId,
    msg: Message,
};

const World = struct {
    gpa: std.mem.Allocator,
    ids: []NodeId,
    nodes: []?*Raft,
    stores: []?*storage.MemoryStore,
    applied: []std.ArrayList([]u8),
    queue: std.ArrayList(Delivery) = .empty,
    now_ms: u64 = 0,
    offline: []bool,
    isolated: []bool,

    fn init(gpa: std.mem.Allocator, ids: []const NodeId, now_ms: u64) !*World {
        const w = try gpa.create(World);
        errdefer gpa.destroy(w);

        const ids_copy = try gpa.dupe(NodeId, ids);
        errdefer gpa.free(ids_copy);
        const nodes = try gpa.alloc(?*Raft, ids.len);
        errdefer gpa.free(nodes);
        @memset(nodes, null);
        const stores = try gpa.alloc(?*storage.MemoryStore, ids.len);
        errdefer gpa.free(stores);
        @memset(stores, null);
        const applied = try gpa.alloc(std.ArrayList([]u8), ids.len);
        errdefer gpa.free(applied);
        for (applied) |*a| a.* = .empty;
        const offline = try gpa.alloc(bool, ids.len);
        errdefer gpa.free(offline);
        @memset(offline, false);
        const isolated = try gpa.alloc(bool, ids.len);
        errdefer gpa.free(isolated);
        @memset(isolated, false);

        w.* = .{
            .gpa = gpa,
            .ids = ids_copy,
            .nodes = nodes,
            .stores = stores,
            .applied = applied,
            .now_ms = now_ms,
            .offline = offline,
            .isolated = isolated,
        };

        for (ids, 0..) |id, i| {
            try w.spawn(i, id);
        }
        return w;
    }

    fn spawn(self: *World, idx: usize, id: NodeId) !void {
        const ms = try storage.MemoryStore.init(self.gpa);
        self.stores[idx] = ms;
        const store: storage.Store = .{ .memory = ms };
        self.nodes[idx] = try Raft.init(self.gpa, .{ .id = id, .peers = self.ids }, store, self.now_ms);
    }

    fn deinit(self: *World) void {
        for (self.nodes) |maybe_n| {
            if (maybe_n) |n| n.deinit();
        }
        for (self.stores) |maybe_s| {
            if (maybe_s) |s| s.deinit();
        }
        for (self.applied) |*a| {
            for (a.items) |item| self.gpa.free(item);
            a.deinit(self.gpa);
        }
        for (self.queue.items) |*d| {
            var m = d.msg;
            m.deinit(self.gpa);
        }
        self.queue.deinit(self.gpa);
        self.gpa.free(self.ids);
        self.gpa.free(self.nodes);
        self.gpa.free(self.stores);
        self.gpa.free(self.applied);
        self.gpa.free(self.offline);
        self.gpa.free(self.isolated);
        self.gpa.destroy(self);
    }

    fn idxOf(self: *const World, id: NodeId) ?usize {
        for (self.ids, 0..) |x, i| {
            if (x == id) return i;
        }
        return null;
    }

    fn collectOutbox(self: *World, idx: usize) !void {
        const n = self.nodes[idx].?;
        var out = n.takeOutbox();
        defer out.deinit(self.gpa);
        if (out.items.len == 0) return;
        // 消息负载所有权搬进投递队列，容器内存由上面的 defer 释放
        for (out.items) |m| {
            try self.queue.append(self.gpa, .{ .to = m.to, .msg = m });
        }
    }

    /// 投递队列里的一条消息（考虑分区 / 宕机）
    fn deliverOne(self: *World, pick: usize) !bool {
        const d = self.queue.orderedRemove(pick);
        var m = d.msg;
        defer m.deinit(self.gpa);

        const to_idx = self.idxOf(d.to) orelse return false;
        const from_idx = self.idxOf(m.from) orelse return false;
        if (self.nodes[to_idx] == null) return false;
        if (self.offline[to_idx] or self.isolated[to_idx]) return false;
        if (self.offline[from_idx] or self.isolated[from_idx]) return false;

        try self.nodes[to_idx].?.step(m, self.now_ms);
        try self.collectOutbox(to_idx);
        return true;
    }

    fn pump(self: *World) !void {
        var guard: usize = 0;
        while (self.queue.items.len > 0) {
            guard += 1;
            if (guard > 200_000) return error.PumpLoop;
            _ = try self.deliverOne(0);
        }
    }

    /// 随机乱序投递（检验乱序/重复网络下的安全性）
    fn pumpRandom(self: *World, rng: std.Random) !void {
        var guard: usize = 0;
        while (self.queue.items.len > 0) {
            guard += 1;
            if (guard > 200_000) return error.PumpLoop;
            const pick = rng.uintLessThan(usize, self.queue.items.len);
            _ = try self.deliverOne(pick);
        }
    }

    fn applyAll(self: *World) !void {
        for (self.nodes, 0..) |maybe_n, i| {
            const n = maybe_n orelse continue;
            var ctx = ApplyCtx{ .gpa = self.gpa, .list = &self.applied[i] };
            try n.applyPending(&ctx, ApplyCtx.cb);
        }
    }

    /// 推进时间：给所有存活节点 tick → 收集消息 → 投递 → 应用已提交
    fn step(self: *World, dt_ms: u64) !void {
        self.now_ms += dt_ms;
        for (self.nodes, 0..) |maybe_n, i| {
            const n = maybe_n orelse continue;
            if (self.offline[i] or self.isolated[i]) continue;
            try n.tick(self.now_ms);
            try self.collectOutbox(i);
        }
        try self.pump();
        try self.applyAll();
    }

    fn leaderIdx(self: *const World) ?usize {
        for (self.nodes, 0..) |maybe_n, i| {
            const n = maybe_n orelse continue;
            if (self.offline[i] or self.isolated[i]) continue;
            if (n.role == .leader) return i;
        }
        return null;
    }

    fn leaderId(self: *const World) ?NodeId {
        const i = self.leaderIdx() orelse return null;
        return self.ids[i];
    }

    fn countLeaders(self: *const World) usize {
        var c: usize = 0;
        for (self.nodes, 0..) |maybe_n, i| {
            const n = maybe_n orelse continue;
            if (self.offline[i] or self.isolated[i]) continue;
            if (n.role == .leader) c += 1;
        }
        return c;
    }

    /// 一直推进直到出现 leader
    fn electLeader(self: *World, max_steps: usize) !usize {
        var k: usize = 0;
        while (k < max_steps) : (k += 1) {
            if (self.leaderIdx()) |i| return i;
            try self.step(50);
        }
        return error.NoLeader;
    }

    /// 重启节点：销毁内存态 → 从同一个 store 恢复（状态机内存态清空，靠重放已提交日志重建）
    fn restart(self: *World, idx: usize) !void {
        if (self.nodes[idx] != null) {
            self.nodes[idx].?.deinit();
            self.nodes[idx] = null;
        }
        for (self.applied[idx].items) |item| self.gpa.free(item);
        self.applied[idx].clearRetainingCapacity();

        const id = self.ids[idx];
        const store: storage.Store = .{ .memory = self.stores[idx].? };
        self.nodes[idx] = try Raft.init(self.gpa, .{ .id = id, .peers = self.ids }, store, self.now_ms);
    }
};

fn expectAppliedEqual(w: *const World, expected: []const []const u8) !void {
    for (w.applied, 0..) |list, i| {
        try std.testing.expectEqual(expected.len, list.items.len);
        for (expected, 0..) |want, k| {
            try std.testing.expectEqualStrings(want, list.items[k]);
        }
        _ = i;
    }
}

test "单节点：超时直选为 leader，propose 立即提交并应用" {
    const gpa = std.testing.allocator;
    const ids = [_]NodeId{1};
    const w = try World.init(gpa, &ids, 0);
    defer w.deinit();

    _ = try w.electLeader(20);
    try std.testing.expectEqual(@as(?NodeId, 1), w.leaderId());

    const n = w.nodes[0].?;
    _ = try n.propose("a");
    try w.collectOutbox(0);
    try w.pump();
    try w.applyAll();

    try std.testing.expectEqual(@as(usize, 1), w.applied[0].items.len);
    try std.testing.expectEqualStrings("a", w.applied[0].items[0]);
    try std.testing.expect(n.commit_index >= 1);
}

test "三节点：唯一 leader，日志复制并提交到全部节点" {
    const gpa = std.testing.allocator;
    const ids = [_]NodeId{ 1, 2, 3 };
    const w = try World.init(gpa, &ids, 0);
    defer w.deinit();

    const li = try w.electLeader(40);
    try std.testing.expectEqual(@as(usize, 1), w.countLeaders());
    const leader = w.nodes[li].?;

    _ = try leader.propose("r1");
    _ = try leader.propose("r2");
    _ = try leader.propose("r3");
    try w.collectOutbox(li);
    try w.pump();
    try w.applyAll();

    // 心跳一轮，让所有 follower 的 commit_index 跟上并应用
    try w.step(100);
    try w.pump();
    try w.applyAll();

    try expectAppliedEqual(w, &.{ "r1", "r2", "r3" });
}

test "日志冲突：被隔离 leader 的未提交日志在恢复后被截断" {
    const gpa = std.testing.allocator;
    const ids = [_]NodeId{ 1, 2, 3 };
    const w = try World.init(gpa, &ids, 0);
    defer w.deinit();

    const old_li = try w.electLeader(40);
    const old_leader = w.nodes[old_li].?;

    // 隔离旧 leader
    w.isolated[old_li] = true;

    // 旧 leader 自说自话写一条（没有多数派 → 不能提交）
    _ = try old_leader.propose("stale");
    try w.collectOutbox(old_li);
    try w.pump(); // 被隔离，消息全部丢弃
    try w.applyAll();
    try std.testing.expect(old_leader.role == .leader);
    try std.testing.expectEqual(@as(usize, 0), w.applied[old_li].items.len);

    // 其余两个节点选出新 leader 并提交
    const new_li = try w.electLeader(40);
    try std.testing.expect(new_li != old_li);
    const new_leader = w.nodes[new_li].?;
    _ = try new_leader.propose("fresh");
    try w.collectOutbox(new_li);
    try w.pump();
    try w.applyAll();
    try w.step(100); // 让剩下的 follower 也提交
    try w.pump();
    try w.applyAll();

    // 恢复网络：旧 leader 被踢下台，stale 日志被截断
    w.isolated[old_li] = false;
    try w.step(100);
    try w.pump();
    try w.applyAll();

    try std.testing.expect(old_leader.role != .leader);
    try std.testing.expectEqual(@as(?NodeId, w.ids[new_li]), old_leader.leader_id);

    // 新 leader 再提交一条，旧 leader 追平
    _ = try new_leader.propose("after-heal");
    try w.collectOutbox(new_li);
    try w.pump();
    try w.step(100);
    try w.pump();
    try w.applyAll();

    try expectAppliedEqual(w, &.{ "fresh", "after-heal" });
}

test "leader 宕机：剩余多数派重新选主并继续提交" {
    const gpa = std.testing.allocator;
    const ids = [_]NodeId{ 1, 2, 3 };
    const w = try World.init(gpa, &ids, 0);
    defer w.deinit();

    const li = try w.electLeader(40);
    _ = try w.nodes[li].?.propose("before");
    try w.collectOutbox(li);
    try w.pump();
    try w.step(100);
    try w.applyAll();

    // 宕机
    w.offline[li] = true;

    const new_li = try w.electLeader(60);
    try std.testing.expect(new_li != li);
    try std.testing.expectEqual(@as(usize, 1), w.countLeaders());

    _ = try w.nodes[new_li].?.propose("after");
    try w.collectOutbox(new_li);
    try w.pump();
    try w.step(100);
    try w.applyAll();

    // 存活的两个节点：before + after
    try std.testing.expectEqual(@as(usize, 2), w.applied[new_li].items.len);
    try std.testing.expectEqualStrings("before", w.applied[new_li].items[0]);
    try std.testing.expectEqualStrings("after", w.applied[new_li].items[1]);

    // 重启旧 leader：重新加载并追平
    w.offline[li] = false;
    try w.restart(li);
    try w.step(100);
    try w.pump();
    try w.step(100);
    try w.pump();
    try w.applyAll();
    try std.testing.expectEqual(@as(usize, 2), w.applied[li].items.len);
    try std.testing.expectEqualStrings("after", w.applied[li].items[1]);
}

test "窗口打满仍发空心跳：follower 不会因 leader 静默而换主" {
    const gpa = std.testing.allocator;
    const ids = [_]NodeId{ 1, 2, 3 };
    const w = try World.init(gpa, &ids, 0);
    defer w.deinit();

    const li = try w.electLeader(40);
    const leader = w.nodes[li].?;
    try std.testing.expectEqual(raft_mod.Role.leader, leader.role);

    // 只搬走消息、不投递（对端回包迟到的窗口期）：连提 5 条把每个对端的在飞窗口打满
    // （propose 内部就 broadcastAppend，同一毫秒内 inflight 直接涨到 max_inflight=4）
    var t = w.now_ms;
    var k: usize = 0;
    while (k < 5) : (k += 1) _ = try leader.propose("x");
    try w.collectOutbox(li);

    // 心跳时间到：窗口已满，仍必须发出空心跳（否则 follower 静默超选举超时 → 换主）
    t += 80;
    try leader.tick(t);
    var out = leader.takeOutbox();
    defer out.deinit(gpa);
    var hb: usize = 0;
    for (out.items) |m| {
        if (m.payload == .append_entries and m.payload.append_entries.entries.len == 0) hb += 1;
    }
    try std.testing.expect(hb >= 1);
}

test "无多数派：不能选出 leader，也不能提交" {
    const gpa = std.testing.allocator;
    const ids = [_]NodeId{ 1, 2, 3, 4, 5 };
    const w = try World.init(gpa, &ids, 0);
    defer w.deinit();

    const li = try w.electLeader(40);
    _ = try w.nodes[li].?.propose("committed");
    try w.collectOutbox(li);
    try w.pump();
    try w.step(100);
    try w.applyAll();

    // 只剩 2 个存活节点（不够 5 节点集群的 3 票），且存活的不能是原 leader
    var keep: usize = 0;
    for (0..5) |i| {
        w.offline[i] = true;
    }
    for (0..5) |i| {
        if (i != li and keep < 2) {
            w.offline[i] = false;
            keep += 1;
        }
    }
    var k: usize = 0;
    while (k < 30) : (k += 1) {
        try w.step(100);
        try std.testing.expectEqual(@as(?usize, null), w.leaderIdx());
        try std.testing.expectEqual(@as(usize, 0), w.countLeaders());
    }
}

test "重启恢复：硬状态（term/voted_for）与日志从存储恢复" {
    const gpa = std.testing.allocator;
    const ids = [_]NodeId{ 1, 2, 3 };
    const w = try World.init(gpa, &ids, 0);
    defer w.deinit();

    const li = try w.electLeader(40);
    _ = try w.nodes[li].?.propose("x");
    try w.collectOutbox(li);
    try w.pump();
    try w.step(100);
    try w.applyAll();

    // 挑一个 follower，检查它的存储与内存一致
    var follower_idx: usize = 0;
    for (0..3) |i| {
        if (i != li) {
            follower_idx = i;
            break;
        }
    }
    const f = w.nodes[follower_idx].?;
    const term_before = f.term;
    const last_index_before = f.lastIndex();
    const store_before = w.stores[follower_idx].?;
    try std.testing.expectEqual(term_before, store_before.hard_state.term);
    try std.testing.expect(store_before.entries.items.len >= 1);

    // 重启（复用同一个 MemoryStore）；f 指向已释放内存，不能再用
    try w.restart(follower_idx);
    const f2 = w.nodes[follower_idx].?;
    try std.testing.expectEqual(term_before, f2.term);
    try std.testing.expectEqual(last_index_before, f2.lastIndex());
}

test "随机乱序投递：所有节点已提交前缀一致" {
    const gpa = std.testing.allocator;
    const ids = [_]NodeId{ 1, 2, 3 };
    const w = try World.init(gpa, &ids, 0);
    defer w.deinit();

    var rng = std.Random.Xoshiro256.init(42);
    const r = rng.random();

    // 先正常选出 leader
    _ = try w.electLeader(40);

    // 之后每一轮：提议一条，然后随机乱序投递
    var round: usize = 0;
    while (round < 20) : (round += 1) {
        if (w.leaderIdx()) |li| {
            var buf: [32]u8 = undefined;
            const data = try std.fmt.bufPrint(&buf, "cmd-{d}", .{round});
            _ = w.nodes[li].?.propose(data) catch {};
            try w.collectOutbox(li);
        }
        try w.pumpRandom(r);
        try w.applyAll();
        w.now_ms += 60;
        for (w.nodes, 0..) |maybe_n, i| {
            const n = maybe_n orelse continue;
            try n.tick(w.now_ms);
            try w.collectOutbox(i);
        }
        try w.pumpRandom(r);
        try w.applyAll();
    }

    // 收尾：多走几轮让所有节点追平
    var k: usize = 0;
    while (k < 10) : (k += 1) {
        try w.step(100);
    }
    try w.pumpRandom(r);
    try w.applyAll();

    // 安全不变量：任意两个节点已应用序列，短的是长的前缀
    for (w.applied, 0..) |a, i| {
        for (w.applied[i + 1 ..]) |b| {
            const n = @min(a.items.len, b.items.len);
            for (0..n) |k2| {
                try std.testing.expectEqualStrings(a.items[k2], b.items[k2]);
            }
        }
    }
    // 并且确实提交了东西
    try std.testing.expect(w.applied[0].items.len > 0);
}

test "单节点：选主后 noop 立即提交（不依赖后续写入）" {
    const gpa = std.testing.allocator;
    const ids = [_]NodeId{1};
    const w = try World.init(gpa, &ids, 0);
    defer w.deinit();

    _ = try w.electLeader(20);
    const n = w.nodes[0].?;
    // 单节点组 majority=1：noop 一落盘就该提交。否则重启后只要没有新写入，
    // commit_index 永远停在快照点（实测：单节点重启后元数据组 commit=0 → 全空）
    try std.testing.expectEqual(@as(types.Index, 1), n.commit_index);
    try w.applyAll();
    try std.testing.expectEqual(@as(types.Index, 1), n.last_applied);
}

test "日志载荷回收：快照未覆盖的条目不得回收（否则 compactWal 会写出空命令）" {
    const gpa = std.testing.allocator;
    const ids = [_]NodeId{1};
    const w = try World.init(gpa, &ids, 0);
    defer w.deinit();

    _ = try w.electLeader(20);
    const n = w.nodes[0].?;
    _ = try n.propose("a");
    _ = try n.propose("b");
    try w.collectOutbox(0);
    try w.pump();
    try w.applyAll();

    // 还没做快照（snapshot_index=0）：条目 2/3 的载荷必须留着，
    // 否则随后 compactWal 重写 WAL 时会落下空命令 → 重启丢数据
    try std.testing.expectEqual(@as(types.Index, 0), n.log.snapshot_index);
    const e2 = n.log.at(2) orelse return error.MissingEntry2;
    const e3 = n.log.at(3) orelse return error.MissingEntry3;
    try std.testing.expectEqualStrings("a", e2.data);
    try std.testing.expectEqualStrings("b", e3.data);

    // 做过快照（到 index 2）之后：index 2 以内可以被裁掉，但 3 的载荷仍要保留
    try n.compactLogTo(2);
    try std.testing.expectEqual(@as(types.Index, 2), n.log.snapshot_index);
    const e3b = n.log.at(3) orelse return error.MissingEntry3b;
    try std.testing.expectEqualStrings("b", e3b.data);
}

test "延迟 fsync：follower 的 step 不得提前抬 durable_index（markDurable 后才算落盘）" {
    const gpa = std.testing.allocator;
    const ids = [_]NodeId{ 1, 2, 3 };
    const w = try World.init(gpa, &ids, 0);
    defer w.deinit();

    const li = try w.electLeader(40);
    const leader = w.nodes[li].?;
    const idx = try leader.propose("r1");
    try w.collectOutbox(li);

    // 找一条「带数据 AppendEntries」发给 follower 的消息
    var picked: ?usize = null;
    for (w.queue.items, 0..) |d, i| {
        if (d.to == w.ids[li]) continue;
        switch (d.msg.payload) {
            .append_entries => |ae| if (ae.entries.len > 0) {
                picked = i;
                break;
            },
            else => {},
        }
    }
    const pi = picked orelse return error.NoDataAppendFound;
    const to_idx = w.idxOf(w.queue.items[pi].to).?;
    const follower = w.nodes[to_idx].?;
    const durable_before = follower.durable_index;

    // 延迟模式（node.zig 把 fsync 挪到锁外）：step 后条目进内存日志，但 durable_index 不能动
    follower.wal_sync_deferred = true;
    _ = try w.deliverOne(pi);
    follower.wal_sync_deferred = false;

    try std.testing.expectEqual(@as(types.Index, idx), follower.log.lastIndex());
    try std.testing.expectEqual(durable_before, follower.durable_index);

    // 锁外 fsync 成功后由调用方 markDurable 推进
    try follower.markDurable(follower.log.lastIndex());
    try std.testing.expectEqual(@as(types.Index, idx), follower.durable_index);

    // 后续复制/提交不受影响
    try w.pump();
    try w.step(100);
    try w.applyAll();
    try expectAppliedEqual(w, &.{"r1"});
}

test "重启恢复：WAL 里残留 ≤ snapshot_index 的条目应被丢弃（容忍快照与 WAL 截断之间崩溃）" {
    const gpa = std.testing.allocator;
    const ms = try storage.MemoryStore.init(gpa);
    defer ms.deinit();
    const store: storage.Store = .{ .memory = ms };

    // 存储里有 1..3 三条（模拟「快照写到 index=2 之后、WAL 截断之前」崩溃）
    const e1 = types.Entry{ .index = 1, .term = 1, .kind = .command, .data = try gpa.dupe(u8, "a") };
    const e2 = types.Entry{ .index = 2, .term = 1, .kind = .command, .data = try gpa.dupe(u8, "b") };
    const e3 = types.Entry{ .index = 3, .term = 1, .kind = .command, .data = try gpa.dupe(u8, "c") };
    try store.appendEntries(&.{ e1, e2, e3 });
    var owned = [_]types.Entry{ e1, e2, e3 };
    for (&owned) |*e| e.deinit(gpa);

    const ids = [_]NodeId{1};
    const r = try Raft.init(gpa, .{ .id = 1, .peers = &ids, .snapshot_index = 2, .snapshot_term = 1 }, store, 0);
    defer r.deinit();

    try std.testing.expectEqual(@as(types.Index, 3), r.log.lastIndex());
    try std.testing.expectEqual(@as(usize, 1), r.log.entries.items.len);
    try std.testing.expectEqualStrings("c", r.log.entries.items[0].data);
}

test "leader lease：选主后需本任期多数派回复才有效；租约过期/被隔离即失效" {
    const gpa = std.testing.allocator;
    const ids = [_]NodeId{ 1, 2, 3 };
    const w = try World.init(gpa, &ids, 0);
    defer w.deinit();

    const li = try w.electLeader(40);
    const n = w.nodes[li].?;
    const lease = n.leaseMs();
    // 默认配置：max(2×心跳=160, 选举超时下限/2=250) = 250ms
    try std.testing.expectEqual(@as(u64, 250), lease);
    // 选主过程里已经收到对方 AppendEntriesReply → 租约有效
    try std.testing.expect(n.role == .leader);
    try std.testing.expect(n.leaderLeaseValid(w.now_ms, lease));
    // 时间推进超过租约窗口、又没有新回复 → 失效
    try std.testing.expect(!n.leaderLeaseValid(w.now_ms + lease + 1, lease));

    // 被隔离的旧 leader：其余两节点另选新主，旧主自己不知道（role 仍是 leader），但租约已失效
    w.isolated[li] = true;
    var k: usize = 0;
    while (k < 60) : (k += 1) try w.step(50);
    try std.testing.expect(n.role == .leader);
    try std.testing.expect(!n.leaderLeaseValid(w.now_ms, lease));

    // 单节点组：多数派就是自己 → 选主后租约恒有效（不依赖对端回复）
    {
        const sids = [_]NodeId{9};
        const w1 = try World.init(gpa, &sids, 0);
        defer w1.deinit();
        _ = try w1.electLeader(40);
        const s = w1.nodes[0].?;
        const sl = s.leaseMs();
        // 多数派就是自己 → 租约恒成立（没有别的节点能在本任期当选，不需要等对端回复）
        try std.testing.expect(s.leaderLeaseValid(w1.now_ms, sl));
        try std.testing.expect(s.leaderLeaseValid(w1.now_ms + sl * 100, sl));
    }

    // 非 leader（follower）一律无租约
    {
        var fidx: ?usize = null;
        for (w.nodes, 0..) |maybe_n, i| {
            const nn = maybe_n orelse continue;
            if (w.isolated[i]) continue;
            if (nn.role != .leader) {
                fidx = i;
                break;
            }
        }
        const follower = w.nodes[fidx orelse return error.NoFollower] orelse return error.NoFollower;
        try std.testing.expect(follower.role != .leader);
        try std.testing.expect(!follower.leaderLeaseValid(w.now_ms, follower.leaseMs()));
    }
}
