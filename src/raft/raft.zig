//! Raft 核心：纯状态机。
//!
//! - 输入：`tick(now_ms)` / `propose(data)` / `step(msg, now_ms)`
//! - 输出：`outbox` 里待发的消息（`takeOutbox`），已提交条目由 `applyPending` 交给状态机
//! - 不做任何 I/O、不建线程；持久化通过 `Store` 同步落盘（先落盘再回包，保证 Raft 安全性）
//!
//! 线程约定：调用方保证同一时刻只有一个线程调用本对象的非 const 方法。

const std = @import("std");
const types = @import("types.zig");
const log_mod = @import("log.zig");
const storage = @import("storage.zig");
const log = @import("../log_tag.zig");

pub const NodeId = types.NodeId;
pub const Term = types.Term;
pub const Index = types.Index;
pub const Entry = types.Entry;
pub const Message = types.Message;

pub const Role = enum {
    follower,
    candidate,
    leader,

    pub fn name(self: Role) []const u8 {
        return switch (self) {
            .follower => "follower",
            .candidate => "candidate",
            .leader => "leader",
        };
    }
};

pub const Config = struct {
    id: NodeId,
    /// 组内全部成员（含自身），升序
    peers: []const NodeId,
    /// 选举超时（ms）。★ 不能太小：实测（日志）follower 在「距上次 leader 消息 307ms」时
    /// 就发起选举——单发送线程阻塞在 800KB socket 写上时会把心跳拖过 300ms，
    /// 于是 leader 频繁换人、吞吐塌一大截（vg1_c8 稳定比 0.07–0.13）。
    /// 心跳仍是 80ms，抬到 500–1000ms 只影响「真宕机」时的切主速度。
    election_timeout_min_ms: u64 = 500,
    election_timeout_max_ms: u64 = 1000,
    heartbeat_interval_ms: u64 = 80,
    seed: u64 = 0x9E3779B97F4A7C15,
    /// 快照覆盖到哪条日志（非 0 时表示 WAL 从 snapshot_index+1 开始）
    snapshot_index: Index = 0,
    snapshot_term: Term = 0,
};

pub const Error = error{
    NotLeader,
    NotMember,
    OutOfMemory,
};

pub const Raft = struct {
    gpa: std.mem.Allocator,
    id: NodeId,
    /// 组内成员（owned，含自身）
    peers: []NodeId,
    cfg: Config,
    store: storage.Store,

    role: Role = .follower,
    term: Term = 0,
    voted_for: ?NodeId = null,
    leader_id: ?NodeId = null,

    log: log_mod.Log,
    commit_index: Index = 0,
    last_applied: Index = 0,
    /// 本地日志已确认落盘（fsync）到的最大索引（领导人在 maybeAdvanceCommit 里用它当“自己那票”）
    /// 没落盘前不能把本地条目当作已复制 —— 组提交时多个 propose 共享一次 fsync
    durable_index: Index = 0,
    /// true = 每条日志都 fsync（严格持久）；false = 只写不 fsync（时间窗组提交，对齐 TDengine 默认 walLevel）
    wal_fsync: bool = true,
    /// 严格模式「把 fsync 挪到锁外」：Node 处理 follower 的数据帧时临时置 true →
    /// `handleAppendEntries` 只把记录攒进 WAL 的 pending（不 fsync、也不抬 durable_index），
    /// 由 Node 在**解锁之后** fsync 成功再 `markDurable` + 回包（回包必须等 fsync 完成）
    wal_sync_deferred: bool = false,

    // ---- 计时（毫秒） ----
    now_ms: u64 = 0,
    election_deadline_ms: u64 = 0,
    last_heartbeat_ms: u64 = 0,
    /// 最近一次收到「合法 leader 的 AppendEntries」的时间（诊断选举超时用）
    last_leader_msg_ms: u64 = 0,

    // ---- 候选人状态 ----
    votes_granted: usize = 0,
    /// 每个 peer 是否已回包投票（防重复计票），与 peers 对齐
    vote_replied: []bool,

    // ---- 领导人状态（与 peers 对齐） ----
    next_index: []Index,
    match_index: []Index,
    /// 复制流水线：每个对端「已发出但未确认」的 AppendEntries 条数（上限 max_inflight）
    inflight: []usize,
    /// 对端最近一次发送时间（ms）：超过 2×心跳未回包就回滚 send_next 重发（兑底丢包/对端挂）
    inflight_ms: []u64,
    /// 对端最近一次「发出任何 AppendEntries（含空心跳）」的时间（ms）：窗口打满时据此补心跳
    last_sent_ms: []u64,
    /// 对端最近一次回包的时间（ms）：判断「在飞是否真的卡住」只能看它。
    /// ★ 不能用 inflight_ms（发出时间）：补心跳会刷新它，对端真挂时兑底回滚就永远不触发
    ///   （实测：旧 leader 宕机重选主用例里，重起的节点永远追不上 → applied=0）。
    last_reply_ms: []u64,
    /// 第55轮（leader lease）：对端最近一次「**本任期**内回过 AppendEntriesReply」的时间（ms）。
    /// 与 last_reply_ms 分开：后者在 becomeLeader 时被填成 now_ms（兑底回滚用），不能当租约凭据。
    /// 选主时清零 → 只统计选完之后真正听到我们心跳的多数派。
    lease_ack_ms: []u64,
    /// 已发到哪个索引（乐观推进）。与 next_index（已确认位置）分开，
    /// 否则每次 propose / 提交 / 心跳都会把整段未确认后缀重新发一遍（实测重复 8 份以上）
    send_next: []Index,

    rng: std.Random.Xoshiro256,
    outbox: std.ArrayList(Message) = .empty,

    pub fn init(gpa: std.mem.Allocator, cfg: Config, store: storage.Store, now_ms: u64) !*Raft {
        var found = false;
        for (cfg.peers) |p| {
            if (p == cfg.id) found = true;
        }
        if (!found) return error.NotMember;

        const self = try gpa.create(Raft);
        errdefer gpa.destroy(self);

        const peers = try gpa.dupe(NodeId, cfg.peers);
        errdefer gpa.free(peers);

        const vote_replied = try gpa.alloc(bool, peers.len);
        errdefer gpa.free(vote_replied);
        @memset(vote_replied, false);

        const next_index = try gpa.alloc(Index, peers.len);
        errdefer gpa.free(next_index);
        @memset(next_index, 1);

        const match_index = try gpa.alloc(Index, peers.len);
        errdefer gpa.free(match_index);
        @memset(match_index, 0);

        const inflight = try gpa.alloc(usize, peers.len);
        errdefer gpa.free(inflight);
        @memset(inflight, 0);

        const inflight_ms = try gpa.alloc(u64, peers.len);
        errdefer gpa.free(inflight_ms);
        @memset(inflight_ms, 0);

        const last_sent_ms = try gpa.alloc(u64, peers.len);
        errdefer gpa.free(last_sent_ms);
        @memset(last_sent_ms, 0);

        const last_reply_ms = try gpa.alloc(u64, peers.len);
        errdefer gpa.free(last_reply_ms);
        @memset(last_reply_ms, 0);
        const lease_ack_ms = try gpa.alloc(u64, peers.len);
        errdefer gpa.free(lease_ack_ms);
        @memset(lease_ack_ms, 0);

        const send_next = try gpa.alloc(Index, peers.len);
        errdefer gpa.free(send_next);
        @memset(send_next, 1);

        self.* = .{
            .gpa = gpa,
            .id = cfg.id,
            .peers = peers,
            .cfg = cfg,
            .store = store,
            .log = log_mod.Log.init(gpa),
            .vote_replied = vote_replied,
            .next_index = next_index,
            .match_index = match_index,
            .inflight = inflight,
            .inflight_ms = inflight_ms,
            .last_sent_ms = last_sent_ms,
            .last_reply_ms = last_reply_ms,
            .lease_ack_ms = lease_ack_ms,
            .send_next = send_next,
            .rng = std.Random.Xoshiro256.init(cfg.seed ^ (@as(u64, cfg.id) *% 0x9E3779B97F4A7C15)),
            .now_ms = now_ms,
        };
        errdefer self.log.deinit();

        // 快照先立起来：WAL 里的条目是从 snapshot_index+1 开始的
        self.log.snapshot_index = cfg.snapshot_index;
        self.log.snapshot_term = cfg.snapshot_term;
        self.last_applied = cfg.snapshot_index;
        self.commit_index = cfg.snapshot_index;
        self.durable_index = cfg.snapshot_index;

        // 从存储恢复硬状态与日志
        var loaded = try store.load(gpa);
        defer loaded.deinit();
        self.term = loaded.hard_state.term;
        self.voted_for = loaded.hard_state.voted_for;
        for (loaded.entries) |e| {
            // 快照已覆盖的条目直接丢掉：崩溃若发生在「写好快照」与「截断 WAL」之间，
            // 重放会多出 ≤ snapshot_index 的条目（共享 WAL 的墓碑记录同理），不能当错误。
            if (e.index <= self.log.snapshot_index) continue;
            if (e.index != self.log.lastIndex() + 1) {
                log.err("恢复 Raft 日志失败：node={d} 存储条目索引不连续（期望 {d}，实际 {d}）", .{
                    self.id, self.log.lastIndex() + 1, e.index,
                });
                return error.CorruptLog;
            }
            try self.log.append(try e.clone(gpa));
        }

        self.resetElectionDeadline(now_ms);
        return self;
    }

    pub fn deinit(self: *Raft) void {
        for (self.outbox.items) |*m| m.deinit(self.gpa);
        self.outbox.deinit(self.gpa);
        self.log.deinit();
        self.gpa.free(self.vote_replied);
        self.gpa.free(self.next_index);
        self.gpa.free(self.match_index);
        self.gpa.free(self.inflight);
        self.gpa.free(self.inflight_ms);
        self.gpa.free(self.last_sent_ms);
        self.gpa.free(self.last_reply_ms);
        self.gpa.free(self.lease_ack_ms);
        self.gpa.free(self.send_next);
        self.gpa.free(self.peers);
        self.gpa.destroy(self);
    }

    // ------------------------- 基础查询 -------------------------

    pub fn majority(self: *const Raft) usize {
        return self.peers.len / 2 + 1;
    }

    pub fn isLeader(self: *const Raft) bool {
        return self.role == .leader;
    }

    pub fn lastIndex(self: *const Raft) Index {
        return self.log.lastIndex();
    }

    pub fn peerPos(self: *const Raft, id: NodeId) ?usize {
        for (self.peers, 0..) |p, i| {
            if (p == id) return i;
        }
        return null;
    }

    fn resetElectionDeadline(self: *Raft, now_ms: u64) void {
        const min = self.cfg.election_timeout_min_ms;
        const max = self.cfg.election_timeout_max_ms;
        const span: u64 = if (max > min) max - min else 1;
        const timeout = min + self.rng.random().uintLessThan(u64, span);
        self.election_deadline_ms = now_ms + timeout;
    }

    // ------------------------- 定时驱动 -------------------------

    pub fn tick(self: *Raft, now_ms: u64) !void {
        self.now_ms = now_ms;
        switch (self.role) {
            .follower, .candidate => {
                if (now_ms >= self.election_deadline_ms) try self.startElection(now_ms);
            },
            .leader => {
                if (now_ms >= self.last_heartbeat_ms + self.cfg.heartbeat_interval_ms) {
                    self.last_heartbeat_ms = now_ms;
                    try self.broadcastAppend();
                }
            },
        }
    }

    fn startElection(self: *Raft, now_ms: u64) !void {
        log.warn("Raft {d} 选举超时发起选举：new_term={d}，距上次 leader 消息 {d}ms（原 leader={d}，原 role={s}）", .{
            self.id,
            self.term + 1,
            if (self.last_leader_msg_ms == 0) @as(u64, 0) else now_ms -| self.last_leader_msg_ms,
            self.leader_id orelse 0,
            self.role.name(),
        });
        self.role = .candidate;
        self.term += 1;
        self.voted_for = self.id;
        self.leader_id = null;
        self.votes_granted = 1;
        @memset(self.vote_replied, false);
        self.resetElectionDeadline(now_ms);
        try self.store.saveHardState(.{ .term = self.term, .voted_for = self.voted_for });

        if (self.votes_granted >= self.majority()) {
            try self.becomeLeader(now_ms);
            return;
        }

        const last_index = self.log.lastIndex();
        const last_term = self.log.lastTerm();
        for (self.peers) |p| {
            if (p == self.id) continue;
            try self.outbox.append(self.gpa, .{
                .from = self.id,
                .to = p,
                .term = self.term,
                .payload = .{ .request_vote = .{ .last_log_index = last_index, .last_log_term = last_term } },
            });
        }
    }

    fn becomeLeader(self: *Raft, now_ms: u64) !void {
        log.warn("Raft {d} 当选 leader：term={d} last_index={d}", .{ self.id, self.term, self.log.lastIndex() });
        self.role = .leader;
        self.leader_id = self.id;
        self.last_heartbeat_ms = now_ms;

        const next = self.log.lastIndex() + 1;
        @memset(self.next_index, next);
        @memset(self.match_index, 0);
        @memset(self.inflight, 0);
        @memset(self.last_sent_ms, 0);
        @memset(self.last_reply_ms, now_ms);
        @memset(self.lease_ack_ms, 0); // 租约只认「选完之后」的回复
        @memset(self.send_next, next);

        // 追加 noop：把此前任期的条目「带出来」提交（Raft §5.4.2）
        const entry = Entry{ .index = self.log.lastIndex() + 1, .term = self.term, .kind = .noop };
        try self.log.append(entry);
        try self.store.appendEntries(&.{entry});
        self.durable_index = self.log.lastIndex();

        try self.broadcastAppend();
        // 单节点组（majority=1）：noop 一落盘就满足多数派，必须当场推一次 commit；
        // 否则重启后只要没有新的写入，commit_index 会永远停在 snapshot_index
        // （实测：单节点重启后元数据组 commit=0 applied=0 → 节点表/vgroup 表全空 → 查询报 no_vgroup）
        try self.maybeAdvanceCommit();
    }

    /// 第55轮（leader lease）：租约时长（ms）—— 取「2×心跳」与「选举超时下限的一半」的较大者。
    /// 为什么用这两个：租约必须明显短于选举超时（follower 最早也要 election_timeout_min 后才可能另选新主），
    /// 又要长于几个心跳周期，避免正常抖动就把租约丢掉。
    pub fn leaseMs(self: *const Raft) u64 {
        const a = self.cfg.heartbeat_interval_ms * 2;
        const b = self.cfg.election_timeout_min_ms / 2;
        return if (a > b) a else b;
    }

    /// 第55轮（leader lease）：now_ms 时刻是否仍在「确定自己仍是 leader」的租约内。
    /// 判据 = 本节点 + 最近 lease_ms 内「本任期内回过 AppendEntriesReply」的对端 >= 多数派。
    /// 用途：follower read（lease 档）的 `READ_INDEX` 必须拒绝租约失效的 leader ——
    /// 被分区隔离的旧 leader 仍会按自己旧的 commit_index 应答，读者据此本地读就会读到旧值。
    pub fn leaderLeaseValid(self: *const Raft, now_ms: u64, lease_ms: u64) bool {
        if (self.role != .leader) return false;
        var acks: usize = 1; // 自己
        for (self.peers, 0..) |p, i| {
            if (p == self.id) continue;
            const t = self.lease_ack_ms[i];
            if (t == 0) continue;
            if (now_ms >= t and now_ms - t <= lease_ms) acks += 1;
        }
        const quorum = self.peers.len / 2 + 1;
        return acks >= quorum;
    }

    fn becomeFollower(self: *Raft, new_term: Term, leader: ?NodeId, now_ms: u64) !void {
        const term_changed = new_term != self.term;
        const old_term = self.term;
        self.role = .follower;
        self.term = new_term;
        if (term_changed) self.voted_for = null;
        self.leader_id = leader;
        self.votes_granted = 0;
        @memset(self.inflight, 0);
        self.resetElectionDeadline(now_ms);
        if (term_changed) {
            log.warn("Raft {d} 收到更高 term={d}（原 term={d}）→ 转 follower，指定 leader={d}", .{
                self.id, new_term, old_term, leader orelse 0,
            });
            try self.store.saveHardState(.{ .term = self.term, .voted_for = self.voted_for });
        }
    }

    // ------------------------- 写入 -------------------------

    /// 领导人追加一条客户端命令。返回分配到的日志索引（尚未提交）。
    pub fn propose(self: *Raft, data: []const u8) !Index {
        const idx = try self.proposeNoSync(data);
        try self.store.syncWal();
        try self.markDurable(idx);
        return idx;
    }

    /// 追加一条客户端命令但**不 fsync**（组提交用：调用方随后 `syncWal` + `markDurable`；
    /// 落盘前该条目不会被提交，因为 maybeAdvanceCommit 把本地那票算在 `durable_index` 上）
    pub fn proposeNoSync(self: *Raft, data: []const u8) !Index {
        if (self.role != .leader) return error.NotLeader;
        const idx = self.log.lastIndex() + 1;
        const entry = Entry{
            .index = idx,
            .term = self.term,
            .kind = .command,
            .data = if (data.len == 0) &.{} else try self.gpa.dupe(u8, data),
        };
        self.log.append(entry) catch |e| {
            var tmp = entry;
            tmp.deinit(self.gpa);
            return e;
        };
        try self.store.appendEntriesNoSync(&.{entry});
        try self.broadcastAppend();
        try self.maybeAdvanceCommit();
        return idx;
    }

    /// 标记日志已落盘到 `upto`（含），并尝试推进提交
    pub fn markDurable(self: *Raft, upto: Index) !void {
        if (upto <= self.durable_index) return;
        self.durable_index = upto;
        try self.maybeAdvanceCommit();
    }

    /// 快照后压缩：丢弃 ≤ index 的日志条目（内存）并截断 WAL（磁盘）。
    /// 调用方（Node）保证：index 已应用、且所有对端都已确认到 index（不需要重发）。
    pub fn compactLogTo(self: *Raft, index: Index) !void {
        if (index <= self.log.snapshot_index) return;
        if (index > self.log.lastIndex()) return;
        const term = self.log.termAt(index) orelse return;
        // 第35轮：WAL pending 免拷贝引用了条目 data → 释放条目前必须先把 pending 写进文件
        self.store.flushPending() catch |err| {
            log.warn("压缩日志前刷 WAL pending 失败（本轮不压缩，避免释放仍被引用的条目）：{s}", .{@errorName(err)});
            return err;
        };
        self.log.compactTo(index, term);
        try self.store.compactWal(index, self.log.entries.items);
    }

    /// 是否还有「已提交但没 apply」的条目（锁内分片 apply 用）
    pub fn hasPendingApply(self: *const Raft) bool {
        return self.last_applied < self.commit_index;
    }

    /// 应用**一条**已提交条目（返回是否干了活）。
    /// 配合调用方的「锁内时间预算」：一次持锁不把几十条大命令一起 apply ——
    /// 实测 strict 的 tick 线程锁内最长 531ms、b2000 1532ms，期间心跳发不出去 → follower 选举超时换主。
    pub fn applyOne(self: *Raft, ctx: anytype, comptime callback: anytype) !bool {
        if (self.last_applied >= self.commit_index) {
            self.trimLogData();
            return false;
        }
        const idx = self.last_applied + 1;
        const e = self.log.at(idx) orelse {
            // 已被快照压缩：视为已应用
            self.last_applied = idx;
            return true;
        };
        try callback(ctx, e);
        self.last_applied = idx;
        return true;
    }

    /// 逐条把已提交条目交给状态机；回调返回错误时停在当前条目（下次重试）
    pub fn applyPending(self: *Raft, ctx: anytype, comptime callback: anytype) !void {
        while (self.last_applied < self.commit_index) {
            const idx = self.last_applied + 1;
            const e = self.log.at(idx) orelse {
                // 已被快照压缩：视为已应用
                self.last_applied = idx;
                continue;
            };
            try callback(ctx, e);
            self.last_applied = idx;
        }
        self.trimLogData();
    }

    /// 回收日志条目的命令载荷（释放内存）。
    /// 安全前提：① 已应用（不会重放）；② 领导者只回收「所有对端都已确认」的位置之前的条目
    /// （否则还要重发给落后的对端）；③ **必须已经被快照覆盖**（`log.snapshot_index` 以内）。
    /// index/term 壳保留，一致性校验不受影响。
    fn trimLogData(self: *Raft) void {
        // ★ 只有领导者能做这两条判断：它才知道每个对端已确认到哪。
        //   follower 不能裁：它随时可能当选 leader，要把这些条目重发给落后/重启的对端
        //   （实测：follower 裁剪后当选 leader，重发已裁载荷的条目会卡住复制 → 集成测试超时）
        if (self.role != .leader) return;
        var safe: Index = self.last_applied;
        for (self.peers, 0..) |p, i| {
            if (p == self.id) continue;
            if (self.match_index[i] < safe) safe = self.match_index[i];
        }
        if (safe == 0) return;
        // ★ 不能回收「还没被快照覆盖」的条目：它们仍在内存日志里，快照落盘时
        //   `compactWal` 会把这一段的条目**重写进 WAL**（读的就是 entries 里的 data）。
        //   一旦提前把 data 释放成空切片，WAL 里就落下空命令，重启重放时数据缺失
        //   （实测：单节点快照后重启，count=12 只剩下 count=10）。
        const upto: Index = @min(safe, self.log.snapshot_index);
        if (upto == 0) return;
        // 第35轮：pending 里的免拷贝引用可能还指着这些条目的 data → 先落成文件再释放
        self.store.flushPending() catch |err| {
            log.warn("回收日志载荷前刷 WAL pending 失败（本轮不回收，下次再试）：{s}", .{@errorName(err)});
            return;
        };
        _ = self.log.trimDataBelow(upto);
    }

    // ------------------------- 复制 -------------------------

    fn broadcastAppend(self: *Raft) !void {
        for (self.peers) |p| {
            if (p == self.id) continue;
            try self.sendAppend(p);
        }
    }

    fn sendAppend(self: *Raft, to: NodeId) !void {
        const i = self.peerPos(to) orelse return;

        // 兑底：对端超过 2×心跳没回任何包（丢包 / 对端挂）→ 回滚到已确认位置重发
        if (self.inflight[i] > 0 and self.now_ms >= self.last_reply_ms[i] + self.cfg.heartbeat_interval_ms * 2) {
            self.inflight[i] = 0;
            self.send_next[i] = self.next_index[i];
        }
        // 窗口满：等回包释放后再续（max_inflight 越大，领导者 fsync 与从节点 fsync 越能重叠）
        // ★ 但**心跳不能被窗口压掉**：以前这里直接 return，满载时 follower 收不到任何 leader 消息，
        //   静默超过选举超时 → 发起选举换主（实测 594ms 后换主、term 一路涨到 5、吞吐 8M 塌到 0.5M）。
        if (self.inflight[i] >= max_inflight) {
            if (self.now_ms >= self.last_sent_ms[i] + self.cfg.heartbeat_interval_ms) {
                try self.sendHeartbeat(to, i);
            }
            return;
        }

        var next = self.send_next[i];
        if (next < 1) next = 1;
        if (next < self.log.firstIndex()) next = self.log.firstIndex();

        if (next > self.log.lastIndex()) {
            // 没有新条目可发：只在没有在飞消息时发一条空 AppendEntries 当心跳
            if (self.inflight[i] > 0) {
                if (self.now_ms >= self.last_sent_ms[i] + self.cfg.heartbeat_interval_ms) {
                    try self.sendHeartbeat(to, i);
                }
                return;
            }
            next = self.log.lastIndex() + 1;
        }
        const prev_index: Index = next - 1;
        const prev_term: Term = self.log.termAt(prev_index) orelse 0;

        const src = self.log.sliceFrom(next, max_batch_entries);
        // 载荷已回收的条目（已应用且全员确认后释放了 data）不能再发给对端；
        // 对端若倒追到这里（极端：重启且丢了未落盘的 WAL），需要靠快照追平（快照后续实现）
        if (src.len > 0 and src[0].kind == .command and src[0].data.len == 0) {
            log.err("对端 {d} 需要从已回收载荷的索引 {d} 重发（无快照可发，拒绝并等待人工/后续快照）", .{ to, src[0].index });
            return;
        }
        // 单条消息既限条目数也限字节数：大 batch（如 50000 行 = 800KB 一条）不能把
        // 512 条堆成 400MB 的消息
        var take: usize = 0;
        var bytes: usize = 0;
        while (take < src.len) {
            const dlen = src[take].data.len;
            if (take > 0 and bytes + dlen > max_batch_bytes) break;
            bytes += dlen;
            take += 1;
        }
        const entries = try self.gpa.alloc(Entry, take);
        errdefer self.gpa.free(entries);
        var built: usize = 0;
        errdefer for (entries[0..built]) |*e| e.deinit(self.gpa);
        for (src[0..take], 0..) |e, k| {
            entries[k] = try e.clone(self.gpa);
            built = k + 1;
        }

        // 乐观推进「已发到哪」，下次只发它之后的新条目
        self.send_next[i] = next + take;
        self.inflight[i] += 1;
        self.inflight_ms[i] = self.now_ms;
        self.last_sent_ms[i] = self.now_ms;

        try self.outbox.append(self.gpa, .{
            .from = self.id,
            .to = to,
            .term = self.term,
            .payload = .{ .append_entries = .{
                .prev_log_index = prev_index,
                .prev_log_term = prev_term,
                .leader_commit = self.commit_index,
                .entries = entries,
            } },
        });
    }

    /// 空心跳（`entries` 为空），`prev` 取「对端已确认位置」——这个位置对端一定有，
    /// 不会被判成日志冲突（拿 lastIndex 当 prev 会把 follower 的前沿当冲突，触发回滚重发）。
    /// 注意：心跳也占一个在飞名额（回包时递减），所以它不会被当成数据续发。
    fn sendHeartbeat(self: *Raft, to: NodeId, i: usize) !void {
        if (self.inflight[i] >= max_inflight + 2) {
            // 对端既不回包也不发数据：在飞已超额，别再堆消息，交给兑底回滚
            self.last_sent_ms[i] = self.now_ms;
            return;
        }
        const confirmed = self.match_index[i];
        const prev_index: Index = confirmed;
        const prev_term: Term = if (prev_index == 0) 0 else (self.log.termAt(prev_index) orelse 0);
        self.last_sent_ms[i] = self.now_ms;
        self.inflight[i] += 1;
        self.inflight_ms[i] = self.now_ms;
        try self.outbox.append(self.gpa, .{
            .from = self.id,
            .to = to,
            .term = self.term,
            .payload = .{ .append_entries = .{
                .prev_log_index = prev_index,
                .prev_log_term = prev_term,
                .leader_commit = self.commit_index,
                .entries = &.{},
            } },
        });
    }

    const max_batch_entries: usize = 512;
    /// 单条 AppendEntries 的体积上限（字节）
    const max_batch_bytes: usize = 4 * 1024 * 1024;
    /// 每个对端允许的在飞 AppendEntries 条数（流水线深度）
    const max_inflight: usize = 4;

    // ------------------------- 收消息 -------------------------

    pub fn step(self: *Raft, msg: Message, now_ms: u64) !void {
        self.now_ms = now_ms;

        // 任期更大：无条件转为 follower 并持久化
        if (msg.term > self.term) {
            try self.becomeFollower(msg.term, null, now_ms);
        }

        switch (msg.payload) {
            .request_vote => try self.handleRequestVote(msg, now_ms),
            .request_vote_reply => try self.handleRequestVoteReply(msg, now_ms),
            .append_entries => try self.handleAppendEntries(msg, now_ms),
            .append_entries_reply => try self.handleAppendEntriesReply(msg),
        }
    }

    fn isUpToDate(self: *const Raft, cand_last_index: Index, cand_last_term: Term) bool {
        const my_last_term = self.log.lastTerm();
        if (cand_last_term != my_last_term) return cand_last_term > my_last_term;
        return cand_last_index >= self.log.lastIndex();
    }

    fn handleRequestVote(self: *Raft, msg: Message, now_ms: u64) !void {
        const req = msg.payload.request_vote;
        var granted = false;

        if (msg.term == self.term) {
            const can_vote = (self.voted_for == null or self.voted_for.? == msg.from);
            if (can_vote and self.isUpToDate(req.last_log_index, req.last_log_term)) {
                granted = true;
                self.voted_for = msg.from;
                // 仅在真的授予选票时重置计时，避免被无效拉票拖住选主
                self.resetElectionDeadline(now_ms);
                try self.store.saveHardState(.{ .term = self.term, .voted_for = self.voted_for });
            }
        }

        try self.outbox.append(self.gpa, .{
            .from = self.id,
            .to = msg.from,
            .term = self.term,
            .payload = .{ .request_vote_reply = .{ .granted = granted } },
        });
    }

    fn handleRequestVoteReply(self: *Raft, msg: Message, now_ms: u64) !void {
        if (self.role != .candidate) return;
        if (msg.term != self.term) return;
        const reply = msg.payload.request_vote_reply;
        if (!reply.granted) return;

        const i = self.peerPos(msg.from) orelse return;
        if (self.vote_replied[i]) return;
        self.vote_replied[i] = true;
        self.votes_granted += 1;

        if (self.votes_granted >= self.majority()) {
            try self.becomeLeader(now_ms);
        }
    }

    fn sendAppendReply(
        self: *Raft,
        to: NodeId,
        success: bool,
        match_index: Index,
        conflict_index: Index,
        conflict_term: Term,
    ) !void {
        try self.outbox.append(self.gpa, .{
            .from = self.id,
            .to = to,
            .term = self.term,
            .payload = .{ .append_entries_reply = .{
                .success = success,
                .match_index = match_index,
                .conflict_index = conflict_index,
                .conflict_term = conflict_term,
            } },
        });
    }

    fn handleAppendEntries(self: *Raft, msg: Message, now_ms: u64) !void {
        const req = msg.payload.append_entries;

        // 旧任期的 leader：拒绝并回带自己的任期，让对端下台
        if (msg.term < self.term) {
            try self.sendAppendReply(msg.from, false, 0, 0, 0);
            return;
        }

        // 合法 leader（term >= self.term，且 step 已处理 > 的情况）
        self.role = .follower;
        self.leader_id = msg.from;
        self.last_leader_msg_ms = now_ms;
        self.resetElectionDeadline(now_ms);

        const prev_index = req.prev_log_index;
        const prev_term = req.prev_log_term;

        if (prev_index > self.log.lastIndex()) {
            try self.sendAppendReply(msg.from, false, 0, self.log.lastIndex() + 1, 0);
            return;
        }
        if (prev_index < self.log.snapshot_index) {
            // 快照之前的日志无法比对：保守拒绝，让 leader 从快照后重发
            try self.sendAppendReply(msg.from, false, 0, self.log.snapshot_index + 1, 0);
            return;
        }
        const local_term = self.log.termAt(prev_index) orelse 0;
        if (local_term != prev_term) {
            // 冲突：回传该任期的起始索引，leader 可一步跳到冲突任期之前
            var conflict_index = prev_index;
            while (conflict_index > self.log.firstIndex() and
                (self.log.termAt(conflict_index - 1) orelse 0) == local_term)
            {
                conflict_index -= 1;
            }
            try self.sendAppendReply(msg.from, false, 0, conflict_index, local_term);
            return;
        }

        // 追加 / 覆盖冲突条目
        var appended_from: ?Index = null;
        var appended_count: usize = 0;
        var truncated_to: ?Index = null;

        // 条目直接「搬」进日志（数据指针接管，不 clone）：一条 800KB 的数据少一次分配 + 拷贝。
        // 搬完把源 data 置空，调用方随后的 msg.deinit 不会再释放（Entry.deinit 对空切片是空操作）。
        for (req.entries) |*src_ptr| {
            const src = src_ptr.*;
            if (self.log.termAt(src.index)) |t| {
                if (t == src.term) continue; // 已有相同条目
                // ★ 只有「索引已存在但 term 不同」才是冲突（要截断并写 WAL 的 truncate 记录）。
                //   以前 termAt 返回 null（正常追加：index 还不存在）时也置了 truncated_to，
                //   导致 follower 每条 AppendEntries 都往 WAL 写一条 truncate 记录并 fsync
                //   （实测 follower 的单条数据帧 step 4.7ms，其中 fsync 占大头）。
                if (truncated_to == null) {
                    truncated_to = src.index;
                    // 第35轮：先刷 WAL pending（它还引用着要被删的条目 data），再删内存日志
                    self.store.flushPending() catch |err| {
                        log.warn("冲突截断前刷 WAL pending 失败（index={d}）：{s}", .{ src.index, @errorName(err) });
                    };
                    self.log.truncateFrom(src.index);
                }
            }
            if (src.index != self.log.lastIndex() + 1) break; // 空洞（不应出现）
            src_ptr.data = &.{}; // 所有权转给日志
            self.log.append(src) catch |e| {
                var tmp = src;
                tmp.deinit(self.gpa);
                return e;
            };
            if (appended_from == null) appended_from = src.index;
            appended_count += 1;
        }

        // 先落盘再回包（wal_fsync=false 时只写不 fsync，由后台时间窗线拉盘；
        // wal_sync_deferred=true 时也走 pending，由 Node 在锁外 fsync 后再回包）
        if (truncated_to) |from_i| try self.store.truncateFrom(from_i);
        const defer_sync = self.wal_fsync and self.wal_sync_deferred;
        if (appended_from) |from_i| {
            if (self.wal_fsync and !defer_sync) {
                try self.store.appendEntries(self.log.sliceFrom(from_i, appended_count));
            } else {
                try self.store.appendEntriesNoSync(self.log.sliceFrom(from_i, appended_count));
            }
        }

        const verified_index: Index = prev_index + @as(Index, @intCast(req.entries.len));
        // 延迟 fsync 时不能抬 durable_index（还没落盘），等 Node 锁外 fsync 完再 markDurable
        if (!defer_sync and (truncated_to == null or appended_from != null) and verified_index > self.durable_index) {
            self.durable_index = verified_index;
        }
        if (req.leader_commit > self.commit_index) {
            self.commit_index = @min(req.leader_commit, @min(verified_index, self.log.lastIndex()));
        }

        try self.sendAppendReply(msg.from, true, verified_index, 0, 0);
    }

    fn handleAppendEntriesReply(self: *Raft, msg: Message) !void {
        if (self.role != .leader) return;
        if (msg.term != self.term) return;
        const i = self.peerPos(msg.from) orelse return;
        const reply = msg.payload.append_entries_reply;
        // 对端已回包（无论成败）：释放一个在飞名额，下面按需续发
        self.last_reply_ms[i] = self.now_ms;
        // 第55轮（leader lease）：本任期内的真实回包 → 续上 leader 租约凭据
        self.lease_ack_ms[i] = self.now_ms;
        if (self.inflight[i] > 0) self.inflight[i] -= 1;

        if (reply.success) {
            if (reply.match_index > self.match_index[i]) {
                self.match_index[i] = reply.match_index;
                self.next_index[i] = reply.match_index + 1;
            }
            // 对端跟上了已确认位置：send_next 不能落后于 next_index（否则会重发已确认条目）
            if (self.send_next[i] < self.next_index[i]) self.send_next[i] = self.next_index[i];
            try self.maybeAdvanceCommit();
            // 对端确认推进后可以回收更多日志载荷（已应用且全员已确认的那部分）
            self.trimLogData();
            // 还有没发的日志：继续发（pipeline）
            if (self.send_next[i] <= self.log.lastIndex()) {
                try self.sendAppend(msg.from);
            }
        } else {
            var next: Index = if (reply.conflict_index > 0) reply.conflict_index else 1;
            if (next >= self.next_index[i]) {
                next = if (self.next_index[i] > 1) self.next_index[i] - 1 else 1;
            }
            self.next_index[i] = next;
            // 对端拒绝（日志分叉）：丢掉在飞窗口，从冲突位置重发
            self.inflight[i] = 0;
            self.send_next[i] = next;
            try self.sendAppend(msg.from);
        }
    }

    fn maybeAdvanceCommit(self: *Raft) !void {
        // 只有领导者才能靠 match_index 推进提交：follower 的 commit 只能跟 leader_commit 走。
        // ★ 必须有这条守卫：卸任领导者转 follower 后 match_index[] 还是旧值（becomeFollower 不清它），
        //   而共享 WAL 落盘后会对所有组 markDurable → 若让它跑 maybeAdvanceCommit，
        //   会用陈旧 match_index 把 commit_index 错推到未真正复制的索引。
        if (self.role != .leader) return;
        var n = self.log.lastIndex();
        while (n > self.commit_index) : (n -= 1) {
            const t = self.log.termAt(n) orelse continue;
            if (t != self.term) continue; // 只能直接提交当前任期的条目

            var count: usize = 0;
            for (self.peers, 0..) |p, i| {
                // 领导人的“自己那票”只能算到已落盘的位置（durable_index），不是内存日志末尾
                const m: Index = if (p == self.id) self.durable_index else self.match_index[i];
                if (m >= n) count += 1;
            }
            if (count >= self.majority()) {
                self.commit_index = n;
                // 广播一次，让 follower 尽快把 commit_index 抬上来
                try self.broadcastAppend();
                return;
            }
        }
    }

    // ------------------------- 出箱 -------------------------

    /// 取走 outbox 容器（所有权交给调用方：消息可整体搬走，容器用 `outbox.deinit(gpa)` 释放）
    ///
    /// ★ 0.17 的 `std.ArrayList` 把 capacity 与 items 分开存，不能只 return `outbox.items`
    ///   再 `gpa.free(msgs)`（长度与分配长度不等会直接 panic）。
    pub fn takeOutbox(self: *Raft) std.ArrayList(Message) {
        const out = self.outbox;
        self.outbox = .empty;
        return out;
    }
};
