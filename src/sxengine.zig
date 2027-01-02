//! Pek.SXEngine：Zig 0.17.1 实现的高性能时序数据库（集群内核 + 时序存储引擎）。
//!
//! 目录约定：
//! - `raft/`    Raft 核心（纯状态机）、日志、持久化存储
//! - `cluster/` 元数据状态机、分片路由、节点运行时
//! - `net/`     TCP 帧协议
//! - `log_tag.zig` 全局日志前缀（复用 zzig.log_tag，前缀只在这里出现一次）

const std = @import("std");

pub const log_tag = @import("log_tag.zig");
pub const big_alloc = @import("big_alloc.zig");

pub const raft = struct {
    pub const types = @import("raft/types.zig");
    pub const log = @import("raft/log.zig");
    pub const storage = @import("raft/storage.zig");
    pub const core = @import("raft/raft.zig");
};

pub const cluster = struct {
    pub const meta = @import("cluster/meta.zig");
    pub const shard = @import("cluster/shard.zig");
    pub const node = @import("cluster/node.zig");
};

pub const net = struct {
    pub const frame = @import("net/frame.zig");
    pub const client = @import("net/client.zig");
};

pub const tsdb = struct {
    pub const engine = @import("tsdb/engine.zig");
    pub const sql = @import("tsdb/sql.zig");
};

test {
    _ = @import("log_tag.zig");
    _ = @import("big_alloc.zig");
    _ = @import("raft/types.zig");
    _ = @import("raft/log.zig");
    _ = @import("raft/storage.zig");
    _ = @import("raft/raft.zig");
    _ = @import("raft/tests.zig");
    _ = @import("cluster/meta.zig");
    _ = @import("cluster/shard.zig");
    _ = @import("cluster/node.zig");
    _ = @import("net/frame.zig");
    _ = @import("net/client.zig");
    _ = @import("tsdb/engine.zig");
    _ = @import("tsdb/sql.zig");
}

// 仅用于让回归脚本通过 -Drerun-nonce 改变编译输入、强制重跑测试（见 tools/regression.ps1）
test "rerun nonce（回归强制重跑开关，本身不校验业务逻辑）" {
    _ = @import("test_options").rerun_nonce;
    try std.testing.expect(true);
}
