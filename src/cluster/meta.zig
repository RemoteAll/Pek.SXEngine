//! 集群元数据状态机（meta group 的应用层状态机）。
//!
//! 内容：节点表、vgroup 分配表（vgroup_id → 副本节点列表）。
//! 所有修改都通过 Raft 日志命令完成：`encode` → `propose` → `apply`。
//! 应用是幂等的（同 id 重复应用只会更新，不会重复插入），便于日志重放与重试。

const std = @import("std");
const log = @import("../log_tag.zig");

pub const NodeStatus = enum(u8) {
    active = 0,
    offline = 1,
};

pub const NodeInfo = struct {
    id: u32,
    addr: []const u8,
    status: NodeStatus = .active,
};

pub const VGroupInfo = struct {
    id: u32,
    replicas: []const u32,
};

const op_add_node: u8 = 1;
const op_set_node_status: u8 = 2;
const op_create_vgroup: u8 = 3;

pub const Command = union(enum) {
    add_node: struct { id: u32, addr: []const u8 },
    set_node_status: struct { id: u32, offline: bool },
    create_vgroup: struct { id: u32, replicas: []const u32 },

    pub fn encode(self: Command, gpa: std.mem.Allocator, out: *std.ArrayList(u8)) !void {
        switch (self) {
            .add_node => |n| {
                try out.append(gpa, op_add_node);
                try appendU32(out, gpa, n.id);
                try appendU16(out, gpa, @intCast(n.addr.len));
                try out.appendSlice(gpa, n.addr);
            },
            .set_node_status => |n| {
                try out.append(gpa, op_set_node_status);
                try appendU32(out, gpa, n.id);
                try out.append(gpa, if (n.offline) 1 else 0);
            },
            .create_vgroup => |v| {
                try out.append(gpa, op_create_vgroup);
                try appendU32(out, gpa, v.id);
                try appendU32(out, gpa, @intCast(v.replicas.len));
                for (v.replicas) |r| try appendU32(out, gpa, r);
            },
        }
    }
};

pub const DecodeError = error{
    BadCommand,
    Truncated,
    OutOfMemory,
};

/// 解码后的命令：切片全部**自有**（来自分配器），用 `deinit` 释放。
pub const OwnedCommand = struct {
    gpa: std.mem.Allocator,
    cmd: Command,

    pub fn deinit(self: *OwnedCommand) void {
        switch (self.cmd) {
            .add_node => |n| {
                if (n.addr.len > 0) self.gpa.free(n.addr);
            },
            .create_vgroup => |v| {
                if (v.replicas.len > 0) self.gpa.free(v.replicas);
            },
            .set_node_status => {},
        }
        self.cmd = undefined;
    }
};

pub fn decode(gpa: std.mem.Allocator, bytes: []const u8) DecodeError!OwnedCommand {
    if (bytes.len == 0) return error.Truncated;
    const op = bytes[0];
    var cur: usize = 1;

    switch (op) {
        op_add_node => {
            if (cur + 6 > bytes.len) return error.Truncated;
            const id = std.mem.readInt(u32, bytes[cur..][0..4], .little);
            const alen = std.mem.readInt(u16, bytes[cur + 4 ..][0..2], .little);
            cur += 6;
            if (cur + alen > bytes.len) return error.Truncated;
            const addr = try gpa.dupe(u8, bytes[cur .. cur + alen]);
            return .{ .gpa = gpa, .cmd = .{ .add_node = .{ .id = id, .addr = addr } } };
        },
        op_set_node_status => {
            if (cur + 5 > bytes.len) return error.Truncated;
            const id = std.mem.readInt(u32, bytes[cur..][0..4], .little);
            const offline = bytes[cur + 4] != 0;
            return .{ .gpa = gpa, .cmd = .{ .set_node_status = .{ .id = id, .offline = offline } } };
        },
        op_create_vgroup => {
            if (cur + 8 > bytes.len) return error.Truncated;
            const id = std.mem.readInt(u32, bytes[cur..][0..4], .little);
            const count = std.mem.readInt(u32, bytes[cur + 4 ..][0..4], .little);
            cur += 8;
            if (count == 0 or count > 1024) return error.BadCommand;
            if (cur + count * 4 > bytes.len) return error.Truncated;
            const replicas = try gpa.alloc(u32, count);
            errdefer gpa.free(replicas);
            for (0..count) |i| {
                replicas[i] = std.mem.readInt(u32, bytes[cur + i * 4 ..][0..4], .little);
            }
            return .{ .gpa = gpa, .cmd = .{ .create_vgroup = .{ .id = id, .replicas = replicas } } };
        },
        else => return error.BadCommand,
    }
}

// ------------------------- 状态机 -------------------------

pub const Meta = struct {
    gpa: std.mem.Allocator,
    nodes: std.ArrayList(NodeInfo) = .empty,
    vgroups: std.ArrayList(VGroupInfo) = .empty,

    pub fn init(gpa: std.mem.Allocator) Meta {
        return .{ .gpa = gpa };
    }

    pub fn deinit(self: *Meta) void {
        for (self.nodes.items) |n| self.gpa.free(n.addr);
        self.nodes.deinit(self.gpa);
        for (self.vgroups.items) |v| self.gpa.free(v.replicas);
        self.vgroups.deinit(self.gpa);
    }

    pub fn findNode(self: *const Meta, id: u32) ?*NodeInfo {
        for (self.nodes.items) |*n| {
            if (n.id == id) return n;
        }
        return null;
    }

    pub fn findVGroup(self: *const Meta, id: u32) ?*VGroupInfo {
        for (self.vgroups.items) |*v| {
            if (v.id == id) return v;
        }
        return null;
    }

    /// 应用一条已提交的元数据命令（`entry.data` 的原始字节）
    pub fn applyBytes(self: *Meta, bytes: []const u8) !void {
        var owned = try decode(self.gpa, bytes);
        defer owned.deinit();

        switch (owned.cmd) {
            .add_node => |n| {
                if (self.findNode(n.id)) |existing| {
                    // 幂等更新：地址变化则替换
                    if (!std.mem.eql(u8, existing.addr, n.addr)) {
                        const addr = try self.gpa.dupe(u8, n.addr);
                        self.gpa.free(existing.addr);
                        existing.addr = addr;
                        log.info("元数据：节点 {d} 地址更新为 {s}", .{ n.id, n.addr });
                    }
                } else {
                    const addr = try self.gpa.dupe(u8, n.addr);
                    errdefer self.gpa.free(addr);
                    try self.nodes.append(self.gpa, .{ .id = n.id, .addr = addr, .status = .active });
                    log.info("元数据：加入节点 {d}（{s}），共 {d} 个节点", .{ n.id, n.addr, self.nodes.items.len });
                }
            },
            .set_node_status => |s| {
                const node = self.findNode(s.id) orelse {
                    log.warn("元数据：设置节点 {d} 状态失败：节点不在节点表中（offline={}）", .{ s.id, s.offline });
                    return error.UnknownNode;
                };
                node.status = if (s.offline) .offline else .active;
                log.info("元数据：节点 {d} 状态改为 {s}", .{ s.id, if (s.offline) "offline" else "active" });
            },
            .create_vgroup => |v| {
                // 副本节点必须在节点表中
                for (v.replicas) |r| {
                    if (self.findNode(r) == null) {
                        log.warn("元数据：创建 vgroup {d} 失败：副本节点 {d} 不在节点表中（当前 {d} 个节点）", .{
                            v.id, r, self.nodes.items.len,
                        });
                        return error.UnknownNode;
                    }
                }
                const replicas = try self.gpa.dupe(u32, v.replicas);
                errdefer self.gpa.free(replicas);
                if (self.findVGroup(v.id)) |existing| {
                    self.gpa.free(existing.replicas);
                    existing.replicas = replicas;
                    log.info("元数据：vgroup {d} 副本更新为 {d} 个节点", .{ v.id, replicas.len });
                } else {
                    try self.vgroups.append(self.gpa, .{ .id = v.id, .replicas = replicas });
                    log.info("元数据：创建 vgroup {d}（{d} 副本），共 {d} 个 vgroup", .{
                        v.id, replicas.len, self.vgroups.items.len,
                    });
                }
            },
        }
    }
};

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

// ------------------------- 测试 -------------------------

test "元数据命令编解码往返" {
    const gpa = std.testing.allocator;
    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);

    try (Command{ .add_node = .{ .id = 2, .addr = "10.0.0.2:7300" } }).encode(gpa, &buf);
    var d1 = try decode(gpa, buf.items);
    defer d1.deinit();
    try std.testing.expectEqual(@as(u32, 2), d1.cmd.add_node.id);
    try std.testing.expectEqualStrings("10.0.0.2:7300", d1.cmd.add_node.addr);

    buf.clearRetainingCapacity();
    const reps = [_]u32{ 1, 2, 3 };
    try (Command{ .create_vgroup = .{ .id = 7, .replicas = &reps } }).encode(gpa, &buf);
    var d2 = try decode(gpa, buf.items);
    defer d2.deinit();
    try std.testing.expectEqual(@as(u32, 7), d2.cmd.create_vgroup.id);
    try std.testing.expectEqual(@as(usize, 3), d2.cmd.create_vgroup.replicas.len);
    try std.testing.expectEqual(@as(u32, 3), d2.cmd.create_vgroup.replicas[2]);

    // 截断 → Truncated；未知 op → BadCommand
    try std.testing.expectError(error.Truncated, decode(gpa, buf.items[0..3]));
    const bad = [_]u8{99};
    try std.testing.expectError(error.BadCommand, decode(gpa, &bad));
}

test "元数据状态机：幂等应用 / 节点校验" {
    const gpa = std.testing.allocator;
    var meta = Meta.init(gpa);
    defer meta.deinit();

    var buf: std.ArrayList(u8) = .empty;
    defer buf.deinit(gpa);

    // 节点表为空时建 vgroup 必须失败
    const reps = [_]u32{1};
    try (Command{ .create_vgroup = .{ .id = 1, .replicas = &reps } }).encode(gpa, &buf);
    try std.testing.expectError(error.UnknownNode, meta.applyBytes(buf.items));
    buf.clearRetainingCapacity();

    try (Command{ .add_node = .{ .id = 1, .addr = "127.0.0.1:7301" } }).encode(gpa, &buf);
    try meta.applyBytes(buf.items);
    try meta.applyBytes(buf.items); // 幂等：重复应用不重复插入
    try std.testing.expectEqual(@as(usize, 1), meta.nodes.items.len);
    buf.clearRetainingCapacity();

    try (Command{ .add_node = .{ .id = 2, .addr = "127.0.0.1:7302" } }).encode(gpa, &buf);
    try meta.applyBytes(buf.items);
    buf.clearRetainingCapacity();
    try std.testing.expectEqual(@as(usize, 2), meta.nodes.items.len);

    const reps2 = [_]u32{ 1, 2 };
    try (Command{ .create_vgroup = .{ .id = 1, .replicas = &reps2 } }).encode(gpa, &buf);
    try meta.applyBytes(buf.items);
    try std.testing.expectEqual(@as(usize, 1), meta.vgroups.items.len);
    try std.testing.expectEqual(@as(usize, 2), meta.findVGroup(1).?.replicas.len);
    buf.clearRetainingCapacity();

    // 节点下线状态
    try (Command{ .set_node_status = .{ .id = 2, .offline = true } }).encode(gpa, &buf);
    try meta.applyBytes(buf.items);
    try std.testing.expectEqual(NodeStatus.offline, meta.findNode(2).?.status);
}
