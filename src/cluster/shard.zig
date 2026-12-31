//! 分片路由：表 → vgroup。
//!
//! 哈希复用公共库 `zzig.hash`（FNV-1a 32 位），不在本项目自写哈希函数。

const std = @import("std");
const zzig = @import("zzig");

/// 单表名路由：`vgroup_id = fnv1a32(table) % vgroup_count`
pub fn vgroupForTable(table: []const u8, vgroup_count: u32) u32 {
    if (vgroup_count == 0) return 0;
    return zzig.hash.fnv1a32(table) % vgroup_count;
}

/// 库 + 表 路由（复合键，用 0 字节分隔避免 "ab"+"c" 与 "a"+"bc" 撞哈希）
pub fn vgroupFor(db: []const u8, table: []const u8, vgroup_count: u32) u32 {
    if (vgroup_count == 0) return 0;
    var h = zzig.hash.Fnv1a32.init();
    h.update(db);
    h.updateByte(0);
    h.update(table);
    return h.final() % vgroup_count;
}

test "分片路由：稳定、确定、范围内" {
    // 同一输入结果恒定
    try std.testing.expectEqual(vgroupForTable("sensor_001", 8), vgroupForTable("sensor_001", 8));
    // vgroup_count = 1 时恒为 0
    try std.testing.expectEqual(@as(u32, 0), vgroupForTable("anything", 1));
    // vgroup_count = 0 保护
    try std.testing.expectEqual(@as(u32, 0), vgroupForTable("anything", 0));
    // 不同表名在足够多桶时应分散
    var seen: [16]bool = @splat(false);
    for (0..128) |i| {
        var buf: [32]u8 = undefined;
        const name = try std.fmt.bufPrint(&buf, "table_{d}", .{i});
        const vg = vgroupForTable(name, 16);
        try std.testing.expect(vg < 16);
        seen[vg] = true;
    }
    var used: usize = 0;
    for (seen) |b| {
        if (b) used += 1;
    }
    try std.testing.expect(used >= 12);
    // 复合键有分隔（"a"+"bc" 与 "ab"+"c" 不应撞到一起）
    try std.testing.expect(vgroupFor("a", "bc", 1 << 30) != vgroupFor("ab", "c", 1 << 30));
}
