//! 全局日志前缀（唯一真相源）。
//!
//! 前缀拼接已下沉到公共库 `zzig.log_tag.Tagged`（编译期拼好、运行期零开销），
//! 这里只做**本项目的实例化**，不再自己写一份 `comptimePrint`。
//!
//! 用法：`log.info("...", .{...})`，实际输出 `[sxengine] ...`；消息正文不要再手写前缀。

const std = @import("std");
const zzig = @import("zzig");

/// 进程日志前缀（含方括号）。星尘多子服务共用一个日志目录时靠它区分来源。
pub const TAG = "[sxengine]";

const Inner = zzig.log_tag.Tagged(TAG);

pub const debug = Inner.debug;
pub const info = Inner.info;
pub const warn = Inner.warn;
pub const err = Inner.err;
pub const fatal = Inner.fatal;

test "log_tag：前缀形状固定（带方括号、不含空格），与公共库实例化一致" {
    try std.testing.expectEqualStrings("[sxengine]", TAG);
    try std.testing.expectEqualStrings(TAG, Inner.TAG);
}
