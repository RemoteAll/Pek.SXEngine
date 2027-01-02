//! 第53轮：SQL 子集解析（只读查询 + SQL 风格单行写入）。
//! 第56轮（多列 schema）：新增 `CREATE TABLE`、多值 `INSERT`、按列聚合与 `SELECT *` 多列输出。
//!
//! 不追求完整 SQL —— 只覆盖本引擎已有的能力（区间聚合 / 时间窗聚合 / 区间取行 / 写入 / 建表），
//! 让用户能用熟悉的写法查数据。支持的语法（关键字大小写不敏感）：
//!
//!   CREATE TABLE <table> (<col>, <col>, ...)              -- 最多 4 个数值列
//!   INSERT INTO <table> VALUES (<ts>, <v1> [, <v2> ...])   -- 列值个数须与表 schema 一致
//!   SELECT * FROM <table> [WHERE <cond>] [ORDER BY ts [ASC|DESC]] [LIMIT <n>] [OFFSET <n>]   -- 输出全部列（列名取 schema）
//!   SELECT LAST_ROW(*) FROM <table> …                        -- 第70轮：最新一行（= SELECT * ORDER BY ts DESC LIMIT 1）
//!   SELECT DISTINCT <col> FROM <table> [WHERE <cond>] [LIMIT <n>] [OFFSET <n>]   -- 第71轮：该列去重后的值（升序）
//!   SELECT <agg>(<col>), ... FROM <table> [WHERE <cond>] [INTERVAL(<dur>)] [LIMIT <n>] [OFFSET <n>]
//!   （第65轮：ORDER BY 只支持 ts 列；OFFSET 跳过前面若干行/桶）
//!
//! - `<agg>`：COUNT / SUM / AVG / MIN / MAX / **FIRST / LAST**（第66轮：最早 / 最晚时间点处的值）
//!   / **STDDEV**（第68轮：总体标准差；带 stddev / first / last 的查询会跳过摘要走逐点）
//!   / **`count(distinct <col>)`**（第71轮：不重复值个数；只有 COUNT 支持 DISTINCT，不支持 INTERVAL）
//!   / **`twa(v)`**（第77轮：时间加权平均 —— Σ v_i·(t_{i+1}−t_i) / (t_last−t_first)；不支持 INTERVAL）；
//!   `<col>` 是列名（`*` 或省略 → 第 0 列；`v`/`value`/`val` 也指第 0 列）
//! - 一个查询里的聚合只能针对同一列（多列请分开查）
//! - `<cond>`：`ts >= A`、`ts > A`、`ts <= B`、`ts < B`、`ts = X`，可用 `AND` 连接；也支持 `ts BETWEEN A AND B`（闭区间）
//! - 第74轮：`<数值列> <比较符> <数字>` 值列过滤（`WHERE v > 100 AND v < 200`）——
//!   同一个数值列最多 4 条 AND；右边是数字才算值列条件（字符串仍是 tag 条件）
//! - 第75轮：`FILL(NONE|NULL|PREV|LINEAR|VALUE, <数>)` 窗口空桶填充（必须配合 INTERVAL）
//! - 第76轮：`SLIDING(<dur>)` 滑动窗口步长（必须配合 INTERVAL，且 `0 < SLIDING <= INTERVAL`）
//! - `<dur>`：`1000`（毫秒）、`500ms`、`10s`、`5m`、`1h`、`1d`
//!
//! 列名 → 列下标的解析在 `cluster/node.zig`（那里能看到表 schema）；本文件只做词法/语法。
//! 解析结果交给 `cluster/node.zig` 执行（路由 → 调引擎 → 拼文本回包）；本文件不碰 I/O。

const std = @import("std");
const engine_mod = @import("engine.zig");

/// 第56轮（多列 schema）：一张表最多的数值列数（跟引擎保持一致，不另写一份常量）
pub const max_cols: usize = engine_mod.max_cols;
/// 第57轮（超级表）：最多几个 tag 列（同引擎）
pub const max_tags: usize = engine_mod.max_tags;

/// 支持的聚合函数（对应 `Engine.Aggregate` 已有的字段）
pub const Agg = enum { count, sum, avg, min, max, first, last, stddev, count_distinct, twa };

pub fn aggName(a: Agg) []const u8 {
    return switch (a) {
        .count => "count",
        .sum => "sum",
        .avg => "avg",
        .min => "min",
        .max => "max",
        .first => "first",
        .last => "last",
        .stddev => "stddev",
        .count_distinct => "count_distinct",
        .twa => "twa",
    };
}

/// SELECT 列表里的一项
pub const Proj = union(enum) {
    /// `SELECT *`（取原始点）
    star,
    /// 聚合函数（第56轮：带列名，node 按表 schema 解成列下标）
    agg: AggProj,
};

/// 第60轮（超级表）：tag 条件的比较方式
pub const TagOp = enum {
    /// `host = 'h1'`
    eq,
    /// `host != 'h1'`
    ne,
    /// `host LIKE 'h%'`（`%` 任意长度、`_` 单字符）
    like,
    /// `host IN ('h1','h2')`
    in_set,
};

/// 第75轮（FILL）：窗口聚合的空桶填充策略（`INTERVAL(...) FILL(...)`）
/// - `none`：不填（默认行为，只输出非空桶）
/// - `null_`：空桶的输出列写 `NULL`
/// - `prev`：用前一个非空桶的值
/// - `linear`：用前后两个非空桶线性插值（缺一端 → `NULL`）
/// - `value`：所有输出列填同一个常数
pub const FillMode = union(enum) {
    none,
    null_,
    value: f64,
    prev,
    linear,
};

/// 第74轮（值列过滤）：`WHERE v > 100` / `mem <= 50` —— 数值列的比较条件（同一个列可多条 AND）
pub const ValCond = struct {
    name: []u8,
    op: engine_mod.Engine.ValOp,
    rhs: f64,
};

/// 第57轮（超级表）：tag 条件 `WHERE host = 'h1'`；第60轮扩展到 `!=` / `LIKE` / `IN`
pub const TagCond = struct {
    name: []u8,
    op: TagOp = .eq,
    /// eq / ne / like：恰好 1 个；in_set：1..N 个
    values: [][]u8,
};

/// 第56轮（多列 schema）：一个聚合投影 —— 函数 + 列名（`col = null` = `*`/未指定）
pub const AggProj = struct {
    fn_: Agg,
    col: ?[]u8 = null,
};

/// 解析好的 SELECT 语句（内存归调用方，用 `deinit` 释放）
pub const Stmt = struct {
    table: []u8,
    projs: []Proj,
    /// 闭区间下界（WHERE 收窄后的结果；null = 未限定）
    since: ?i64 = null,
    /// 闭区间上界；null = 未限定
    until: ?i64 = null,
    /// INTERVAL 窗口（毫秒）；null = 不分窗
    interval_ms: ?i64 = null,
    /// LIMIT（对输出行数生效）
    limit: ?usize = null,
    /// 第65轮：OFFSET（跳过前面多少行 / 桶 / 分组）
    offset: usize = 0,
    /// 第65轮：ORDER BY ts DESC（默认 false = ASC；目前只允许 SELECT * 行查询用 DESC）
    order_desc: bool = false,
    has_star: bool = false,
    /// 第71轮：`SELECT DISTINCT <col>` 的列名（null = 不是 DISTINCT 查询；此时 projs 为空）
    distinct_col: ?[]u8 = null,
    /// 第57轮（超级表）：tag 等值过滤（多个 AND 收窄）
    tag_filters: []TagCond = &.{},
    /// 第74轮（值列过滤）：`WHERE v > 100` 这类数值列条件（同一个数值列、最多 4 条 AND）
    val_filters: []ValCond = &.{},
    /// 第75轮（FILL）：空桶填充策略（只在带 INTERVAL 时有意义；null = 没写 FILL）
    fill: ?FillMode = null,
    /// 第76轮（SLIDING）：滑动窗口步长（毫秒）；null = 不滑动（= INTERVAL 的普通分桶）
    sliding_ms: ?i64 = null,
    /// 第59轮（超级表）：`GROUP BY <tag>[, <tag>…]`（最多 max_tags 个）
    group_bys: [][]u8 = &.{},

    pub fn deinit(self: *Stmt, gpa: std.mem.Allocator) void {
        gpa.free(self.table);
        for (self.projs) |pj| switch (pj) {
            .agg => |ap| if (ap.col) |c| gpa.free(c),
            .star => {},
        };
        gpa.free(self.projs);
        if (self.distinct_col) |dc| gpa.free(dc);
        for (self.tag_filters) |tf| {
            gpa.free(tf.name);
            for (tf.values) |v| gpa.free(v);
            gpa.free(tf.values);
        }
        gpa.free(self.tag_filters);
        for (self.val_filters) |vf| gpa.free(vf.name);
        gpa.free(self.val_filters);
        for (self.group_bys) |g| gpa.free(g);
        gpa.free(self.group_bys);
        self.* = undefined;
    }
};

/// 解析好的 INSERT INTO ... VALUES ... 语句（第56轮：可带多个列值；第57轮：可带 TAGS 子句）
pub const InsertStmt = struct {
    table: []u8,
    ts: i64,
    values: []f64,
    /// 第57轮（超级表）：`INSERT INTO st TAGS ('h1','i1') VALUES (...)` 的 tag 值；null = 没写 TAGS
    tag_values: ?[][]u8 = null,

    pub fn deinit(self: *InsertStmt, gpa: std.mem.Allocator) void {
        gpa.free(self.table);
        gpa.free(self.values);
        if (self.tag_values) |tv| {
            for (tv) |v| gpa.free(v);
            gpa.free(tv);
        }
        self.* = undefined;
    }
};

/// 解析好的 CREATE TABLE ... 语句（第56轮：多列 schema）
pub const CreateStmt = struct {
    table: []u8,
    cols: [][]u8,

    pub fn deinit(self: *CreateStmt, gpa: std.mem.Allocator) void {
        for (self.cols) |c| gpa.free(c);
        gpa.free(self.cols);
        gpa.free(self.table);
        self.* = undefined;
    }
};

/// 第57轮（超级表）：`CREATE STABLE st (c1, c2) TAGS (host, idc)`
pub const CreateStableStmt = struct {
    table: []u8,
    cols: [][]u8,
    tags: [][]u8,

    pub fn deinit(self: *CreateStableStmt, gpa: std.mem.Allocator) void {
        for (self.cols) |c| gpa.free(c);
        gpa.free(self.cols);
        for (self.tags) |g| gpa.free(g);
        gpa.free(self.tags);
        gpa.free(self.table);
        self.* = undefined;
    }
};

/// 解析结果：`fail` 里是 gpa 分配的中文错误信息（调用方负责 free）
pub const Result = union(enum) { ok: Stmt, fail: []u8 };
pub const InsertResult = union(enum) { ok: InsertStmt, fail: []u8 };
pub const CreateResult = union(enum) { ok: CreateStmt, fail: []u8 };
pub const CreateStableResult = union(enum) { ok: CreateStableStmt, fail: []u8 };

// ------------------------- 词法 -------------------------

const TokKind = enum { ident, number, string, star, comma, lparen, rparen, op_ge, op_le, op_gt, op_lt, op_eq, op_ne, bad, end };

const Tok = struct {
    kind: TokKind,
    text: []const u8,
};

const Scanner = struct {
    line: []const u8,
    pos: usize = 0,
    /// 上一个 token 的结束位置（用于 "多读一个 token 再退回去" 的场景，如 WHERE 条件之间的 AND）
    last_end: usize = 0,

    fn skipSpace(self: *Scanner) void {
        while (self.pos < self.line.len) {
            switch (self.line[self.pos]) {
                ' ', '\t', '\r', '\n' => self.pos += 1,
                else => break,
            }
        }
    }

    fn next(self: *Scanner) Tok {
        self.skipSpace();
        if (self.pos >= self.line.len) return .{ .kind = .end, .text = "" };
        const start = self.pos;
        const c = self.line[self.pos];
        switch (c) {
            '*' => {
                self.pos += 1;
                self.last_end = self.pos;
                return .{ .kind = .star, .text = self.line[start..self.pos] };
            },
            ',' => {
                self.pos += 1;
                self.last_end = self.pos;
                return .{ .kind = .comma, .text = self.line[start..self.pos] };
            },
            '(' => {
                self.pos += 1;
                self.last_end = self.pos;
                return .{ .kind = .lparen, .text = self.line[start..self.pos] };
            },
            ')' => {
                self.pos += 1;
                self.last_end = self.pos;
                return .{ .kind = .rparen, .text = self.line[start..self.pos] };
            },
            '>' => {
                if (self.pos + 1 < self.line.len and self.line[self.pos + 1] == '=') self.pos += 2 else self.pos += 1;
                self.last_end = self.pos;
                const two = self.pos - start == 2;
                return .{ .kind = if (two) .op_ge else .op_gt, .text = self.line[start..self.pos] };
            },
            '<' => {
                if (self.pos + 1 < self.line.len and self.line[self.pos + 1] == '=') self.pos += 2 else self.pos += 1;
                self.last_end = self.pos;
                const two = self.pos - start == 2;
                return .{ .kind = if (two) .op_le else .op_lt, .text = self.line[start..self.pos] };
            },
            '=' => {
                self.pos += 1;
                self.last_end = self.pos;
                return .{ .kind = .op_eq, .text = self.line[start..self.pos] };
            },
            '!' => {
                // 第60轮（超级表）：`!=`（单独的 `!` 不合法）
                if (self.pos + 1 < self.line.len and self.line[self.pos + 1] == '=') self.pos += 2 else self.pos += 1;
                self.last_end = self.pos;
                if (self.pos - start == 2) return .{ .kind = .op_ne, .text = self.line[start..self.pos] };
                return .{ .kind = .bad, .text = self.line[start..self.pos] };
            },
            else => {},
        }
        // 数字（可带负号与前导 0；小数用于 INSERT 的 value）
        if (std.ascii.isDigit(c) or (c == '-' and self.pos + 1 < self.line.len and std.ascii.isDigit(self.line[self.pos + 1]))) {
            self.pos += 1;
            while (self.pos < self.line.len and std.ascii.isDigit(self.line[self.pos])) self.pos += 1;
            if (self.pos + 1 < self.line.len and self.line[self.pos] == '.' and std.ascii.isDigit(self.line[self.pos + 1])) {
                self.pos += 1;
                while (self.pos < self.line.len and std.ascii.isDigit(self.line[self.pos])) self.pos += 1;
            }
            self.last_end = self.pos;
            return .{ .kind = .number, .text = self.line[start..self.pos] };
        }
        // 第57轮（超级表）：字符串字面量 'text'（tag 值用）
        if (c == '\'') {
            self.pos += 1;
            const s0 = self.pos;
            while (self.pos < self.line.len and self.line[self.pos] != '\'') self.pos += 1;
            const text = self.line[s0..self.pos];
            if (self.pos >= self.line.len) {
                self.last_end = self.pos;
                return .{ .kind = .bad, .text = text }; // 缺收尾单引号
            }
            self.pos += 1; // 跳过收尾单引号
            self.last_end = self.pos;
            return .{ .kind = .string, .text = text };
        }
        // 标识符（关键字 / 表名 / 列名）
        if (std.ascii.isAlphabetic(c) or c == '_') {
            self.pos += 1;
            while (self.pos < self.line.len and (std.ascii.isAlphanumeric(self.line[self.pos]) or self.line[self.pos] == '_')) self.pos += 1;
            self.last_end = self.pos;
            return .{ .kind = .ident, .text = self.line[start..self.pos] };
        }
        // 其它字符：标成 bad，让上层给出明确报错
        self.pos += 1;
        self.last_end = self.pos;
        return .{ .kind = .bad, .text = self.line[start..self.pos] };
    }

    /// 退回刚读到的 token（下次 next() 会重新从它的起点扫）
    fn unread(self: *Scanner, t: Tok) void {
        if (t.kind == .end) {
            self.pos = self.last_end;
            return;
        }
        self.pos = self.last_end - t.text.len;
    }
};

fn tokText(t: Tok) []const u8 {
    if (t.kind == .end) return "<行尾>";
    if (t.text.len == 0) return "<?>";
    return t.text;
}

fn aggFromName(s: []const u8) ?Agg {
    if (std.ascii.eqlIgnoreCase(s, "count")) return .count;
    if (std.ascii.eqlIgnoreCase(s, "sum")) return .sum;
    if (std.ascii.eqlIgnoreCase(s, "avg")) return .avg;
    if (std.ascii.eqlIgnoreCase(s, "min")) return .min;
    if (std.ascii.eqlIgnoreCase(s, "max")) return .max;
    if (std.ascii.eqlIgnoreCase(s, "first")) return .first; // 第66轮
    if (std.ascii.eqlIgnoreCase(s, "last")) return .last;
    if (std.ascii.eqlIgnoreCase(s, "stddev")) return .stddev; // 第68轮
    if (std.ascii.eqlIgnoreCase(s, "twa")) return .twa; // 第77轮：时间加权平均
    return null;
}

fn isValueCol(s: []const u8) bool {
    return std.ascii.eqlIgnoreCase(s, "v") or std.ascii.eqlIgnoreCase(s, "value") or std.ascii.eqlIgnoreCase(s, "val");
}

/// 解析时间窗（`1000` / `500ms` / `10s` / `5m` / `1h` / `1d`）成毫秒
pub fn parseDurationMs(text: []const u8) ?i64 {
    const s = std.mem.trim(u8, text, " \t");
    if (s.len == 0) return null;
    var i: usize = 0;
    if (s[0] == '+') {
        i = 1;
    }
    if (i >= s.len or !std.ascii.isDigit(s[i])) return null;
    while (i < s.len and std.ascii.isDigit(s[i])) i += 1;
    const n = std.fmt.parseInt(i64, s[0..i], 10) catch return null;
    const unit = std.mem.trim(u8, s[i..], " \t");
    const mult: i64 = if (unit.len == 0 or std.ascii.eqlIgnoreCase(unit, "ms"))
        1
    else if (std.ascii.eqlIgnoreCase(unit, "s"))
        1000
    else if (std.ascii.eqlIgnoreCase(unit, "m"))
        60_000
    else if (std.ascii.eqlIgnoreCase(unit, "h"))
        3_600_000
    else if (std.ascii.eqlIgnoreCase(unit, "d"))
        86_400_000
    else
        return null;
    return std.math.mul(i64, n, mult) catch null;
}

// ------------------------- SELECT -------------------------

/// 解析 `SELECT ...` 语句；语法见文件头注释。语法错误以 `.fail` 返回（不是 error）。
pub fn parseSelect(gpa: std.mem.Allocator, line: []const u8) error{OutOfMemory}!Result {
    var sc = Scanner{ .line = line };
    var projs: std.ArrayList(Proj) = .empty;
    var table: ?[]u8 = null;
    var tag_filters: std.ArrayList(TagCond) = .empty;
    var val_filters: std.ArrayList(ValCond) = .empty; // 第74轮：值列过滤
    var group_bys: std.ArrayList([]u8) = .empty;
    var distinct_col: ?[]u8 = null; // 第71轮：SELECT DISTINCT <col>
    var committed = false;
    defer if (!committed) {
        for (projs.items) |pj| switch (pj) {
            .agg => |ap| if (ap.col) |c| gpa.free(c),
            .star => {},
        };
        projs.deinit(gpa);
        if (distinct_col) |dc| gpa.free(dc);
        if (table) |t| gpa.free(t);
        for (tag_filters.items) |tf| {
            gpa.free(tf.name);
            for (tf.values) |v| gpa.free(v);
            gpa.free(tf.values);
        }
        tag_filters.deinit(gpa);
        for (val_filters.items) |vf| gpa.free(vf.name);
        val_filters.deinit(gpa);
        for (group_bys.items) |g| gpa.free(g);
        group_bys.deinit(gpa);
    };

    const kw = sc.next();
    if (kw.kind != .ident or !std.ascii.eqlIgnoreCase(kw.text, "select"))
        return .{ .fail = try std.fmt.allocPrint(gpa, "需要以 SELECT 开头（实际：{s}）", .{tokText(kw)}) };

    // --- 投影列表 ---
    var has_star = false;
    var has_agg = false;
    var has_last_row = false; // 第70轮：SELECT LAST_ROW(*)
    // 第71轮：SELECT DISTINCT <col> FROM <table> —— 没有聚合投影，投影循环直接跳过
    var projs_done = false;
    {
        const first = sc.next();
        if (first.kind == .ident and std.ascii.eqlIgnoreCase(first.text, "distinct")) {
            const ck = sc.next();
            if (ck.kind != .ident) return .{ .fail = try std.fmt.allocPrint(
                gpa,
                "DISTINCT 后面需要列名（如 SELECT DISTINCT v FROM t）（实际：{s}）",
                .{tokText(ck)},
            ) };
            distinct_col = try gpa.dupe(u8, ck.text);
            const fk = sc.next();
            if (fk.kind != .ident or !std.ascii.eqlIgnoreCase(fk.text, "from")) {
                gpa.free(distinct_col.?);
                distinct_col = null;
                return .{ .fail = try std.fmt.allocPrint(
                    gpa,
                    "SELECT DISTINCT 只支持单列（SELECT DISTINCT <col> FROM <table>）（实际：{s}）",
                    .{tokText(fk)},
                ) };
            }
            const tb = sc.next();
            if (tb.kind != .ident) {
                gpa.free(distinct_col.?);
                distinct_col = null;
                return .{ .fail = try std.fmt.allocPrint(gpa, "FROM 后面需要表名（实际：{s}）", .{tokText(tb)}) };
            }
            table = try gpa.dupe(u8, tb.text);
            projs_done = true;
        } else {
            sc.unread(first);
        }
    }
    while (!projs_done) {
        const t = sc.next();
        if (t.kind == .star) {
            has_star = true;
            try projs.append(gpa, .star);
        } else if (t.kind == .ident and std.ascii.eqlIgnoreCase(t.text, "last_row")) {
            // 第70轮：LAST_ROW(*) —— 最新一行（等价 SELECT * ORDER BY ts DESC LIMIT 1）
            const lp = sc.next();
            if (lp.kind != .lparen) return .{ .fail = try std.fmt.allocPrint(gpa, "LAST_ROW 后面需要括号（实际：{s}）", .{tokText(lp)}) };
            const arg = sc.next();
            if (arg.kind != .star) return .{ .fail = try std.fmt.allocPrint(gpa, "LAST_ROW 只支持 LAST_ROW(*) 写法（实际：{s}）", .{tokText(arg)}) };
            const rp = sc.next();
            if (rp.kind != .rparen) return .{ .fail = try std.fmt.allocPrint(gpa, "LAST_ROW(*) 缺少右括号（实际：{s}）", .{tokText(rp)}) };
            has_star = true;
            has_last_row = true;
            try projs.append(gpa, .star);
        } else if (t.kind == .ident) {
            const a = aggFromName(t.text) orelse return .{ .fail = try std.fmt.allocPrint(
                gpa,
                "SELECT 列表里的 {s} 不认识（支持 * 或聚合函数 count/sum/avg/min/max）",
                .{t.text},
            ) };
            has_agg = true;
            const lp = sc.next();
            if (lp.kind != .lparen) return .{ .fail = try std.fmt.allocPrint(
                gpa,
                "聚合函数 {s} 后面需要括号，如 {s}(*) / {s}(v)（实际：{s}）",
                .{ t.text, t.text, t.text, tokText(lp) },
            ) };
            const arg = sc.next();
            var col_name: ?[]u8 = null;
            var fn_sel: Agg = a;
            if (arg.kind == .ident and std.ascii.eqlIgnoreCase(arg.text, "distinct")) {
                // 第71轮：count(distinct <col>) —— 只有 COUNT 支持 DISTINCT
                if (a != .count) return .{ .fail = try std.fmt.allocPrint(
                    gpa,
                    "只有 count 支持 DISTINCT（如 count(distinct v)）；{s}(distinct …) 不支持",
                    .{t.text},
                ) };
                fn_sel = .count_distinct;
                const carg = sc.next();
                if (carg.kind != .ident) return .{ .fail = try std.fmt.allocPrint(
                    gpa,
                    "count(distinct …) 需要列名（不支持 *）（实际：{s}）",
                    .{tokText(carg)},
                ) };
                col_name = try gpa.dupe(u8, carg.text);
            } else switch (arg.kind) {
                .star => {},
                .ident => col_name = try gpa.dupe(u8, arg.text),
                else => return .{ .fail = try std.fmt.allocPrint(
                    gpa,
                    "聚合函数 {s} 的参数只能是 * 或列名（实际：{s}）",
                    .{ t.text, tokText(arg) },
                ) },
            }
            const rp = sc.next();
            if (rp.kind != .rparen) {
                if (col_name) |c| gpa.free(c);
                return .{ .fail = try std.fmt.allocPrint(
                    gpa,
                    "聚合函数 {s} 缺少右括号（实际：{s}）",
                    .{ t.text, tokText(rp) },
                ) };
            }
            try projs.append(gpa, .{ .agg = .{ .fn_ = fn_sel, .col = col_name } });
        } else {
            return .{ .fail = try std.fmt.allocPrint(
                gpa,
                "SELECT 列表里出现无法识别的内容：{s}（支持 * 或 count(*)/sum(v)/avg(v)/min(v)/max(v)）",
                .{tokText(t)},
            ) };
        }
        const sep = sc.next();
        if (sep.kind == .comma) continue;
        if (sep.kind == .ident and std.ascii.eqlIgnoreCase(sep.text, "from")) break;
        return .{ .fail = try std.fmt.allocPrint(gpa, "SELECT 列表后应是 FROM（实际：{s}）", .{tokText(sep)}) };
    }
    if (has_star and (has_agg or projs.items.len > 1))
        return .{ .fail = try std.fmt.allocPrint(gpa, "SELECT * 不能与其它列/聚合写在一起（要么 SELECT *，要么只写聚合）", .{}) };

    // --- FROM 表名 ---（第71轮：SELECT DISTINCT 已在上面读过表名）
    if (distinct_col == null) {
        const tbl = sc.next();
        if (tbl.kind != .ident) return .{ .fail = try std.fmt.allocPrint(gpa, "FROM 后面需要表名（实际：{s}）", .{tokText(tbl)}) };
        table = try gpa.dupe(u8, tbl.text);
    }

    var stmt = Stmt{ .table = table.?, .projs = &.{}, .has_star = has_star, .distinct_col = distinct_col };

    // --- 子句（WHERE / INTERVAL / LIMIT，可任意顺序） ---
    while (true) {
        const t = sc.next();
        if (t.kind == .end) break;
        if (t.kind != .ident) return .{ .fail = try std.fmt.allocPrint(gpa, "子句无法识别：{s}（支持 WHERE / INTERVAL(...) / LIMIT / OFFSET / ORDER BY ts）", .{tokText(t)}) };
        if (std.ascii.eqlIgnoreCase(t.text, "where")) {
            if (try parseWhere(gpa, &sc, &stmt, &tag_filters, &val_filters)) |msg| return .{ .fail = msg };
            continue;
        }
        if (std.ascii.eqlIgnoreCase(t.text, "group")) {
            // 第59轮（超级表）：GROUP BY <tag>[, <tag>…]（最多 max_tags 个）
            const by = sc.next();
            if (by.kind != .ident or !std.ascii.eqlIgnoreCase(by.text, "by"))
                return .{ .fail = try std.fmt.allocPrint(gpa, "GROUP 后面需要 BY <tag>[, <tag>…]（实际：{s}）", .{tokText(by)}) };
            while (true) {
                const g = sc.next();
                if (g.kind != .ident)
                    return .{ .fail = try std.fmt.allocPrint(gpa, "GROUP BY 后面需要 tag 名（实际：{s}）", .{tokText(g)}) };
                if (group_bys.items.len >= max_tags)
                    return .{ .fail = try std.fmt.allocPrint(gpa, "GROUP BY 里的 tag 太多（最多 {d} 个）", .{max_tags}) };
                try group_bys.append(gpa, try gpa.dupe(u8, g.text));
                const nxt = sc.next();
                if (nxt.kind == .comma) continue;
                sc.unread(nxt);
                break;
            }
            continue;
        }
        if (std.ascii.eqlIgnoreCase(t.text, "interval")) {
            if (try parseInterval(gpa, &sc, &stmt)) |msg| return .{ .fail = msg };
            continue;
        }
        if (std.ascii.eqlIgnoreCase(t.text, "order")) {
            // 第65轮：ORDER BY ts [ASC|DESC]（只认 ts 列）
            const by = sc.next();
            if (by.kind != .ident or !std.ascii.eqlIgnoreCase(by.text, "by"))
                return .{ .fail = try std.fmt.allocPrint(gpa, "ORDER 后面需要 BY ts [ASC|DESC]（实际：{s}）", .{tokText(by)}) };
            const ck = sc.next();
            if (ck.kind != .ident)
                return .{ .fail = try std.fmt.allocPrint(gpa, "ORDER BY 后面需要列名 ts（实际：{s}）", .{tokText(ck)}) };
            if (!std.ascii.eqlIgnoreCase(ck.text, "ts"))
                return .{ .fail = try std.fmt.allocPrint(gpa, "ORDER BY 只支持 ts 列（实际：{s}）", .{ck.text}) };
            const dir = sc.next();
            if (dir.kind == .ident) {
                if (std.ascii.eqlIgnoreCase(dir.text, "desc")) {
                    stmt.order_desc = true;
                } else if (std.ascii.eqlIgnoreCase(dir.text, "asc")) {
                    stmt.order_desc = false;
                } else {
                    return .{ .fail = try std.fmt.allocPrint(gpa, "ORDER BY ts 后面只能是 ASC 或 DESC（实际：{s}）", .{dir.text}) };
                }
            } else {
                sc.unread(dir);
            }
            continue;
        }
        if (std.ascii.eqlIgnoreCase(t.text, "sliding")) {
            // 第76轮：SLIDING(<dur>) —— 滑动窗口步长（必须配合 INTERVAL，且 ≤ INTERVAL）
            const lp = sc.next();
            var text: []const u8 = undefined;
            if (lp.kind == .lparen) {
                const rest = sc.line[sc.pos..];
                const close = std.mem.indexOfScalar(u8, rest, ')') orelse
                    return .{ .fail = try std.fmt.allocPrint(gpa, "SLIDING( 缺少右括号", .{}) };
                text = std.mem.trim(u8, rest[0..close], " \t");
                sc.pos += close + 1;
                sc.last_end = sc.pos;
            } else if (lp.kind == .number) {
                text = lp.text;
            } else {
                return .{ .fail = try std.fmt.allocPrint(gpa, "SLIDING 后面需要 (时长)，如 SLIDING(5s)（实际：{s}）", .{tokText(lp)}) };
            }
            const ms = parseDurationMs(text) orelse
                return .{ .fail = try std.fmt.allocPrint(gpa, "SLIDING 值非法：'{s}'（形如 1000 / 500ms / 10s / 5m / 1h / 1d）", .{text}) };
            if (ms <= 0) return .{ .fail = try std.fmt.allocPrint(gpa, "SLIDING 必须大于 0（收到 '{s}'）", .{text}) };
            stmt.sliding_ms = ms;
            continue;
        }
        if (std.ascii.eqlIgnoreCase(t.text, "fill")) {
            // 第75轮：FILL(NONE|NULL|PREV|LINEAR|VALUE, <数>)
            const lp = sc.next();
            if (lp.kind != .lparen)
                return .{ .fail = try std.fmt.allocPrint(gpa, "FILL 后面需要括号：FILL(NONE) / FILL(NULL) / FILL(PREV) / FILL(LINEAR) / FILL(VALUE, <数>)（实际：{s}）", .{tokText(lp)}) };
            const kt = sc.next();
            if (kt.kind != .ident)
                return .{ .fail = try std.fmt.allocPrint(gpa, "FILL 里需要 NONE / NULL / PREV / LINEAR / VALUE（实际：{s}）", .{tokText(kt)}) };
            var mode: FillMode = undefined;
            if (std.ascii.eqlIgnoreCase(kt.text, "none")) {
                mode = .none;
            } else if (std.ascii.eqlIgnoreCase(kt.text, "null")) {
                mode = .null_;
            } else if (std.ascii.eqlIgnoreCase(kt.text, "prev")) {
                mode = .prev;
            } else if (std.ascii.eqlIgnoreCase(kt.text, "linear")) {
                mode = .linear;
            } else if (std.ascii.eqlIgnoreCase(kt.text, "value")) {
                const comma = sc.next();
                if (comma.kind != .comma)
                    return .{ .fail = try std.fmt.allocPrint(gpa, "FILL(VALUE, <数>) 里 VALUE 后面需要逗号（实际：{s}）", .{tokText(comma)}) };
                const num = sc.next();
                if (num.kind != .number)
                    return .{ .fail = try std.fmt.allocPrint(gpa, "FILL(VALUE, <数>) 里的数非法（实际：{s}）", .{tokText(num)}) };
                const x = std.fmt.parseFloat(f64, num.text) catch |e| return .{ .fail = try std.fmt.allocPrint(
                    gpa,
                    "FILL(VALUE, <数>) 里的数非法：{s}（{s}）",
                    .{ num.text, @errorName(e) },
                ) };
                if (!std.math.isFinite(x))
                    return .{ .fail = try std.fmt.allocPrint(gpa, "FILL(VALUE, <数>) 里的数必须是有限数（实际：{s}）", .{num.text}) };
                mode = .{ .value = x };
            } else {
                return .{ .fail = try std.fmt.allocPrint(gpa, "FILL 只支持 NONE / NULL / PREV / LINEAR / VALUE, <数>（实际：{s}）", .{kt.text}) };
            }
            const rp = sc.next();
            if (rp.kind != .rparen)
                return .{ .fail = try std.fmt.allocPrint(gpa, "FILL(...) 缺少右括号（实际：{s}）", .{tokText(rp)}) };
            stmt.fill = mode;
            continue;
        }
        if (std.ascii.eqlIgnoreCase(t.text, "offset")) {
            // 第65轮：OFFSET <非负整数>
            const n = sc.next();
            if (n.kind != .number) return .{ .fail = try std.fmt.allocPrint(gpa, "OFFSET 后面需要非负整数（实际：{s}）", .{tokText(n)}) };
            const off = std.fmt.parseInt(usize, n.text, 10) catch |e| return .{ .fail = try std.fmt.allocPrint(
                gpa,
                "OFFSET 不是合法非负整数：{s}（{s}）",
                .{ n.text, @errorName(e) },
            ) };
            stmt.offset = off;
            continue;
        }
        if (std.ascii.eqlIgnoreCase(t.text, "limit")) {
            const n = sc.next();
            if (n.kind != .number) return .{ .fail = try std.fmt.allocPrint(gpa, "LIMIT 后面需要正整数（实际：{s}）", .{tokText(n)}) };
            const lim = std.fmt.parseInt(usize, n.text, 10) catch |e| return .{ .fail = try std.fmt.allocPrint(
                gpa,
                "LIMIT 不是合法正整数：{s}（{s}）",
                .{ n.text, @errorName(e) },
            ) };
            if (lim == 0) return .{ .fail = try std.fmt.allocPrint(gpa, "LIMIT 必须大于 0", .{}) };
            stmt.limit = lim;
            continue;
        }
        return .{ .fail = try std.fmt.allocPrint(gpa, "不支持的子句：{s}（支持 WHERE / INTERVAL(...) / LIMIT / OFFSET / ORDER BY ts）", .{t.text}) };
    }
    if (stmt.interval_ms != null and has_star)
        return .{ .fail = try std.fmt.allocPrint(gpa, "INTERVAL 只能和聚合函数一起用（如 SELECT count(*) FROM t INTERVAL(10s)）", .{}) };
    if (stmt.fill != null and stmt.interval_ms == null)
        return .{ .fail = try std.fmt.allocPrint(gpa, "FILL 只能和 INTERVAL 一起用（如 SELECT count(*) FROM t INTERVAL(10s) FILL(PREV)）", .{}) };
    if (stmt.sliding_ms != null and stmt.interval_ms == null)
        return .{ .fail = try std.fmt.allocPrint(gpa, "SLIDING 只能和 INTERVAL 一起用（如 SELECT count(*) FROM t INTERVAL(10s) SLIDING(5s)）", .{}) };
    if (stmt.sliding_ms != null and stmt.interval_ms != null) {
        if (stmt.sliding_ms.? > stmt.interval_ms.?)
            return .{ .fail = try std.fmt.allocPrint(gpa, "SLIDING({d}ms) 不能大于 INTERVAL({d}ms)：滑动步长必须 ≤ 窗口长度", .{ stmt.sliding_ms.?, stmt.interval_ms.? }) };
    }

    stmt.projs = try projs.toOwnedSlice(gpa);
    stmt.tag_filters = try tag_filters.toOwnedSlice(gpa);
    stmt.val_filters = try val_filters.toOwnedSlice(gpa);
    stmt.group_bys = try group_bys.toOwnedSlice(gpa);
    distinct_col = null; // 所有权已交给 stmt
    if (has_last_row) { // 第70轮：LAST_ROW(*) = 最新一行
        stmt.order_desc = true;
        if (stmt.limit == null) stmt.limit = 1;
    }
    committed = true;
    return .{ .ok = stmt };
}

fn narrowSince(stmt: *Stmt, v: i64) void {
    stmt.since = if (stmt.since) |s| @max(s, v) else v;
}

fn narrowUntil(stmt: *Stmt, v: i64) void {
    stmt.until = if (stmt.until) |u| @min(u, v) else v;
}

/// 第60轮（超级表）：解析 tag 条件右侧的值 —— `= / != / LIKE` 取 1 个字符串，
/// `IN` 取 `('a', 'b', …)`。返回非 null = 错误信息（gpa 分配）。
fn parseTagValues(
    gpa: std.mem.Allocator,
    sc: *Scanner,
    tag_name: []const u8,
    opk: TagOp,
    out: *std.ArrayList([]u8),
) error{OutOfMemory}!?[]u8 {
    if (opk == .in_set) {
        const lp = sc.next();
        if (lp.kind != .lparen)
            return try std.fmt.allocPrint(gpa, "tag {s} 的 IN 后面需要括号，如 IN ('h1','h2')（实际：{s}）", .{ tag_name, tokText(lp) });
        while (true) {
            const v = sc.next();
            if (v.kind != .string)
                return try std.fmt.allocPrint(gpa, "IN 列表里需要字符串字面量，如 IN ('h1','h2')（实际：{s}）", .{tokText(v)});
            try out.append(gpa, try gpa.dupe(u8, v.text));
            const sep = sc.next();
            if (sep.kind == .comma) continue;
            if (sep.kind == .rparen) return null;
            return try std.fmt.allocPrint(gpa, "IN 列表里需要逗号或右括号（实际：{s}）", .{tokText(sep)});
        }
    }
    const val = sc.next();
    if (val.kind != .string)
        return try std.fmt.allocPrint(gpa, "tag {s} 的值需要字符串字面量，如 {s} = 'h1'（实际：{s}）", .{ tag_name, tag_name, tokText(val) });
    try out.append(gpa, try gpa.dupe(u8, val.text));
    return null;
}

/// 解析 WHERE 里的条件（可多个 AND）：`ts` 的比较/BETWEEN，或 `tag = '值'`
/// 返回非 null = 错误信息（gpa 分配）。
fn parseWhere(
    gpa: std.mem.Allocator,
    sc: *Scanner,
    stmt: *Stmt,
    tfs: *std.ArrayList(TagCond),
    vfs: *std.ArrayList(ValCond),
) error{OutOfMemory}!?[]u8 {
    while (true) {
        const col = sc.next();
        if (col.kind != .ident)
            return try std.fmt.allocPrint(gpa, "WHERE 需要列名（ts 或 tag 名，实际：{s}）", .{tokText(col)});
        if (!std.ascii.eqlIgnoreCase(col.text, "ts")) {
            // 第57轮（超级表）：tag 等值条件 `WHERE host = 'h1'`
            // 第60轮：扩展 `!=` / `LIKE 'h%'` / `IN ('h1','h2')`
            // 第74轮（值列过滤）：`WHERE v > 100` / `mem <= 50` —— 比较符右边是**数字**就是值列条件，
            // 是字符串就还是 tag 条件（`host = 'h1'`）
            const op = sc.next();
            const vop: ?engine_mod.Engine.ValOp = switch (op.kind) {
                .op_eq => .eq,
                .op_ne => .ne,
                .op_lt => .lt,
                .op_le => .le,
                .op_gt => .gt,
                .op_ge => .ge,
                else => null,
            };
            var cond_done = false;
            if (vop) |vo| {
                const rhs = sc.next();
                if (rhs.kind == .number) {
                    const rv = std.fmt.parseFloat(f64, rhs.text) catch |e| return try std.fmt.allocPrint(
                        gpa,
                        "值列过滤的数值非法：{s}（{s}）",
                        .{ rhs.text, @errorName(e) },
                    );
                    if (!std.math.isFinite(rv)) return try std.fmt.allocPrint(gpa, "值列过滤的数值必须是有限数（实际：{s}）", .{rhs.text});
                    if (vfs.items.len >= engine_mod.Engine.max_val_cmps) return try std.fmt.allocPrint(
                        gpa,
                        "值列过滤条件太多（最多 {d} 个）",
                        .{engine_mod.Engine.max_val_cmps},
                    );
                    const nm = try gpa.dupe(u8, col.text);
                    vfs.append(gpa, .{ .name = nm, .op = vo, .rhs = rv }) catch |e| {
                        gpa.free(nm);
                        return e;
                    };
                    cond_done = true;
                } else if (rhs.kind == .string and (op.kind == .op_eq or op.kind == .op_ne)) {
                    // `host = 'h1'` / `host != 'h1'`（tag 条件）：值已读出来 → 直接建 TagCond。
                    // **不能 sc.unread(rhs)**：unread 用 `last_end - text.len` 回退，
                    // 而字符串 token 的 text 不带引号 → 位置会落进引号里（实测解析失败）
                    const nm = try gpa.dupe(u8, col.text);
                    const vals = try gpa.alloc([]u8, 1);
                    errdefer {
                        gpa.free(nm);
                        gpa.free(vals);
                    }
                    vals[0] = try gpa.dupe(u8, rhs.text);
                    tfs.append(gpa, .{ .name = nm, .op = if (op.kind == .op_eq) .eq else .ne, .values = vals }) catch |e| {
                        gpa.free(vals[0]);
                        gpa.free(vals);
                        gpa.free(nm);
                        return e;
                    };
                    cond_done = true;
                } else {
                    return try std.fmt.allocPrint(
                        gpa,
                        "值列过滤 `{s} {s} <数字>` 右边需要数字（实际：{s}）；tag 条件的值需要字符串字面量（如 {s} = 'h1'），或 LIKE / IN",
                        .{ col.text, op.text, tokText(rhs), col.text },
                    );
                }
            }
            if (cond_done) {
                const nx0 = sc.next();
                if (nx0.kind == .ident and std.ascii.eqlIgnoreCase(nx0.text, "and")) continue;
                sc.unread(nx0);
                break;
            }
            var opk: TagOp = .eq;
            if (op.kind == .op_eq) {
                opk = .eq;
            } else if (op.kind == .op_ne) {
                opk = .ne;
            } else if (op.kind == .ident and std.ascii.eqlIgnoreCase(op.text, "like")) {
                opk = .like;
            } else if (op.kind == .ident and std.ascii.eqlIgnoreCase(op.text, "in")) {
                opk = .in_set;
            } else {
                return try std.fmt.allocPrint(gpa, "非 ts 列（tag {s}）只支持 = / != / LIKE '值' / IN ('值',…)，实际运算符：{s}", .{ col.text, tokText(op) });
            }
            var vals: std.ArrayList([]u8) = .empty;
            errdefer {
                for (vals.items) |v| gpa.free(v);
                vals.deinit(gpa);
            }
            if (try parseTagValues(gpa, sc, col.text, opk, &vals)) |msg| {
                for (vals.items) |v| gpa.free(v);
                vals.deinit(gpa);
                return msg;
            }
            const nm = try gpa.dupe(u8, col.text);
            const owned_vals = try vals.toOwnedSlice(gpa);
            tfs.append(gpa, .{ .name = nm, .op = opk, .values = owned_vals }) catch |e| {
                gpa.free(nm);
                for (owned_vals) |v| gpa.free(v);
                gpa.free(owned_vals);
                return e;
            };
        } else {
            const op = sc.next();
            if (op.kind == .ident and std.ascii.eqlIgnoreCase(op.text, "between")) {
                const a = sc.next();
                const and_tok = sc.next();
                const b = sc.next();
                if (a.kind != .number or b.kind != .number or and_tok.kind != .ident or !std.ascii.eqlIgnoreCase(and_tok.text, "and"))
                    return try std.fmt.allocPrint(gpa, "BETWEEN 语法应为 ts BETWEEN <a> AND <b>（实际：{s} {s} {s}）", .{ tokText(a), tokText(and_tok), tokText(b) });
                const av = std.fmt.parseInt(i64, a.text, 10) catch |e| return try std.fmt.allocPrint(gpa, "BETWEEN 下界不是整数：{s}（{s}）", .{ a.text, @errorName(e) });
                const bv = std.fmt.parseInt(i64, b.text, 10) catch |e| return try std.fmt.allocPrint(gpa, "BETWEEN 上界不是整数：{s}（{s}）", .{ b.text, @errorName(e) });
                if (av > bv) return try std.fmt.allocPrint(gpa, "BETWEEN 范围倒挂：{d} > {d}", .{ av, bv });
                narrowSince(stmt, av);
                narrowUntil(stmt, bv);
            } else {
                if (op.kind != .op_ge and op.kind != .op_gt and op.kind != .op_le and op.kind != .op_lt and op.kind != .op_eq)
                    return try std.fmt.allocPrint(gpa, "WHERE ts 后面需要比较符（>= <= > < =）或 BETWEEN（实际：{s}）", .{tokText(op)});
                const num = sc.next();
                if (num.kind != .number) return try std.fmt.allocPrint(gpa, "比较符 {s} 后面需要数字（实际：{s}）", .{ op.text, tokText(num) });
                const v = std.fmt.parseInt(i64, num.text, 10) catch |e| return try std.fmt.allocPrint(gpa, "时间戳不是整数：{s}（{s}）", .{ num.text, @errorName(e) });
                switch (op.kind) {
                    .op_ge => narrowSince(stmt, v),
                    .op_gt => {
                        const vv = std.math.add(i64, v, 1) catch return try std.fmt.allocPrint(gpa, "ts > {d} 溢出（时间戳上限）", .{v});
                        narrowSince(stmt, vv);
                    },
                    .op_le => narrowUntil(stmt, v),
                    .op_lt => {
                        const vv = std.math.sub(i64, v, 1) catch return try std.fmt.allocPrint(gpa, "ts < {d} 溢出（时间戳下限）", .{v});
                        narrowUntil(stmt, vv);
                    },
                    .op_eq => {
                        narrowSince(stmt, v);
                        narrowUntil(stmt, v);
                    },
                    else => unreachable,
                }
            }
        }
        const nx = sc.next();
        if (nx.kind == .ident and std.ascii.eqlIgnoreCase(nx.text, "and")) continue;
        sc.unread(nx);
        break;
    }
    return null;
}

/// 解析 `INTERVAL(<dur>)` 或 `INTERVAL <毫秒>`。返回非 null = 错误信息。
fn parseInterval(gpa: std.mem.Allocator, sc: *Scanner, stmt: *Stmt) error{OutOfMemory}!?[]u8 {
    const t = sc.next();
    var text: []const u8 = undefined;
    if (t.kind == .lparen) {
        const rest = sc.line[sc.pos..];
        const close = std.mem.indexOfScalar(u8, rest, ')') orelse
            return try std.fmt.allocPrint(gpa, "INTERVAL( 缺少右括号", .{});
        text = std.mem.trim(u8, rest[0..close], " \t");
        sc.pos += close + 1;
        sc.last_end = sc.pos;
    } else if (t.kind == .number) {
        text = t.text; // 不带括号时只接受纯毫秒数
    } else {
        return try std.fmt.allocPrint(gpa, "INTERVAL 后面需要 (时长)，如 INTERVAL(10s) / INTERVAL(500ms)（实际：{s}）", .{tokText(t)});
    }
    const ms = parseDurationMs(text) orelse
        return try std.fmt.allocPrint(gpa, "INTERVAL 值非法：'{s}'（形如 1000 / 500ms / 10s / 5m / 1h / 1d）", .{text});
    if (ms <= 0) return try std.fmt.allocPrint(gpa, "INTERVAL 必须大于 0（收到 '{s}'）", .{text});
    stmt.interval_ms = ms;
    return null;
}

// ------------------------- INSERT -------------------------

/// 解析 `INSERT INTO <table> VALUES (<ts>, <v1> [, <v2> ...])`（一次一行，最多 max_cols 个列值）
pub fn parseInsert(gpa: std.mem.Allocator, line: []const u8) error{OutOfMemory}!InsertResult {
    var sc = Scanner{ .line = line };
    var vals: std.ArrayList(f64) = .empty;
    var tag_vals: std.ArrayList([]u8) = .empty;
    var committed = false;
    defer if (!committed) {
        vals.deinit(gpa);
        for (tag_vals.items) |tv| gpa.free(tv);
        tag_vals.deinit(gpa);
    };

    const kw = sc.next();
    if (kw.kind != .ident or !std.ascii.eqlIgnoreCase(kw.text, "insert"))
        return .{ .fail = try std.fmt.allocPrint(gpa, "需要以 INSERT 开头（实际：{s}）", .{tokText(kw)}) };
    const into = sc.next();
    if (into.kind != .ident or !std.ascii.eqlIgnoreCase(into.text, "into"))
        return .{ .fail = try std.fmt.allocPrint(gpa, "INSERT 后面需要 INTO（实际：{s}）", .{tokText(into)}) };
    const tbl = sc.next();
    if (tbl.kind != .ident) return .{ .fail = try std.fmt.allocPrint(gpa, "INSERT INTO 后面需要表名（实际：{s}）", .{tokText(tbl)}) };
    // 第57轮（超级表）：可选 TAGS ('h1', 'i1') 子句（写在 VALUES 之前）
    var vals_kw: Tok = undefined;
    {
        const after_tbl = sc.next();
        if (after_tbl.kind == .ident and std.ascii.eqlIgnoreCase(after_tbl.text, "tags")) {
            const lp2 = sc.next();
            if (lp2.kind != .lparen)
                return .{ .fail = try std.fmt.allocPrint(gpa, "TAGS 后面需要 ( 'tag值', ... )（实际：{s}）", .{tokText(lp2)}) };
            while (true) {
                const st = sc.next();
                if (st.kind == .rparen) {
                    if (tag_vals.items.len == 0)
                        return .{ .fail = try std.fmt.allocPrint(gpa, "TAGS 里至少需要一个 tag 值（如 TAGS ('h1')）", .{}) };
                    break;
                }
                if (st.kind != .string)
                    return .{ .fail = try std.fmt.allocPrint(gpa, "TAGS 里需要字符串字面量（如 'h1'，实际：{s}）", .{tokText(st)}) };
                if (tag_vals.items.len + 1 > max_tags)
                    return .{ .fail = try std.fmt.allocPrint(gpa, "TAGS 最多 {d} 个", .{max_tags}) };
                try tag_vals.append(gpa, try gpa.dupe(u8, st.text));
                const sep2 = sc.next();
                if (sep2.kind == .comma) continue;
                if (sep2.kind == .rparen) break;
                return .{ .fail = try std.fmt.allocPrint(gpa, "TAGS 的值之间需要逗号或右括号（实际：{s}）", .{tokText(sep2)}) };
            }
            vals_kw = sc.next();
        } else {
            vals_kw = after_tbl;
        }
    }
    if (vals_kw.kind != .ident or !std.ascii.eqlIgnoreCase(vals_kw.text, "values"))
        return .{ .fail = try std.fmt.allocPrint(gpa, "表名 {s} 后面需要 VALUES (...)（实际：{s}）", .{ tbl.text, tokText(vals_kw) }) };
    const lp = sc.next();
    if (lp.kind != .lparen) return .{ .fail = try std.fmt.allocPrint(gpa, "VALUES 后面需要左括号（实际：{s}）", .{tokText(lp)}) };
    const ts_tok = sc.next();
    if (ts_tok.kind != .number)
        return .{ .fail = try std.fmt.allocPrint(gpa, "VALUES 需要 (ts, 值, ...) 形式，第一个是时间戳整数（实际：{s}）", .{tokText(ts_tok)}) };
    const ts = std.fmt.parseInt(i64, ts_tok.text, 10) catch |e|
        return .{ .fail = try std.fmt.allocPrint(gpa, "时间戳不是整数：{s}（{s}）", .{ ts_tok.text, @errorName(e) }) };

    while (true) {
        const sep = sc.next();
        if (sep.kind == .rparen) break;
        if (sep.kind != .comma)
            return .{ .fail = try std.fmt.allocPrint(gpa, "VALUES 需要 (ts, 值, ...)，列值之间/末尾应是逗号或右括号（实际：{s}）", .{tokText(sep)}) };
        const vt = sc.next();
        if (vt.kind != .number)
            return .{ .fail = try std.fmt.allocPrint(gpa, "VALUES 需要数值（第 {d} 个列值实际是：{s}）", .{ vals.items.len + 1, tokText(vt) }) };
        const v = std.fmt.parseFloat(f64, vt.text) catch |e|
            return .{ .fail = try std.fmt.allocPrint(gpa, "数值解析失败：{s}（{s}）", .{ vt.text, @errorName(e) }) };
        if (!std.math.isFinite(v))
            return .{ .fail = try std.fmt.allocPrint(gpa, "数值必须是有限数（收到 {s}）", .{vt.text}) };
        if (vals.items.len + 1 > max_cols)
            return .{ .fail = try std.fmt.allocPrint(gpa, "一行最多 {d} 个列值（多了不支持）", .{max_cols}) };
        try vals.append(gpa, v);
    }
    if (vals.items.len == 0)
        return .{ .fail = try std.fmt.allocPrint(gpa, "VALUES 需要至少一个列值，如 VALUES (1700000000000, 1.5)", .{}) };
    const nx = sc.next();
    if (nx.kind != .end)
        return .{ .fail = try std.fmt.allocPrint(gpa, "VALUES 之后有多余内容：{s}（一次只支持一行）", .{tokText(nx)}) };
    const table = try gpa.dupe(u8, tbl.text);
    const values = try vals.toOwnedSlice(gpa);
    const tvs: ?[][]u8 = if (tag_vals.items.len > 0) try tag_vals.toOwnedSlice(gpa) else null;
    committed = true;
    return .{ .ok = .{ .table = table, .ts = ts, .values = values, .tag_values = tvs } };
}

// ------------------------- CREATE TABLE -------------------------

/// 第56轮（多列 schema）：解析 `CREATE TABLE <name> (<col>, <col>, ...)`（1..max_cols 个数值列）
pub fn parseCreateTable(gpa: std.mem.Allocator, line: []const u8) error{OutOfMemory}!CreateResult {
    var sc = Scanner{ .line = line };
    var cols: std.ArrayList([]u8) = .empty;
    var committed = false;
    defer if (!committed) {
        for (cols.items) |c| gpa.free(c);
        cols.deinit(gpa);
    };

    const kw = sc.next();
    if (kw.kind != .ident or !std.ascii.eqlIgnoreCase(kw.text, "create"))
        return .{ .fail = try std.fmt.allocPrint(gpa, "需要以 CREATE 开头（实际：{s}）", .{tokText(kw)}) };
    const tbl_kw = sc.next();
    if (tbl_kw.kind != .ident or !std.ascii.eqlIgnoreCase(tbl_kw.text, "table"))
        return .{ .fail = try std.fmt.allocPrint(gpa, "CREATE 后面需要 TABLE（实际：{s}）", .{tokText(tbl_kw)}) };
    const name_tok = sc.next();
    if (name_tok.kind != .ident)
        return .{ .fail = try std.fmt.allocPrint(gpa, "CREATE TABLE 后面需要表名（实际：{s}）", .{tokText(name_tok)}) };
    if (name_tok.text.len > engine_mod.max_table_name)
        return .{ .fail = try std.fmt.allocPrint(gpa, "表名太长：{d} 字节（上限 {d}）", .{ name_tok.text.len, engine_mod.max_table_name }) };
    const lp = sc.next();
    if (lp.kind != .lparen)
        return .{ .fail = try std.fmt.allocPrint(gpa, "表名 {s} 后面需要 (列名, ...)（实际：{s}）", .{ name_tok.text, tokText(lp) }) };

    const first = sc.next();
    if (first.kind == .rparen)
        return .{ .fail = try std.fmt.allocPrint(gpa, "至少需要一个列名，如 CREATE TABLE t (v)", .{}) };
    var tok = first;
    while (true) {
        if (tok.kind != .ident)
            return .{ .fail = try std.fmt.allocPrint(gpa, "列名需要是标识符（实际：{s}）", .{tokText(tok)}) };
        if (tok.text.len > engine_mod.max_col_name)
            return .{ .fail = try std.fmt.allocPrint(gpa, "列名 {s} 太长（{d} > {d} 字节）", .{ tok.text, tok.text.len, engine_mod.max_col_name }) };
        for (cols.items) |c| {
            if (std.ascii.eqlIgnoreCase(c, tok.text))
                return .{ .fail = try std.fmt.allocPrint(gpa, "列名重复：{s}", .{tok.text}) };
        }
        if (cols.items.len + 1 > max_cols)
            return .{ .fail = try std.fmt.allocPrint(gpa, "一张表最多 {d} 个列（当前已 {d} 个）", .{ max_cols, cols.items.len }) };
        try cols.append(gpa, try gpa.dupe(u8, tok.text));
        const sep = sc.next();
        if (sep.kind == .comma) {
            tok = sc.next();
            continue;
        }
        if (sep.kind == .rparen) break;
        return .{ .fail = try std.fmt.allocPrint(gpa, "列名之间需要逗号或右括号（实际：{s}）", .{tokText(sep)}) };
    }
    const nx = sc.next();
    if (nx.kind != .end)
        return .{ .fail = try std.fmt.allocPrint(gpa, "建表语句后面有多余内容：{s}", .{tokText(nx)}) };

    const table = try gpa.dupe(u8, name_tok.text);
    const slice = try cols.toOwnedSlice(gpa);
    committed = true;
    return .{ .ok = .{ .table = table, .cols = slice } };
}

/// 第57轮（超级表）：解析 `CREATE STABLE <name> (<col>, ...) TAGS (<tag>, ...)`
pub fn parseCreateStable(gpa: std.mem.Allocator, line: []const u8) error{OutOfMemory}!CreateStableResult {
    var sc = Scanner{ .line = line };
    var cols: std.ArrayList([]u8) = .empty;
    var tags: std.ArrayList([]u8) = .empty;
    var committed = false;
    defer if (!committed) {
        for (cols.items) |c| gpa.free(c);
        cols.deinit(gpa);
        for (tags.items) |g| gpa.free(g);
        tags.deinit(gpa);
    };

    const kw = sc.next();
    if (kw.kind != .ident or !std.ascii.eqlIgnoreCase(kw.text, "create"))
        return .{ .fail = try std.fmt.allocPrint(gpa, "需要以 CREATE 开头（实际：{s}）", .{tokText(kw)}) };
    const kw2 = sc.next();
    if (kw2.kind != .ident or !std.ascii.eqlIgnoreCase(kw2.text, "stable"))
        return .{ .fail = try std.fmt.allocPrint(gpa, "CREATE 后面需要 STABLE（实际：{s}）", .{tokText(kw2)}) };
    const name_tok = sc.next();
    if (name_tok.kind != .ident)
        return .{ .fail = try std.fmt.allocPrint(gpa, "CREATE STABLE 后面需要超级表名（实际：{s}）", .{tokText(name_tok)}) };
    if (name_tok.text.len > engine_mod.max_table_name)
        return .{ .fail = try std.fmt.allocPrint(gpa, "超级表名太长：{d} 字节（上限 {d}）", .{ name_tok.text.len, engine_mod.max_table_name }) };
    const lp = sc.next();
    if (lp.kind != .lparen)
        return .{ .fail = try std.fmt.allocPrint(gpa, "超级表名 {s} 后面需要 (列名, ...)（实际：{s}）", .{ name_tok.text, tokText(lp) }) };

    // 列名列表
    var tok = sc.next();
    if (tok.kind == .rparen)
        return .{ .fail = try std.fmt.allocPrint(gpa, "至少需要一个列名，如 CREATE STABLE st (v) TAGS (host)", .{}) };
    while (true) {
        if (tok.kind != .ident)
            return .{ .fail = try std.fmt.allocPrint(gpa, "列名需要是标识符（实际：{s}）", .{tokText(tok)}) };
        if (tok.text.len > engine_mod.max_col_name)
            return .{ .fail = try std.fmt.allocPrint(gpa, "列名 {s} 太长（上限 {d} 字节）", .{ tok.text, engine_mod.max_col_name }) };
        for (cols.items) |c| {
            if (std.ascii.eqlIgnoreCase(c, tok.text))
                return .{ .fail = try std.fmt.allocPrint(gpa, "列名重复：{s}", .{tok.text}) };
        }
        if (cols.items.len + 1 > max_cols)
            return .{ .fail = try std.fmt.allocPrint(gpa, "一张超级表最多 {d} 个列", .{max_cols}) };
        try cols.append(gpa, try gpa.dupe(u8, tok.text));
        const sep = sc.next();
        if (sep.kind == .comma) {
            tok = sc.next();
            continue;
        }
        if (sep.kind == .rparen) break;
        return .{ .fail = try std.fmt.allocPrint(gpa, "列名之间需要逗号或右括号（实际：{s}）", .{tokText(sep)}) };
    }

    // TAGS (tag1, tag2, ...)
    const tkw = sc.next();
    if (tkw.kind != .ident or !std.ascii.eqlIgnoreCase(tkw.text, "tags"))
        return .{ .fail = try std.fmt.allocPrint(gpa, "列定义后面需要 TAGS (tag名, ...)（实际：{s}）", .{tokText(tkw)}) };
    const tp = sc.next();
    if (tp.kind != .lparen)
        return .{ .fail = try std.fmt.allocPrint(gpa, "TAGS 后面需要 (tag名, ...)（实际：{s}）", .{tokText(tp)}) };
    while (true) {
        const g = sc.next();
        if (g.kind == .rparen) break;
        if (g.kind != .ident)
            return .{ .fail = try std.fmt.allocPrint(gpa, "tag 名需要是标识符（实际：{s}）", .{tokText(g)}) };
        if (g.text.len > engine_mod.max_tag_len)
            return .{ .fail = try std.fmt.allocPrint(gpa, "tag 名 {s} 太长（上限 {d} 字节）", .{ g.text, engine_mod.max_tag_len }) };
        for (tags.items) |x| {
            if (std.ascii.eqlIgnoreCase(x, g.text))
                return .{ .fail = try std.fmt.allocPrint(gpa, "tag 名重复：{s}", .{g.text}) };
        }
        if (tags.items.len + 1 > max_tags)
            return .{ .fail = try std.fmt.allocPrint(gpa, "超级表最多 {d} 个 tag", .{max_tags}) };
        try tags.append(gpa, try gpa.dupe(u8, g.text));
        const sep = sc.next();
        if (sep.kind == .comma) continue;
        if (sep.kind == .rparen) break;
        return .{ .fail = try std.fmt.allocPrint(gpa, "tag 名之间需要逗号或右括号（实际：{s}）", .{tokText(sep)}) };
    }
    const nx = sc.next();
    if (nx.kind != .end)
        return .{ .fail = try std.fmt.allocPrint(gpa, "建超级表语句后面有多余内容：{s}", .{tokText(nx)}) };
    if (tags.items.len == 0)
        return .{ .fail = try std.fmt.allocPrint(gpa, "TAGS 里至少需要一个 tag 名（没有 tag 请用 CREATE TABLE）", .{}) };

    const table = try gpa.dupe(u8, name_tok.text);
    const col_slice = try cols.toOwnedSlice(gpa);
    const tag_slice = try tags.toOwnedSlice(gpa);
    committed = true;
    return .{ .ok = .{ .table = table, .cols = col_slice, .tags = tag_slice } };
}

// ------------------------- 测试 -------------------------

test "SQL 解析：SELECT * / 聚合 / WHERE / INTERVAL / LIMIT 正常解析" {
    const gpa = std.testing.allocator;

    // 1) SELECT * + WHERE + LIMIT
    {
        var r = try parseSelect(gpa, "SELECT * FROM s1 WHERE ts >= 100 AND ts <= 900 LIMIT 5");
        switch (r) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*s| {
                defer s.deinit(gpa);
                try std.testing.expectEqualStrings("s1", s.table);
                try std.testing.expectEqual(@as(usize, 1), s.projs.len);
                try std.testing.expectEqual(Proj.star, s.projs[0]);
                try std.testing.expect(s.has_star);
                try std.testing.expectEqual(@as(?i64, 100), s.since);
                try std.testing.expectEqual(@as(?i64, 900), s.until);
                try std.testing.expectEqual(@as(?usize, 5), s.limit);
                try std.testing.expect(s.interval_ms == null);
            },
        }
    }

    // 2) 聚合 + INTERVAL + 关键字大小写混写
    {
        var r = try parseSelect(gpa, "select COUNT(*), sum(v), Avg(value) from s2 where ts BETWEEN 10 AND 20 interval(10s)");
        switch (r) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*s| {
                defer s.deinit(gpa);
                try std.testing.expectEqualStrings("s2", s.table);
                try std.testing.expectEqual(@as(usize, 3), s.projs.len);
                try std.testing.expectEqual(Agg.count, s.projs[0].agg.fn_);
                try std.testing.expectEqual(Agg.sum, s.projs[1].agg.fn_);
                try std.testing.expectEqual(Agg.avg, s.projs[2].agg.fn_);
                // 第56轮（多列）：聚合带列名（value → 列名保留原大小写）
                try std.testing.expect(s.projs[0].agg.col == null); // count(*)
                try std.testing.expectEqualStrings("v", s.projs[1].agg.col.?);
                try std.testing.expectEqualStrings("value", s.projs[2].agg.col.?);
                try std.testing.expect(!s.has_star);
                try std.testing.expectEqual(@as(?i64, 10), s.since);
                try std.testing.expectEqual(@as(?i64, 20), s.until);
                try std.testing.expectEqual(@as(?i64, 10_000), s.interval_ms);
            },
        }
    }

    // 3) 严格不等号：ts > 100 AND ts < 200 → 闭区间 [101, 199]
    {
        var r = try parseSelect(gpa, "SELECT min(v), max(v) FROM s3 WHERE ts > 100 AND ts < 200");
        switch (r) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*s| {
                defer s.deinit(gpa);
                try std.testing.expectEqual(@as(?i64, 101), s.since);
                try std.testing.expectEqual(@as(?i64, 199), s.until);
                try std.testing.expectEqual(Agg.min, s.projs[0].agg.fn_);
                try std.testing.expectEqual(Agg.max, s.projs[1].agg.fn_);
            },
        }
    }

    // 4) 无 WHERE / INTERVAL 写法 / 只看时间窗不写列名时也支持 INTERVAL 1000（毫秒）
    {
        var r = try parseSelect(gpa, "SELECT count(*) FROM s4 INTERVAL 1000 LIMIT 2");
        switch (r) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*s| {
                defer s.deinit(gpa);
                try std.testing.expect(s.since == null and s.until == null);
                try std.testing.expectEqual(@as(?i64, 1000), s.interval_ms);
                try std.testing.expectEqual(@as(?usize, 2), s.limit);
            },
        }
    }

    // 4a) 第66轮：first / last 聚合函数
    {
        var r = try parseSelect(gpa, "SELECT first(v), last(value) FROM s6 WHERE ts >= 0");
        switch (r) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*s| {
                defer s.deinit(gpa);
                try std.testing.expectEqual(@as(usize, 2), s.projs.len);
                try std.testing.expectEqual(Agg.first, s.projs[0].agg.fn_);
                try std.testing.expectEqualStrings("v", s.projs[0].agg.col.?);
                try std.testing.expectEqual(Agg.last, s.projs[1].agg.fn_);
                try std.testing.expectEqualStrings("value", s.projs[1].agg.col.?);
                try std.testing.expectEqual(@as(?i64, 0), s.since);
            },
        }
    }

    // 4a1) 第70轮：LAST_ROW(*)
    {
        var r = try parseSelect(gpa, "SELECT LAST_ROW(*) FROM s8 WHERE ts >= 0");
        switch (r) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*st| {
                defer st.deinit(gpa);
                try std.testing.expect(st.has_star);
                try std.testing.expect(st.order_desc);
                try std.testing.expectEqual(@as(?usize, 1), st.limit);
                try std.testing.expectEqual(@as(?i64, 0), st.since);
            },
        }
        var r2 = try parseSelect(gpa, "SELECT last_row(*) FROM s8 LIMIT 5");
        switch (r2) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*st| {
                defer st.deinit(gpa);
                try std.testing.expectEqual(@as(?usize, 5), st.limit); // 显式 LIMIT 不被覆盖
            },
        }
    }

    // 4a3) 第71轮：count(distinct <col>) 与 SELECT DISTINCT <col>
    {
        var r = try parseSelect(gpa, "SELECT count(distinct v) FROM s7 WHERE ts >= 1");
        switch (r) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*st| {
                defer st.deinit(gpa);
                try std.testing.expectEqual(Agg.count_distinct, st.projs[0].agg.fn_);
                try std.testing.expectEqualStrings("v", st.projs[0].agg.col.?);
                try std.testing.expectEqual(@as(?i64, 1), st.since);
            },
        }
        var r2 = try parseSelect(gpa, "select distinct v from s7 where ts between 0 and 100 limit 5 offset 1");
        switch (r2) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*st| {
                defer st.deinit(gpa);
                try std.testing.expectEqualStrings("s7", st.table);
                try std.testing.expectEqualStrings("v", st.distinct_col.?);
                try std.testing.expect(!st.has_star);
                try std.testing.expectEqual(@as(usize, 0), st.projs.len);
                try std.testing.expectEqual(@as(?i64, 0), st.since);
                try std.testing.expectEqual(@as(?i64, 100), st.until);
                try std.testing.expectEqual(@as(?usize, 5), st.limit);
                try std.testing.expectEqual(@as(usize, 1), st.offset);
            },
        }
    }

    // 4a2) 第68轮：stddev 聚合函数
    {
        var r = try parseSelect(gpa, "SELECT stddev(v), count(*) FROM s7");
        switch (r) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*st| {
                defer st.deinit(gpa);
                try std.testing.expectEqual(Agg.stddev, st.projs[0].agg.fn_);
                try std.testing.expectEqual(Agg.count, st.projs[1].agg.fn_);
            },
        }
    }

    // 4a7) 第77轮：twa 聚合函数
    {
        var r = try parseSelect(gpa, "SELECT twa(v), avg(v) FROM s7 WHERE ts >= 1");
        switch (r) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*st| {
                defer st.deinit(gpa);
                try std.testing.expectEqual(Agg.twa, st.projs[0].agg.fn_);
                try std.testing.expectEqualStrings("v", st.projs[0].agg.col.?);
                try std.testing.expectEqual(Agg.avg, st.projs[1].agg.fn_);
            },
        }
    }

    // 4a6) 第76轮：SLIDING
    {
        var r = try parseSelect(gpa, "SELECT count(*) FROM s7 INTERVAL(10s) SLIDING(5s)");
        switch (r) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*st| {
                defer st.deinit(gpa);
                try std.testing.expectEqual(@as(?i64, 10_000), st.interval_ms);
                try std.testing.expectEqual(@as(?i64, 5_000), st.sliding_ms);
            },
        }
        var r2 = try parseSelect(gpa, "SELECT sum(v) FROM s7 INTERVAL(1m) SLIDING 30000 FILL(PREV)");
        switch (r2) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*st| {
                defer st.deinit(gpa);
                try std.testing.expectEqual(@as(?i64, 30_000), st.sliding_ms); // 不带括号的纯毫秒数
                try std.testing.expect(st.fill.? == .prev);
            },
        }
    }

    // 4a5) 第75轮：FILL
    {
        var r = try parseSelect(gpa, "SELECT count(*) FROM s7 INTERVAL(10s) FILL(PREV)");
        switch (r) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*st| {
                defer st.deinit(gpa);
                try std.testing.expect(st.fill != null);
                try std.testing.expect(st.fill.? == .prev);
            },
        }
        var r2 = try parseSelect(gpa, "SELECT count(*) FROM s7 INTERVAL(10s) FILL(VALUE, -1.5) LIMIT 3");
        switch (r2) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*st| {
                defer st.deinit(gpa);
                try std.testing.expectEqual(@as(f64, -1.5), st.fill.?.value);
                try std.testing.expectEqual(@as(?usize, 3), st.limit);
            },
        }
        var r3 = try parseSelect(gpa, "SELECT sum(v) FROM s7 INTERVAL(10s) FILL(LINEAR)");
        switch (r3) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*st| {
                defer st.deinit(gpa);
                try std.testing.expect(st.fill.? == .linear);
            },
        }
        var r4 = try parseSelect(gpa, "SELECT sum(v) FROM s7 INTERVAL(10s) FILL(NULL)");
        switch (r4) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*st| {
                defer st.deinit(gpa);
                try std.testing.expect(st.fill.? == .null_);
            },
        }
    }

    // 4a4) 第74轮：值列过滤 `WHERE v > 2.5 AND v <= 100`
    {
        var r = try parseSelect(gpa, "SELECT count(*) FROM s7 WHERE ts >= 1 AND v > 2.5 AND v <= 100");
        switch (r) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*st| {
                defer st.deinit(gpa);
                try std.testing.expectEqual(@as(usize, 2), st.val_filters.len);
                try std.testing.expectEqualStrings("v", st.val_filters[0].name);
                try std.testing.expectEqual(@as(f64, 2.5), st.val_filters[0].rhs);
                try std.testing.expectEqual(@as(f64, 100.0), st.val_filters[1].rhs);
                try std.testing.expectEqual(@as(?i64, 1), st.since);
            },
        }
        // tag 条件（字符串）与值列条件（数字）可同时出现
        var r2 = try parseSelect(gpa, "SELECT count(*) FROM st WHERE host = 'h1' AND cpu >= 50");
        switch (r2) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*st| {
                defer st.deinit(gpa);
                try std.testing.expectEqual(@as(usize, 1), st.tag_filters.len);
                try std.testing.expectEqual(@as(usize, 1), st.val_filters.len);
                try std.testing.expectEqualStrings("cpu", st.val_filters[0].name);
            },
        }
    }

    // 4b) 第65轮：ORDER BY ts [ASC|DESC] + OFFSET
    {
        var r = try parseSelect(gpa, "SELECT * FROM s5 WHERE ts >= 1 ORDER BY ts DESC LIMIT 3 OFFSET 2");
        switch (r) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*s| {
                defer s.deinit(gpa);
                try std.testing.expect(s.order_desc);
                try std.testing.expectEqual(@as(?usize, 3), s.limit);
                try std.testing.expectEqual(@as(usize, 2), s.offset);
                try std.testing.expectEqual(@as(?i64, 1), s.since);
            },
        }
        var r2 = try parseSelect(gpa, "SELECT * FROM s5 ORDER BY ts");
        switch (r2) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*s| {
                defer s.deinit(gpa);
                try std.testing.expect(!s.order_desc); // 默认升序
                try std.testing.expectEqual(@as(usize, 0), s.offset);
            },
        }
        var r3 = try parseSelect(gpa, "SELECT * FROM s5 ORDER BY ts asc OFFSET 0");
        switch (r3) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*s| {
                defer s.deinit(gpa);
                try std.testing.expect(!s.order_desc);
                try std.testing.expectEqual(@as(usize, 0), s.offset);
            },
        }
    }

    // 5) 时长单位
    try std.testing.expectEqual(@as(?i64, 500), parseDurationMs("500"));
    try std.testing.expectEqual(@as(?i64, 500), parseDurationMs("500ms"));
    try std.testing.expectEqual(@as(?i64, 60_000), parseDurationMs("60s"));
    try std.testing.expectEqual(@as(?i64, 300_000), parseDurationMs("5m"));
    try std.testing.expectEqual(@as(?i64, 3_600_000), parseDurationMs("1h"));
    try std.testing.expectEqual(@as(?i64, 86_400_000), parseDurationMs("1d"));
    try std.testing.expect(parseDurationMs("abc") == null);
    try std.testing.expect(parseDurationMs("10x") == null);
    try std.testing.expect(parseDurationMs("") == null);
}

test "SQL 解析：错误输入给出明确中文报错" {
    const gpa = std.testing.allocator;
    const Bad = struct {
        fn expectFail(line: []const u8, needle: []const u8) !void {
            var res = try parseSelect(gpa, line);
            switch (res) {
                .ok => |*s| {
                    s.deinit(gpa);
                    std.debug.print("应当解析失败但成功了：{s}\n", .{line});
                    return error.TestUnexpectedResult;
                },
                .fail => |msg| {
                    defer gpa.free(msg);
                    if (std.mem.indexOf(u8, msg, needle) == null) {
                        std.debug.print("报错里没有期望的 [{s}]：{s}\n", .{ needle, msg });
                        return error.TestUnexpectedResult;
                    }
                },
            }
        }
    };
    try Bad.expectFail("DELETE FROM t", "需要以 SELECT 开头");
    try Bad.expectFail("SELECT count(*) t", "FROM");
    try Bad.expectFail("SELECT median(v) FROM t", "不认识");
    try Bad.expectFail("SELECT count(*) FROM", "表名");
    try Bad.expectFail("SELECT * FROM t INTERVAL(10s)", "只能和聚合函数");
    try Bad.expectFail("SELECT count(*), * FROM t", "不能与其它列");
    // 第74轮：值列过滤（`v > 1` 现在是合法条件；右边是字符串才走 tag，tag 不支持 > <）
    try Bad.expectFail("SELECT * FROM t WHERE v >", "右边需要数字");
    try Bad.expectFail("SELECT * FROM t WHERE v > abc", "右边需要数字");
    try Bad.expectFail("SELECT * FROM st WHERE host > 'h1'", "右边需要数字");
    try Bad.expectFail("SELECT * FROM t WHERE v > 1 AND v > 2 AND v > 3 AND v > 4 AND v > 5", "值列过滤条件太多");
    try Bad.expectFail("SELECT * FROM t WHERE ts BETWEEN 20 AND 10", "范围倒挂");
    try Bad.expectFail("SELECT count(*) FROM t INTERVAL(0s)", "必须大于 0");
    try Bad.expectFail("SELECT count(*) FROM t INTERVAL(abc)", "INTERVAL 值非法");
    try Bad.expectFail("SELECT * FROM t LIMIT 0", "LIMIT 必须大于 0");
    try Bad.expectFail("SELECT * FROM t ORDER BY v", "只支持 ts");
    try Bad.expectFail("SELECT * FROM t ORDER BY ts SIDEWAYS", "只能是 ASC 或 DESC");
    try Bad.expectFail("SELECT * FROM t ORDER ts", "ORDER 后面需要 BY");
    try Bad.expectFail("SELECT * FROM t OFFSET", "OFFSET 后面需要非负整数");
    try Bad.expectFail("SELECT * FROM t OFFSET -1", "OFFSET 不是合法非负整数");
    try Bad.expectFail("SELECT * FROM t SAMPLE 5", "不支持的子句");
    try Bad.expectFail("SELECT LAST_ROW(v) FROM t", "只支持 LAST_ROW(*)");
    // 第71轮：DISTINCT 相关报错
    try Bad.expectFail("SELECT sum(distinct v) FROM t", "只有 count 支持 DISTINCT");
    try Bad.expectFail("SELECT count(distinct *) FROM t", "需要列名");
    try Bad.expectFail("SELECT count(distinct) FROM t", "需要列名");
    try Bad.expectFail("SELECT DISTINCT * FROM t", "DISTINCT 后面需要列名");
    try Bad.expectFail("SELECT DISTINCT v, w FROM t", "只支持单列");
    // 第76轮：SLIDING 相关报错
    try Bad.expectFail("SELECT count(*) FROM t SLIDING(5s)", "只能和 INTERVAL 一起用");
    try Bad.expectFail("SELECT count(*) FROM t INTERVAL(5s) SLIDING(10s)", "不能大于 INTERVAL");
    try Bad.expectFail("SELECT count(*) FROM t INTERVAL(5s) SLIDING(0s)", "SLIDING 必须大于 0");
    try Bad.expectFail("SELECT count(*) FROM t INTERVAL(5s) SLIDING(abc)", "SLIDING 值非法");
    try Bad.expectFail("SELECT count(*) FROM t INTERVAL(5s) SLIDING(5s", "缺少右括号");
    // 第75轮：FILL 相关报错
    try Bad.expectFail("SELECT count(*) FROM t FILL(PREV)", "只能和 INTERVAL 一起用");
    try Bad.expectFail("SELECT count(*) FROM t INTERVAL(10s) FILL(BAD)", "FILL 只支持");
    try Bad.expectFail("SELECT count(*) FROM t INTERVAL(10s) FILL(VALUE)", "需要逗号");
    try Bad.expectFail("SELECT count(*) FROM t INTERVAL(10s) FILL(VALUE, abc)", "里的数非法");
    try Bad.expectFail("SELECT count(*) FROM t INTERVAL(10s) FILL(PREV", "缺少右括号");
}

test "SQL 解析：INSERT INTO ... VALUES (ts, value)" {
    const gpa = std.testing.allocator;
    {
        var r = try parseInsert(gpa, "insert into s1 values (1700000000000, 1.5)");
        switch (r) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*ins| {
                defer ins.deinit(gpa);
                try std.testing.expectEqualStrings("s1", ins.table);
                try std.testing.expectEqual(@as(i64, 1700000000000), ins.ts);
                try std.testing.expectEqual(@as(usize, 1), ins.values.len);
                try std.testing.expectEqual(@as(f64, 1.5), ins.values[0]);
            },
        }
    }
    {
        var r = try parseInsert(gpa, "INSERT INTO s2 VALUES (-5, -2.5)");
        switch (r) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*ins| {
                defer ins.deinit(gpa);
                try std.testing.expectEqual(@as(i64, -5), ins.ts);
                try std.testing.expectEqual(@as(usize, 1), ins.values.len);
                try std.testing.expectEqual(@as(f64, -2.5), ins.values[0]);
            },
        }
    }
    // 错误输入
    const cases = [_]struct { line: []const u8, needle: []const u8 }{
        .{ .line = "INSERT s1 1 2", .needle = "INTO" },
        .{ .line = "INSERT INTO s1 VALUE (1, 2)", .needle = "VALUES" },
        .{ .line = "INSERT INTO s1 VALUES (1 2)", .needle = "VALUES 需要" },
        .{ .line = "INSERT INTO s1 VALUES (1, 2), (3, 4)", .needle = "多余内容" },
        .{ .line = "INSERT INTO s1 VALUES (1, 2.5", .needle = "VALUES 需要" },
    };
    for (cases) |c| {
        var r = try parseInsert(gpa, c.line);
        switch (r) {
            .ok => |*ins| {
                ins.deinit(gpa);
                return error.TestUnexpectedResult;
            },
            .fail => |msg| {
                defer gpa.free(msg);
                if (std.mem.indexOf(u8, msg, c.needle) == null) {
                    std.debug.print("报错里没有期望的 [{s}]：{s}\n", .{ c.needle, msg });
                    return error.TestUnexpectedResult;
                }
            },
        }
    }
}

test "第56轮 SQL 解析：CREATE TABLE / 多值 INSERT / 带列名的聚合" {
    const gpa = std.testing.allocator;

    // CREATE TABLE：3 列
    {
        var r = try parseCreateTable(gpa, "create table m1 (cpu, Mem, disk_io)");
        switch (r) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*c| {
                defer c.deinit(gpa);
                try std.testing.expectEqualStrings("m1", c.table);
                try std.testing.expectEqual(@as(usize, 3), c.cols.len);
                try std.testing.expectEqualStrings("cpu", c.cols[0]);
                try std.testing.expectEqualStrings("Mem", c.cols[1]);
                try std.testing.expectEqualStrings("disk_io", c.cols[2]);
            },
        }
    }

    // 多值 INSERT
    {
        var r = try parseInsert(gpa, "INSERT INTO m1 VALUES (1000, 1.5, -2, 3)");
        switch (r) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*ins| {
                defer ins.deinit(gpa);
                try std.testing.expectEqualStrings("m1", ins.table);
                try std.testing.expectEqual(@as(i64, 1000), ins.ts);
                try std.testing.expectEqual(@as(usize, 3), ins.values.len);
                try std.testing.expectEqual(@as(f64, 1.5), ins.values[0]);
                try std.testing.expectEqual(@as(f64, -2.0), ins.values[1]);
                try std.testing.expectEqual(@as(f64, 3.0), ins.values[2]);
            },
        }
    }

    // 带列名的聚合
    {
        var r = try parseSelect(gpa, "SELECT avg(cpu), max(cpu) FROM m1 WHERE ts >= 0");
        switch (r) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*s| {
                defer s.deinit(gpa);
                try std.testing.expectEqual(@as(usize, 2), s.projs.len);
                try std.testing.expectEqual(Agg.avg, s.projs[0].agg.fn_);
                try std.testing.expectEqualStrings("cpu", s.projs[0].agg.col.?);
                try std.testing.expectEqual(Agg.max, s.projs[1].agg.fn_);
                try std.testing.expectEqualStrings("cpu", s.projs[1].agg.col.?);
            },
        }
    }

    // 错误输入
    const BadC = struct {
        fn expectFail(line: []const u8, needle: []const u8) !void {
            var res = try parseCreateTable(gpa, line);
            switch (res) {
                .ok => |*c| {
                    c.deinit(gpa);
                    return error.TestUnexpectedResult;
                },
                .fail => |msg| {
                    defer gpa.free(msg);
                    if (std.mem.indexOf(u8, msg, needle) == null) {
                        std.debug.print("报错里没有期望的 [{s}]：{s}\n", .{ needle, msg });
                        return error.TestUnexpectedResult;
                    }
                },
            }
        }
    };
    try BadC.expectFail("DROP TABLE t", "需要以 CREATE 开头");
    try BadC.expectFail("CREATE INDEX t", "CREATE 后面需要 TABLE");
    try BadC.expectFail("CREATE TABLE t", "需要 (列名");
    try BadC.expectFail("CREATE TABLE t ()", "至少需要一个列名");
    try BadC.expectFail("CREATE TABLE t (a, A)", "列名重复");
    try BadC.expectFail("CREATE TABLE t (a, b, c, d, e)", "最多");
    try BadC.expectFail("CREATE TABLE t (a b)", "逗号或右括号");
    try BadC.expectFail("CREATE TABLE t (a) extra", "多余内容");

    // 多值 INSERT 的错误输入
    const cases = [_]struct { line: []const u8, needle: []const u8 }{
        .{ .line = "INSERT INTO t VALUES (1)", .needle = "至少一个列值" },
        .{ .line = "INSERT INTO t VALUES (1, 2, 3, 4, 5, 6)", .needle = "最多" },
        .{ .line = "INSERT INTO t VALUES (1, x)", .needle = "VALUES 需要数值" },
    };
    for (cases) |c| {
        var r = try parseInsert(gpa, c.line);
        switch (r) {
            .ok => |*ins| {
                ins.deinit(gpa);
                return error.TestUnexpectedResult;
            },
            .fail => |msg| {
                defer gpa.free(msg);
                if (std.mem.indexOf(u8, msg, c.needle) == null) {
                    std.debug.print("报错里没有期望的 [{s}]：{s}\n", .{ c.needle, msg });
                    return error.TestUnexpectedResult;
                }
            },
        }
    }
}

test "第57轮 SQL 解析：CREATE STABLE / INSERT TAGS / tag 过滤 / GROUP BY" {
    const gpa = std.testing.allocator;

    // CREATE STABLE st (cpu, mem) TAGS (host, idc)
    {
        var r = try parseCreateStable(gpa, "create stable st (cpu, mem) tags (host, idc)");
        switch (r) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*c| {
                defer c.deinit(gpa);
                try std.testing.expectEqualStrings("st", c.table);
                try std.testing.expectEqual(@as(usize, 2), c.cols.len);
                try std.testing.expectEqualStrings("cpu", c.cols[0]);
                try std.testing.expectEqualStrings("mem", c.cols[1]);
                try std.testing.expectEqual(@as(usize, 2), c.tags.len);
                try std.testing.expectEqualStrings("host", c.tags[0]);
                try std.testing.expectEqualStrings("idc", c.tags[1]);
            },
        }
    }

    // INSERT INTO st TAGS ('h1', 'i1') VALUES (1000, 1.5, 2.5)
    {
        var r = try parseInsert(gpa, "INSERT INTO st TAGS ('h1', 'i1') VALUES (1000, 1.5, 2.5)");
        switch (r) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*ins| {
                defer ins.deinit(gpa);
                try std.testing.expectEqualStrings("st", ins.table);
                try std.testing.expectEqual(@as(i64, 1000), ins.ts);
                try std.testing.expectEqual(@as(usize, 2), ins.values.len);
                try std.testing.expectEqual(@as(f64, 1.5), ins.values[0]);
                try std.testing.expectEqual(@as(f64, 2.5), ins.values[1]);
                try std.testing.expect(ins.tag_values != null);
                const tv = ins.tag_values.?;
                try std.testing.expectEqual(@as(usize, 2), tv.len);
                try std.testing.expectEqualStrings("h1", tv[0]);
                try std.testing.expectEqualStrings("i1", tv[1]);
            },
        }
    }
    // 不带 TAGS 的旧写法仍然 tag_values = null
    {
        var r = try parseInsert(gpa, "INSERT INTO t VALUES (1, 2)");
        switch (r) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*ins| {
                defer ins.deinit(gpa);
                try std.testing.expect(ins.tag_values == null);
            },
        }
    }

    // SELECT ... WHERE host = 'h1' AND ts >= 0 GROUP BY idc
    {
        var r = try parseSelect(gpa, "SELECT avg(cpu) FROM st WHERE host = 'h1' AND ts >= 0 GROUP BY idc");
        switch (r) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*s| {
                defer s.deinit(gpa);
                try std.testing.expectEqual(@as(usize, 1), s.tag_filters.len);
                try std.testing.expectEqualStrings("host", s.tag_filters[0].name);
                try std.testing.expectEqualStrings("h1", s.tag_filters[0].values[0]);
                try std.testing.expectEqual(TagOp.eq, s.tag_filters[0].op);
                try std.testing.expectEqual(@as(?i64, 0), s.since);
                try std.testing.expectEqual(@as(usize, 1), s.group_bys.len);
                try std.testing.expectEqualStrings("idc", s.group_bys[0]);
            },
        }
    }

    // 第60轮（超级表）：tag 的 `!=` / `LIKE` / `IN` 条件
    {
        var r = try parseSelect(gpa, "SELECT count(*) FROM st WHERE host != 'h1' AND idc LIKE 'i%' AND host IN ('h2', 'h3', 'h4')");
        switch (r) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*s| {
                defer s.deinit(gpa);
                try std.testing.expectEqual(@as(usize, 3), s.tag_filters.len);
                try std.testing.expectEqual(TagOp.ne, s.tag_filters[0].op);
                try std.testing.expectEqualStrings("h1", s.tag_filters[0].values[0]);
                try std.testing.expectEqual(TagOp.like, s.tag_filters[1].op);
                try std.testing.expectEqualStrings("i%", s.tag_filters[1].values[0]);
                try std.testing.expectEqual(TagOp.in_set, s.tag_filters[2].op);
                try std.testing.expectEqual(@as(usize, 3), s.tag_filters[2].values.len);
                try std.testing.expectEqualStrings("h2", s.tag_filters[2].values[0]);
                try std.testing.expectEqualStrings("h4", s.tag_filters[2].values[2]);
            },
        }
    }
    // IN 单个值也能用；LIKE 不带通配符就是精确匹配
    {
        var r = try parseSelect(gpa, "SELECT count(*) FROM st WHERE host IN ('h1') AND idc LIKE 'i1'");
        switch (r) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*s| {
                defer s.deinit(gpa);
                try std.testing.expectEqual(@as(usize, 1), s.tag_filters[0].values.len);
                try std.testing.expectEqual(TagOp.in_set, s.tag_filters[0].op);
                try std.testing.expectEqual(TagOp.like, s.tag_filters[1].op);
                try std.testing.expectEqualStrings("i1", s.tag_filters[1].values[0]);
            },
        }
    }

    // 第59轮（超级表）：GROUP BY 多个 tag（逗号分隔）
    {
        var r = try parseSelect(gpa, "SELECT count(*) FROM st GROUP BY host, idc");
        switch (r) {
            .fail => |msg| {
                gpa.free(msg);
                return error.TestUnexpectedResult;
            },
            .ok => |*s| {
                defer s.deinit(gpa);
                try std.testing.expectEqual(@as(usize, 2), s.group_bys.len);
                try std.testing.expectEqualStrings("host", s.group_bys[0]);
                try std.testing.expectEqualStrings("idc", s.group_bys[1]);
            },
        }
    }

    // 错误输入
    const cases = [_]struct { line: []const u8, needle: []const u8 }{
        .{ .line = "CREATE STABLE st (cpu)", .needle = "TAGS" },
        .{ .line = "CREATE STABLE st (cpu) TAGS ()", .needle = "TAGS 里至少需要一个 tag 名" },
        .{ .line = "CREATE STABLE st (cpu) TAGS (host, HOST)", .needle = "tag 名重复" },
        .{ .line = "INSERT INTO st TAGS (h1) VALUES (1, 2)", .needle = "字符串字面量" },
        .{ .line = "INSERT INTO st TAGS ('a' 'b') VALUES (1, 2)", .needle = "逗号或右括号" },
        .{ .line = "SELECT avg(cpu) FROM st WHERE host = h1", .needle = "需要字符串字面量" },
        // 第74轮：`host = 3` 现在是**值列过滤**（数字 → 数值比较），不再报「需要字符串字面量」；
        // 超级表上的值列过滤在 node 侧拒绝（`ERR 超级表暂不支持值列过滤`）
        .{ .line = "SELECT avg(cpu) FROM st WHERE host", .needle = "只支持 = / != / LIKE" },
        .{ .line = "SELECT avg(cpu) FROM st WHERE host LIKE h1", .needle = "需要字符串字面量" },
        .{ .line = "SELECT avg(cpu) FROM st WHERE host IN 'h1'", .needle = "IN 后面需要括号" },
        .{ .line = "SELECT avg(cpu) FROM st WHERE host IN (h1)", .needle = "IN 列表里需要字符串字面量" },
        .{ .line = "SELECT avg(cpu) FROM st WHERE host IN ('h1' 'h2')", .needle = "IN 列表里需要逗号或右括号" },
        .{ .line = "SELECT avg(cpu) FROM st WHERE host ! 'h1'", .needle = "只支持 = / != / LIKE" },
        .{ .line = "SELECT avg(cpu) FROM st GROUP BY", .needle = "GROUP BY 后面需要 tag 名" },
        .{ .line = "SELECT avg(cpu) FROM st GROUP BY a, b, c, d, e", .needle = "tag 太多" },
    };
    for (cases) |c| {
        if (std.mem.startsWith(u8, c.line, "CREATE")) {
            var rc = try parseCreateStable(gpa, c.line);
            switch (rc) {
                .ok => |*x| {
                    x.deinit(gpa);
                    return error.TestUnexpectedResult;
                },
                .fail => |msg| {
                    defer gpa.free(msg);
                    if (std.mem.indexOf(u8, msg, c.needle) == null) {
                        std.debug.print("报错里没有期望的 [{s}]：{s}\n", .{ c.needle, msg });
                        return error.TestUnexpectedResult;
                    }
                },
            }
            continue;
        }
        if (std.mem.startsWith(u8, c.line, "INSERT")) {
            var ri = try parseInsert(gpa, c.line);
            switch (ri) {
                .ok => |*x| {
                    x.deinit(gpa);
                    return error.TestUnexpectedResult;
                },
                .fail => |msg| {
                    defer gpa.free(msg);
                    if (std.mem.indexOf(u8, msg, c.needle) == null) {
                        std.debug.print("报错里没有期望的 [{s}]：{s}\n", .{ c.needle, msg });
                        return error.TestUnexpectedResult;
                    }
                },
            }
            continue;
        }
        var r = try parseSelect(gpa, c.line);
        switch (r) {
            .ok => |*x| {
                x.deinit(gpa);
                return error.TestUnexpectedResult;
            },
            .fail => |msg| {
                defer gpa.free(msg);
                if (std.mem.indexOf(u8, msg, c.needle) == null) {
                    std.debug.print("报错里没有期望的 [{s}]：{s}\n", .{ c.needle, msg });
                    return error.TestUnexpectedResult;
                }
            },
        }
    }
}
