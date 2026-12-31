const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    // 公共基础库（日志 / fsio / 时间 / 线程工具）——全部复用 zzig，不在本项目重复造
    const zzig_dep = b.dependency("zzig", .{ .target = target, .optimize = optimize });
    const imports = [_]std.Build.Module.Import{
        .{ .name = "zzig", .module = zzig_dep.module("zzig") },
    };

    // 库模块：其它 Zig 项目通过 b.dependency("pek_sxengine", .{}).module("sxengine") 引用
    const sx_module = b.addModule("sxengine", .{
        .root_source_file = b.path("src/sxengine.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &imports,
    });

    // 二进制：sxnode（集群节点 + 管理客户端）
    const exe = b.addExecutable(.{
        .name = "sxnode",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/main.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zzig", .module = zzig_dep.module("zzig") },
                .{ .name = "sxengine", .module = sx_module },
            },
        }),
    });
    b.installArtifact(exe);

    // 单元测试（纯逻辑 + 内存集群模拟）
    // -Drerun-nonce=<整数>：改变测试模块编译输入 → 强制重跑（zig build 默认会把结果缓存）
    const rerun_nonce = b.option(u64, "rerun-nonce", "非 0 时强制重跑单元测试（回归脚本传当前时间戳）") orelse 0;
    const test_opts = b.addOptions();
    test_opts.addOption(u64, "rerun_nonce", rerun_nonce);
    const tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/sxengine.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &imports,
        }),
    });
    tests.root_module.addOptions("test_options", test_opts);
    const run_tests = b.addRunArtifact(tests);

    // 二进制入口里的单测（参数解析等）
    const main_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/main.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zzig", .module = zzig_dep.module("zzig") },
                .{ .name = "sxengine", .module = sx_module },
            },
        }),
    });
    main_tests.root_module.addOptions("test_options", test_opts);
    const run_main_tests = b.addRunArtifact(main_tests);

    const test_step = b.step("test", "运行单元测试");
    test_step.dependOn(&run_tests.step);
    test_step.dependOn(&run_main_tests.step);

    // 集成测试（真实 TCP 3 节点集群）
    const integration = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("tests/cluster_integration.zig"),
            .target = target,
            .optimize = optimize,
            .imports = &.{
                .{ .name = "zzig", .module = zzig_dep.module("zzig") },
                .{ .name = "sxengine", .module = sx_module },
            },
        }),
    });
    const run_integration = b.addRunArtifact(integration);
    integration.root_module.addOptions("test_options", test_opts);
    const integration_step = b.step("integration", "运行 3 节点 TCP 集成测试");
    integration_step.dependOn(&run_integration.step);

    // 运行节点（无参数，打印用法）：实际启动请直接跑 zig-out/bin/sxnode
    const run_cmd = b.addRunArtifact(exe);
    run_cmd.step.dependOn(b.getInstallStep());
    const run_step = b.step("run", "运行 sxnode（打印用法）");
    run_step.dependOn(&run_cmd.step);
}
