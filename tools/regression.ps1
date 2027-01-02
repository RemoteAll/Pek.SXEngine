# Pek.SXEngine 一键回归：构建 -> 单元测试 -> 3 节点 TCP 集成测试
# 退出码：0 = 全部通过；1 = 有步骤失败
# 用法： powershell -ExecutionPolicy Bypass -File tools\regression.ps1 [-SkipIntegration] [-SkipBench]

param(
    [switch]$SkipIntegration,
    [switch]$SkipBench
)

$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

# 测试数量门槛（只能抬高；降门槛必须在 docs\决策记录.md 写明依据）
$MinUnitTests = 80
$MinIntegrationTests = 12

$stamp = Get-Date -Format 'yyyyMMdd-HHmmss'
$nonce = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
$reportDir = Join-Path $root 'artifacts\regression'
New-Item -ItemType Directory -Force -Path $reportDir | Out-Null
$report = Join-Path $reportDir "report-$stamp.txt"

$script:failed = $false

function Write-Report([string]$line) {
    $line | Out-File -FilePath $report -Encoding utf8 -Append
}

function Invoke-Step {
    param(
        [string]$Name,
        [string[]]$ZigArgs,
        [int]$MinTests = 0
    )
    $outFile = Join-Path $env:TEMP ("sxengine-reg-" + $Name + ".txt")
    & zig @ZigArgs *> $outFile
    $code = $LASTEXITCODE
    $text = ''
    if (Test-Path $outFile) {
        $text = Get-Content -Path $outFile -Raw -ErrorAction SilentlyContinue
        if ($null -eq $text) { $text = '' }
    }

    $tests = -1
    if ($text -match 'Build Summary:([^\r\n]*)') {
        $summary = $Matches[1]
        if ($summary -match '(\d+)/(\d+) tests passed') {
            $tests = [int]$Matches[1]
        }
    }

    $ok = ($code -eq 0)
    if ($MinTests -gt 0 -and $tests -lt $MinTests) { $ok = $false }

    if ($ok) {
        Write-Report ("[PASS] {0}: exit={1} tests={2} (阈值 >= {3})" -f $Name, $code, $tests, $MinTests)
    } else {
        Write-Report ("[FAIL] {0}: exit={1} tests={2} (阈值 >= {3})" -f $Name, $code, $tests, $MinTests)
        Write-Report ("------ {0} 输出尾部 ----------" -f $Name)
        ($text -split "`r?`n") | Select-Object -Last 30 | ForEach-Object { Write-Report $_ }
        $script:failed = $true
    }
}

Write-Report "== Pek.SXEngine 回归 $stamp (nonce=$nonce) =="

Invoke-Step -Name 'build' -ZigArgs @('build', '--summary', 'all')
Invoke-Step -Name 'unit' -ZigArgs @('build', 'test', '--summary', 'all', "-Drerun-nonce=$nonce") -MinTests $MinUnitTests
if (-not $SkipIntegration) {
    Invoke-Step -Name 'integration' -ZigArgs @('build', 'integration', '--summary', 'all', "-Drerun-nonce=$nonce") -MinTests $MinIntegrationTests
} else {
    Write-Report '[SKIP] integration: 由 -SkipIntegration 显式跳过'
}

# bench 冒烟（4 节点 3 副本）：守护「Raft 发送退化成秒级」这类回归
# 实测基准（2026-12-31，ReleaseFast）：rows=40000 batch=2000 约 0.4s；
# 退化时（每条 Raft 消息新建 TCP 连接）同样规模需 30s+ 且逐批指数变慢。
if (-not $SkipBench) {
    $benchLog = Join-Path $env:TEMP ("sxengine-reg-bench-" + $stamp + ".txt")
    $relOut = Join-Path $env:TEMP ("sxengine-reg-release-" + $stamp + ".txt")
    & zig build -Doptimize=ReleaseFast *> $relOut
    $relCode = $LASTEXITCODE
    $benchCode = -1
    $benchSecs = 0.0
    if ($relCode -eq 0) {
        $dataDir = Join-Path $env:TEMP ("sxengine-bench-" + $stamp)
        if (Test-Path $dataDir) { Remove-Item -Recurse -Force $dataDir }
        $sw = [System.Diagnostics.Stopwatch]::StartNew()
        & (Join-Path $root 'zig-out\bin\sxbench.exe') '--nodes=4' '--replicas=3' '--rows=40000' '--batch=2000' ("--data-dir=" + $dataDir) *> $benchLog
        $benchCode = $LASTEXITCODE
        $sw.Stop()
        $benchSecs = [math]::Round($sw.Elapsed.TotalSeconds, 2)
        Remove-Item -Recurse -Force $dataDir -ErrorAction SilentlyContinue
    }
    if (($relCode -eq 0) -and ($benchCode -eq 0) -and ($benchSecs -le 20)) {
        Write-Report ("[PASS] bench-smoke: exit={0} 耗时={1}s（阈值 <= 20s）" -f $benchCode, $benchSecs)
    } else {
        Write-Report ("[FAIL] bench-smoke: releaseExit={0} exit={1} 耗时={2}s（阈值 <= 20s）" -f $relCode, $benchCode, $benchSecs)
        if (Test-Path $benchLog) {
            (Get-Content -Path $benchLog -Encoding UTF8 -ErrorAction SilentlyContinue) | Select-Object -Last 10 | ForEach-Object { Write-Report $_ }
        }
        $script:failed = $true
    }
} else {
    Write-Report '[SKIP] bench-smoke: 由 -SkipBench 显式跳过'
}

if ($script:failed) {
    Write-Report '结果：失败（详见上方）'
    Write-Host "回归失败，报告：$report"
    exit 1
}
Write-Report '结果：全部通过'
Write-Host "回归通过，报告：$report"
exit 0
