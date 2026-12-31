# Pek.SXEngine 一键回归：构建 -> 单元测试 -> 3 节点 TCP 集成测试
# 退出码：0 = 全部通过；1 = 有步骤失败
# 用法： powershell -ExecutionPolicy Bypass -File tools\regression.ps1 [-SkipIntegration]

param(
    [switch]$SkipIntegration
)

$ErrorActionPreference = 'Continue'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

# 测试数量门槛（只能抬高；降门槛必须在 docs\决策记录.md 写明依据）
$MinUnitTests = 23
$MinIntegrationTests = 1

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

if ($script:failed) {
    Write-Report '结果：失败（详见上方）'
    Write-Host "回归失败，报告：$report"
    exit 1
}
Write-Report '结果：全部通过'
Write-Host "回归通过，报告：$report"
exit 0
