param(
    [int[]]$SizesMiB = @(100, 1024),
    [string]$OutputDirectory = "benchmark-results",
    [int]$PayloadBytes = 1024
)
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $false
New-Item -ItemType Directory -Force -Path $OutputDirectory | Out-Null
$output = (Resolve-Path $OutputDirectory).Path
# Use the optimized workspace test profile, already compiled by regression tests.
$messages = cargo test --locked -p czkawka_core --lib --no-run --message-format=json
if ($LASTEXITCODE -ne 0) { throw 'Benchmark compilation failed' }
$testExecutable = $null
foreach ($line in $messages) {
    try { $message = $line | ConvertFrom-Json -ErrorAction Stop } catch { continue }
    if ($message.reason -eq 'compiler-artifact' -and $message.profile.test -and $message.executable -and $message.target.name -eq 'czkawka_core') {
        $testExecutable = $message.executable
    }
}
if (-not $testExecutable) { throw 'Cannot locate core test executable' }
$report = Join-Path $output 'cache-benchmark.txt'
"Commit: $env:GITHUB_SHA" | Set-Content $report
"Runner: $env:RUNNER_OS; CPU: $env:PROCESSOR_IDENTIFIER; logical processors: $env:NUMBER_OF_PROCESSORS" | Add-Content $report
"Optimized Rust test profile. Synthetic records; baseline reproduces legacy whole-Vec plus map loading. OS cache uncontrolled, not cold disk measurements." | Add-Content $report
"Peak working set: process peak observed during polling (sampled lower bound); source/index bytes: logical counters, not physical I/O." | Add-Content $report
$env:KROKET_BENCH_PAYLOAD = "$PayloadBytes"
function Invoke-Phase([string]$phase, [string]$query, [string]$prefix) {
    $env:KROKET_BENCH_PHASE = $phase
    $env:KROKET_BENCH_QUERY = $query
    $stdout = Join-Path $output "$prefix-$phase-$query.stdout.txt"
    $stderr = Join-Path $output "$prefix-$phase-$query.stderr.txt"
    $p = Start-Process -FilePath $testExecutable -ArgumentList @('--ignored','--exact','common::cache::benchmark::benchmark_phase','--nocapture','--test-threads=1') -RedirectStandardOutput $stdout -RedirectStandardError $stderr -PassThru
    [long]$peak = 0
    while (-not $p.HasExited) {
        try {
            $p.Refresh()
            $peak = [Math]::Max($peak, $p.PeakWorkingSet64)
        } catch { }
        Start-Sleep -Milliseconds 20
    }
    $p.WaitForExit()
    try { $peak = [Math]::Max($peak, $p.PeakWorkingSet64) } catch { }
    $p.Refresh()
    Get-Content $stdout | Write-Host
    if ((Get-Item $stderr).Length -gt 0) { Get-Content $stderr | Write-Host }
    if ($p.ExitCode -ne 0) { throw "Benchmark phase failed: $phase $query ($($p.ExitCode))" }
    $lines = @(Get-Content $stdout | Where-Object { $_ -match 'KROKET_BENCH' })
    if (-not ($lines -match 'KROKET_BENCH_RESULT')) { throw "Benchmark phase did not run: $phase" }
    $lines | Add-Content $report
    "KROKET_BENCH_MEMORY fixture=$prefix phase=$phase query=$query sampled_peak_working_set_bytes=$peak" | Tee-Object -FilePath $report -Append
}
foreach ($mib in $SizesMiB) {
    $prefix = "$mib-MiB"
    $root = Join-Path ([System.IO.Path]::GetTempPath()) ("kroket-bench-" + [Guid]::NewGuid().ToString())
    $env:KROKET_BENCH_ROOT = $root
    $env:KROKET_BENCH_MIB = "$mib"
    try {
        Invoke-Phase generate small $prefix
        $source = Join-Path $root 'cache.bin'
        $before = (Get-FileHash -Algorithm SHA256 $source).Hash
        # The 5/10 GiB opt-in cases intentionally omit whole-file loading and
        # large dense result sets, to avoid an artificial OOM on CI.
        if ($mib -le 1024) { Invoke-Phase baseline small $prefix }
        Invoke-Phase stream small $prefix
        Invoke-Phase index small $prefix
        Invoke-Phase indexed small $prefix
        Invoke-Phase indexed scattered $prefix
        if ($mib -le 1024) {
            Invoke-Phase baseline dense $prefix
            Invoke-Phase indexed dense $prefix
        }
        Invoke-Phase indexed small $prefix
        Invoke-Phase overlay_seed small $prefix
        Invoke-Phase segmented small $prefix
        Invoke-Phase overlay_update small $prefix
        $after = (Get-FileHash -Algorithm SHA256 $source).Hash
        if ($before -ne $after) { throw "Legacy bytes changed during $prefix benchmark" }
        "KROKET_BENCH_INTEGRITY fixture=$prefix SHA256=$after legacy_unchanged=true" | Tee-Object -FilePath $report -Append
    } finally {
        if (Test-Path -LiteralPath $root) { Remove-Item -LiteralPath $root -Recurse -Force }
    }
}
Get-Content $report
