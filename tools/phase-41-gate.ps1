<#
.SYNOPSIS
    Road-to-0.7 phase 41's cost gate: the local measurements, switch off (A) and on (B), in the
    order A B B A, written to one results table.

.DESCRIPTION
    Runs, from one Release build, what docs/road-to-0.7/plan-phase-41.md ("The cost gate") measures
    on this machine. The real-account Azure rows are run by hand, as phase 39's run was.

      1. Benchmarks: CommitPathBenchmarks "full commit" (OnCommit and Interval) and
         GroupCommitBenchmarks (1, 4, 16 threads and 256 pool callers). One BenchmarkDotNet run per
         arm (MELANGE_BENCH_ARM), A B B A, since it orders cases by parameter within a run.
      2. Azure, reproduction: tools/MelangeDB.StorageThreads on the default pool with
         DOTNET_PROCESSOR_COUNT=4, at 16 and 64 shards, --async-commit false then true.
      3. The game's shape: the load tool's `all` at 1,200 and 1,600 players, phase 36's shape
         (--nodes 4 --world-blocks 4x4 --block-chunks 8x8 --aoi 2). Its logs are local, and since the
         owner kept the async path for shipped logs only (2026-12-08) a local log always takes the sync
         path, so these runs are one arm, twice, as a regression check. About ten minutes a run;
         -SkipLoad leaves it out. (The gate itself ran B through a configuration switch since removed.)

    Every run's whole output is kept beside results.md, which holds the tables. Fill the plan's
    "Gate results" section from it.

.EXAMPLE
    pwsh tools/phase-41-gate.ps1
.EXAMPLE
    pwsh tools/phase-41-gate.ps1 -Quick -SkipLoad      # a minute or two: shows the script works, measures nothing
#>
[CmdletBinding()]
param(
    [string] $OutDir = (Join-Path 'artifacts' ('phase-41-gate-' + (Get-Date -Format 'yyyyMMdd-HHmmss'))),
    [switch] $SkipBenchmarks,
    [switch] $SkipStorage,
    [switch] $SkipLoad,
    [switch] $NoBuild,
    # Benchmarks with BenchmarkDotNet's dry job and 15-second storage runs: checks the script, not the code.
    [switch] $Quick,
    # BenchmarkDotNet's in-process toolchain: no generated project, so it runs where another copy of the
    # benchmark project sits under the repository (a worktree), which the default toolchain refuses.
    [switch] $InProcessBenchmarks,
    [int[]] $Shards = @(16, 64),
    [int[]] $Players = @(1200, 1600),
    [ValidateSet('memory', 'blob')] [string] $StorageDriver = 'memory',
    [int] $StorageSeconds = 60,
    [string[]] $StorageArgs = @(),
    [string[]] $LoadArgs = @('--nodes', '4', '--world-blocks', '4x4', '--block-chunks', '8x8', '--aoi', '2')
)

$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
New-Item -ItemType Directory -Force $OutDir | Out-Null
$OutDir = (Resolve-Path $OutDir).Path
$results = Join-Path $OutDir 'results.md'
$order = @('A', 'B', 'B', 'A')
if ($Quick) { $StorageSeconds = 15 }

function Write-Results([string] $text) { Add-Content -Path $results -Value $text -Encoding utf8 }

function Invoke-Logged([string] $log, [hashtable] $environment, [string[]] $command) {
    $saved = @{}
    foreach ($name in $environment.Keys) {
        $saved[$name] = [Environment]::GetEnvironmentVariable($name)
        [Environment]::SetEnvironmentVariable($name, $environment[$name])
    }
    try {
        Write-Host ("  > " + ($command -join ' '))
        & $command[0] $command[1..($command.Length - 1)] 2>&1 | Tee-Object -FilePath $log | Out-Null
        return $LASTEXITCODE
    }
    finally {
        foreach ($name in $saved.Keys) { [Environment]::SetEnvironmentVariable($name, $saved[$name]) }
    }
}

function Find-Line([string] $log, [string] $pattern) {
    $line = Select-String -Path $log -Pattern $pattern | Select-Object -Last 1
    if ($line) { $line.Line.Trim() } else { '' }
}

$commit = (git rev-parse --short HEAD).Trim()
Set-Content -Path $results -Encoding utf8 -Value @"
# Phase 41 cost gate: local results

- Commit: $commit$(if (git status --porcelain) { ' (with uncommitted changes)' })
- Machine: $env:COMPUTERNAME, $([Environment]::ProcessorCount) logical processors, $([System.Runtime.InteropServices.RuntimeInformation]::OSDescription)
- Started: $(Get-Date -Format 'yyyy-MM-dd HH:mm')$(if ($Quick) { ' — QUICK: dry benchmarks and short runs; these numbers measure nothing' })
- A = CommitLog:AsyncCommit off, B = on; order A B B A.

"@

if (-not $NoBuild) {
    Write-Host 'Building Release...'
    dotnet build MelangeDB.slnx -c Release --nologo -v quiet | Out-Host
    if ($LASTEXITCODE -ne 0) { throw 'The Release build failed.' }
}

# 1. Benchmarks ---------------------------------------------------------------------------------
if (-not $SkipBenchmarks) {
    Write-Host 'Benchmarks...'
    Write-Results "## Benchmarks$(if ($InProcessBenchmarks) { ' (in-process toolchain)' })`n"
    $copies = @(Get-ChildItem -Path $root -Recurse -Filter 'MelangeDB.Benchmarks.csproj' -ErrorAction SilentlyContinue)
    if ($copies.Count -gt 1 -and -not $InProcessBenchmarks) {
        throw ("BenchmarkDotNet refuses to build when the repository holds more than one MelangeDB.Benchmarks.csproj, and it holds $($copies.Count) (worktrees?):`n  " +
            (($copies | ForEach-Object FullName) -join "`n  ") + "`nRemove the extra worktrees, or pass -InProcessBenchmarks.")
    }

    $job = if ($Quick) { @('--job', 'dry') } else { @() }
    if ($InProcessBenchmarks) { $job += '--inProcess' }
    $run = 0
    foreach ($arm in $order) {
        $run++
        $pass = @{ Name = "$run-$arm" }
        $artifacts = Join-Path $OutDir "bench-$($pass.Name)"
        $log = Join-Path $OutDir "bench-$($pass.Name).log"
        $exit = Invoke-Logged $log @{ MELANGE_BENCH_ARM = $arm } (@(
            'dotnet', 'run', '--project', 'bench/MelangeDB.Benchmarks', '-c', 'Release', '--no-build', '--',
            '--filter', '*CommitPathBenchmarks.FullCommit*', '*GroupCommitBenchmarks*',
            '--artifacts', $artifacts) + $job)
        Write-Results "### Run $run, arm $arm (exit $exit)`n"
        foreach ($report in Get-ChildItem -Path (Join-Path $artifacts 'results') -Filter '*-report-github.md' -ErrorAction SilentlyContinue) {
            Write-Results "#### $($report.BaseName -replace '-report-github$', '')`n"
            Write-Results ((Get-Content $report.FullName | Where-Object { $_ -match '^\|' }) -join "`n")
            Write-Results ''
        }
    }
}

# 2. StorageThreads ---------------------------------------------------------------------------
if (-not $SkipStorage) {
    Write-Host 'StorageThreads...'
    Write-Results "## Azure reproduction: StorageThreads, driver $StorageDriver, DOTNET_PROCESSOR_COUNT=4, default pool, $StorageSeconds s`n"
    Write-Results '| Shards | Run | Arm | Calls/s | Call p50 / p99 / max | Failed | Pool threads max | Queued max | Storage requests on pool | Result |'
    Write-Results '| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |'
    foreach ($shardCount in $Shards) {
        $run = 0
        foreach ($arm in $order) {
            $run++
            $log = Join-Path $OutDir "storage-$shardCount-$run-$arm.log"
            $null = Invoke-Logged $log @{ DOTNET_PROCESSOR_COUNT = '4' } (@(
                'dotnet', 'run', '--project', 'tools/MelangeDB.StorageThreads', '-c', 'Release', '--no-build', '--',
                '--driver', $StorageDriver, '--shards', "$shardCount", '--duration-seconds', "$StorageSeconds",
                '--async-commit', $(if ($arm -eq 'B') { 'true' } else { 'false' })) + $StorageArgs)
            $calls = Find-Line $log '^calls\s'
            $pool = Find-Line $log '^thread pool\s'
            $storage = Find-Line $log '^storage\s'
            $verdict = Find-Line $log '^(PASS|FAIL)'
            $rate = if ($calls -match ', (\d+)/s;') { $Matches[1] } else { '?' }
            $latency = if ($calls -match 'p50 (\d+) ms, p99 (\d+) ms, max (\d+) ms') { "$($Matches[1]) / $($Matches[2]) / $($Matches[3]) ms" } else { '?' }
            $failed = if ($calls -match 'failed (\d+)') { $Matches[1] } else { '?' }
            $threads = if ($pool -match 'up to (\d+) threads, up to (\d+) queued') { $Matches[1], $Matches[2] } else { '?', '?' }
            $onPool = if ($storage -match '([\d.]+)% on pool threads') { "$($Matches[1])%" } else { '?' }
            Write-Results "| $shardCount | $run | $arm | $rate | $latency | $failed | $($threads[0]) | $($threads[1]) | $onPool | $verdict |"
        }
    }
    Write-Results ''
}

# 3. The game's shape -------------------------------------------------------------------------
if (-not $SkipLoad) {
    Write-Host 'Load tool...'
    Write-Results "## The game's shape: load tool ``all`` $($LoadArgs -join ' ')`n"
    Write-Results '| Players | Run | Arm | Result | Call-to-delta p50 / p90 / p99 ms | Acked | Rejected | Delta rows/s | Disconnects | Thread pool | Handoff steps |'
    Write-Results '| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |'
    foreach ($playerCount in $Players) {
        $run = 0
        foreach ($arm in @('A', 'A')) {
            $run++
            $log = Join-Path $OutDir "load-$playerCount-$run-$arm.log"
            $csv = Join-Path $OutDir "load-$playerCount-$run-$arm.csv"
            $null = Invoke-Logged $log @{} (@(
                'dotnet', 'run', '--project', 'tools/MelangeDB.LoadTest', '-c', 'Release', '--no-build', '--',
                'all', '--players', "$playerCount", '--out', $csv) + $LoadArgs)
            $summary = Find-Line $log '^LOADTEST RESULT='
            $fields = @{}
            foreach ($pair in ($summary -split ' ')) { if ($pair -match '^([a-z_0-9]+)=(.*)$') { $fields[$Matches[1]] = $Matches[2] } }
            $pool = (Find-Line $log '^Thread pool:') -replace '^Thread pool:\s*', ''
            $steps = (Find-Line $log '^Handoff steps:') -replace '^Handoff steps:\s*', ''
            Write-Results ("| $playerCount | $run | $arm | $($fields['RESULT']) | $($fields['call_to_delta_ms_p50']) / $($fields['p90']) / $($fields['p99']) | " +
                "$($fields['acked']) | $($fields['rejected']) | $($fields['delta_rows_per_s']) | $($fields['disconnects']) | $pool | $steps |")
            # Let closed sockets drain between runs (phase 36 lost a run to WSAENOBUFS).
            if (-not $Quick) { Start-Sleep -Seconds 30 }
        }
    }
    Write-Results ''
}

Write-Host "Done: $results"
