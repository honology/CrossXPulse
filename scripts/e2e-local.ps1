# e2e-local.ps1 - two-binary local round-trip (plan task C1, the M0 gate,
# extended with the M2 legs).
#
# Builds crossx-pulse and crossx-agent in release, starts pulse-collector
# against a temp data dir on the default ports, exports one crossx-agent tick
# (node_id "e2e-node"), then asserts:
#   1. the collector's query API returns non-empty frames for
#      system.cpu.utilization,
#   2. the Prometheus query_range API returns a non-empty matrix (M4),
#   3. log lines appended to a tailed temp file come back from the LogQuery
#      API (M2.C logs round-trip),
#   4. after killing the collector for 20s and restarting it, samples taken
#      during the outage arrive via the agent's WAL backfill and the raw
#      query shows no gap from the kill onward (M2.A durability).
# Prints "E2E OK" and exits 0 on success; any failure exits non-zero and
# dumps the collector log.

$ErrorActionPreference = 'Stop'

$pulseRepo = Split-Path -Parent $PSScriptRoot
$agentRepo = Join-Path (Split-Path -Parent $pulseRepo) 'crossx-agent'
$collectorExe = Join-Path $pulseRepo 'target\release\pulse-collector.exe'
$agentExe = Join-Path $agentRepo 'target\release\crossx-agent.exe'

$otlpAddr = '127.0.0.1:4317'
$queryAddr = '127.0.0.1:4600'
$httpAddr = '127.0.0.1:4318'
$nodeId = 'e2e-node'

$workDir = Join-Path ([System.IO.Path]::GetTempPath()) ('pulse-e2e-' + [Guid]::NewGuid().ToString('N'))
$dataDir = Join-Path $workDir 'pulse-data'
$stateDir = Join-Path $workDir 'agent-state'
$collectorOut = Join-Path $workDir 'collector.out.log'
$collectorErr = Join-Path $workDir 'collector.err.log'
$agentOut = Join-Path $workDir 'agent.out.log'
$agentErr = Join-Path $workDir 'agent.err.log'
$agentToml = Join-Path $workDir 'agent.toml'
$tailedLog = Join-Path $workDir 'e2e-app.log'

$collector = $null
$agent = $null

function Test-TcpPortOpen([string]$addr) {
    $parts = $addr.Split(':')
    $client = New-Object System.Net.Sockets.TcpClient
    try {
        $async = $client.BeginConnect($parts[0], [int]$parts[1], $null, $null)
        if ($async.AsyncWaitHandle.WaitOne(500) -and $client.Connected) {
            $client.EndConnect($async)
            return $true
        }
        return $false
    } catch {
        return $false
    } finally {
        $client.Close()
    }
}

function Show-CollectorLog {
    foreach ($log in @($collectorOut, $collectorErr, $agentOut, $agentErr)) {
        if (Test-Path $log) {
            $text = Get-Content $log -Raw
            if ($text) {
                Write-Host "--- $(Split-Path -Leaf $log) ---"
                Write-Host $text
            }
        }
    }
}

function Fail([string]$message) {
    Write-Host "E2E FAIL: $message"
    Show-CollectorLog
    exit 1
}

function Start-Collector {
    return Start-Process -FilePath $collectorExe `
        -ArgumentList @('serve', '--otlp-bind', $otlpAddr, '--query-bind', $queryAddr, '--data-dir', $dataDir) `
        -RedirectStandardOutput $collectorOut -RedirectStandardError $collectorErr `
        -NoNewWindow -PassThru
}

function Wait-CollectorReady([System.Diagnostics.Process]$process) {
    $deadline = (Get-Date).AddSeconds(15)
    while ((Get-Date) -lt $deadline) {
        if ($process.HasExited) { Fail "collector exited early with code $($process.ExitCode)" }
        if (Test-TcpPortOpen $queryAddr) { return }
        Start-Sleep -Milliseconds 250
    }
    Fail "collector query port $queryAddr not accepting within 15s"
}

function Get-UnixNowMs {
    return [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
}

# The CLI prints exactly one JSON line; drop any stray log lines around it.
function Select-JsonLine($output) {
    return @($output) | Where-Object { $_ -match '^\s*\{' } | Select-Object -Last 1
}

# Raw-query the collector and return the sample timestamps (ascending ms).
function Get-RawSampleTimestamps {
    $frames = & $collectorExe query --addr $queryAddr --metric system.cpu.utilization --node $nodeId --last-secs 600
    if ($LASTEXITCODE -ne 0 -and $LASTEXITCODE -ne 2) { Fail "raw query exited $LASTEXITCODE" }
    $parsed = (Select-JsonLine $frames) | ConvertFrom-Json
    $timestamps = @()
    foreach ($frame in @($parsed.frames)) {
        foreach ($sample in @($frame.samples)) {
            $timestamps += [int64]$sample[0]
        }
    }
    return @($timestamps | Sort-Object)
}

try {
    # 1. Build both repos in release mode.
    foreach ($repo in @($pulseRepo, $agentRepo)) {
        Write-Host "Building $repo (release)..."
        Push-Location $repo
        try {
            cargo build --release
            if ($LASTEXITCODE -ne 0) { Fail "cargo build --release failed in $repo" }
        } finally {
            Pop-Location
        }
    }
    foreach ($exe in @($collectorExe, $agentExe)) {
        if (-not (Test-Path $exe)) { Fail "expected binary missing after build: $exe" }
    }

    # 2. Pre-flight: the default ports must be free, otherwise the collector
    # either fails to bind or the script talks to a stranger.
    foreach ($addr in @($otlpAddr, $queryAddr, $httpAddr)) {
        if (Test-TcpPortOpen $addr) { Fail "port already in use: $addr (stray collector running?)" }
    }

    New-Item -ItemType Directory -Force $dataDir | Out-Null
    New-Item -ItemType Directory -Force $stateDir | Out-Null
    # The tailed file must exist before any agent run opens its tailer.
    Set-Content -Path $tailedLog -Value '' -Encoding Ascii -NoNewline

    # 3. Start the collector against the temp data dir.
    Write-Host "Starting pulse-collector (data dir: $dataDir)..."
    $collector = Start-Collector
    Wait-CollectorReady $collector
    Write-Host 'Collector ready.'

    # 4. One agent export tick against the collector. The shared config also
    # enables the logs pipeline (tailing $tailedLog) for the later legs.
    @(
        "collector_endpoint = `"http://$otlpAddr`"",
        "node_id = `"$nodeId`"",
        "state_dir = `"$($stateDir.Replace('\', '/'))`"",
        'interval_secs = 1',
        '',
        '[logs]',
        'enabled = true',
        "files = [`"$($tailedLog.Replace('\', '/'))`"]"
    ) | Set-Content -Path $agentToml -Encoding Ascii
    Write-Host 'Running crossx-agent run --once...'
    & $agentExe run --config $agentToml --once
    if ($LASTEXITCODE -ne 0) { Fail "crossx-agent run --once exited $LASTEXITCODE" }

    # 5. Query back. CLI contract: exit 0 = non-empty frames, exit 2 = empty.
    Write-Host 'Querying system.cpu.utilization...'
    $frames = & $collectorExe query --addr $queryAddr --metric system.cpu.utilization --node $nodeId --last-secs 120
    $queryExit = $LASTEXITCODE
    Write-Host "Query output: $frames"
    if ($queryExit -eq 2) { Fail 'query returned no frames (ingest -> storage -> query round-trip broke)' }
    if ($queryExit -ne 0) { Fail "query exited $queryExit" }

    # 6. Prometheus API leg (M4): query_range over the HTTP surface must
    # return a non-empty matrix for the same metric.
    Write-Host 'Querying Prometheus API query_range...'
    # ToUnixTimeSeconds truncates; querying within the ingest second would
    # put `end` before the only sample and legitimately return an empty
    # matrix, so round the window end up.
    $nowSec = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds() + 1
    $prom = Invoke-RestMethod -Uri "http://$httpAddr/api/v1/query_range" -Method Get -Body @{
        query = '{"system.cpu.utilization", "crossx.node.id"="' + $nodeId + '"}'
        start = [string]($nowSec - 120)
        end   = [string]$nowSec
        step  = '5'
    }
    if ($prom.status -ne 'success') { Fail "Prometheus API status: $($prom.status)" }
    if ($prom.data.resultType -ne 'matrix') { Fail "expected resultType matrix, got: $($prom.data.resultType)" }
    $promSeries = @($prom.data.result)
    if ($promSeries.Count -lt 1) { Fail 'Prometheus query_range returned an empty matrix' }
    $promValues = @($promSeries[0].values)
    if ($promValues.Count -lt 1) { Fail 'Prometheus matrix series carries no values' }
    Write-Host "Prometheus API OK ($($promValues.Count) samples)."

    # 7. Logs round-trip leg (plan M2.C): start the agent in loop mode,
    # append lines to the tailed file while it runs, and assert the LogQuery
    # API returns them. Lines are appended after startup so the leg holds
    # regardless of whether a first acquaintance tails from the start or the
    # end of a pre-existing file.
    Write-Host 'Starting crossx-agent loop for the logs + outage legs...'
    $agent = Start-Process -FilePath $agentExe `
        -ArgumentList @('run', '--config', $agentToml) `
        -RedirectStandardOutput $agentOut -RedirectStandardError $agentErr `
        -NoNewWindow -PassThru
    Start-Sleep -Seconds 3
    if ($agent.HasExited) { Fail "agent loop exited early with code $($agent.ExitCode)" }
    Add-Content -Path $tailedLog -Value "pulse e2e log line one`npulse e2e log line two`n" -Encoding Ascii -NoNewline

    Write-Host 'Polling LogQuery for the appended lines...'
    $logsSeen = $false
    $deadline = (Get-Date).AddSeconds(30)
    while ((Get-Date) -lt $deadline) {
        $logsJson = & $collectorExe logs --addr $queryAddr --node $nodeId --last-secs 300 --contains 'pulse e2e log line'
        if ($LASTEXITCODE -eq 0) {
            $records = @(((Select-JsonLine $logsJson) | ConvertFrom-Json).records)
            if ($records.Count -ge 2) { $logsSeen = $true; break }
        } elseif ($LASTEXITCODE -ne 2) {
            Fail "logs query exited $LASTEXITCODE"
        }
        Start-Sleep -Seconds 2
    }
    if (-not $logsSeen) { Fail 'tailed log lines never came back from LogQuery (logs round-trip broke)' }
    Write-Host 'Logs round-trip OK.'

    # 8. Outage/backfill leg (plan M2.A): kill the collector for 45s while
    # the agent keeps sampling, restart it, and assert samples taken EARLY in
    # the outage arrive. An agent export cycle exhausts its retries in at
    # most ~20s (delays 0.5+2+8s, plus ~2s per refused connect), so a sample
    # taken in the first 20s of a 45s outage has its cycle fail while the
    # collector is still down — after restart it can only arrive via the
    # agent's WAL replay, never via a lucky late retry. Samples delivered
    # before a hard kill can legitimately vanish with the collector's
    # unsealed tail, so the gap check starts at the kill.
    Write-Host 'Killing collector for 45s...'
    Stop-Process -Id $collector.Id -Force -Confirm:$false
    $collector.WaitForExit()
    $tKillMs = Get-UnixNowMs
    Start-Sleep -Seconds 45
    Write-Host 'Restarting collector...'
    $collector = Start-Collector
    Wait-CollectorReady $collector
    $tRestartMs = Get-UnixNowMs

    Write-Host 'Polling for WAL backfill of outage-window samples...'
    $backfilled = $false
    $deadline = (Get-Date).AddSeconds(90)
    while ((Get-Date) -lt $deadline) {
        $timestamps = Get-RawSampleTimestamps
        $earlyOutage = @($timestamps | Where-Object { $_ -gt ($tKillMs + 2000) -and $_ -lt ($tKillMs + 20000) })
        $recoverySamples = @($timestamps | Where-Object { $_ -gt $tRestartMs })
        if ($earlyOutage.Count -ge 1 -and $recoverySamples.Count -ge 1) { $backfilled = $true; break }
        Start-Sleep -Seconds 3
    }
    if (-not $backfilled) { Fail 'no early-outage samples after restart (agent WAL backfill broke)' }

    $timestamps = @(Get-RawSampleTimestamps | Where-Object { $_ -ge $tKillMs })
    if ($timestamps.Count -lt 2) { Fail 'too few post-kill samples to assess gaps' }
    $maxGapMs = 0
    for ($i = 1; $i -lt $timestamps.Count; $i++) {
        $gap = $timestamps[$i] - $timestamps[$i - 1]
        if ($gap -gt $maxGapMs) { $maxGapMs = $gap }
    }
    # While the collector is unreachable the agent's serial tick + retry
    # cycle stretches sampling to at most ~20s; a broken backfill instead
    # leaves the first ~25s of the outage empty.
    if ($maxGapMs -gt 25000) { Fail "raw query has a $maxGapMs ms gap across the outage (backfill incomplete)" }
    Write-Host "Outage backfill OK (max gap $maxGapMs ms)."

    Write-Host 'E2E OK'
    exit 0
} finally {
    if ($null -ne $agent -and -not $agent.HasExited) {
        Stop-Process -Id $agent.Id -Force -Confirm:$false
        $agent.WaitForExit()
    }
    if ($null -ne $collector -and -not $collector.HasExited) {
        Stop-Process -Id $collector.Id -Force -Confirm:$false
        $collector.WaitForExit()
    }
    if (Test-Path $workDir) {
        try { Remove-Item -Recurse -Force $workDir -Confirm:$false -ErrorAction Stop } catch {}
    }
}
