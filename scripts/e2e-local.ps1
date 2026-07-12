# e2e-local.ps1 - two-binary local round-trip (plan task C1, the M0 gate).
#
# Builds crossx-pulse and crossx-agent in release, starts pulse-collector
# against a temp data dir on the default ports, exports one crossx-agent tick
# (node_id "e2e-node"), then asserts the collector's query API returns
# non-empty frames for system.cpu.utilization. Prints "E2E OK" and exits 0 on
# success; any failure exits non-zero and dumps the collector log.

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
$collectorOut = Join-Path $workDir 'collector.out.log'
$collectorErr = Join-Path $workDir 'collector.err.log'
$agentToml = Join-Path $workDir 'agent.toml'

$collector = $null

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
    foreach ($log in @($collectorOut, $collectorErr)) {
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

    # 3. Start the collector against the temp data dir.
    Write-Host "Starting pulse-collector (data dir: $dataDir)..."
    $collector = Start-Process -FilePath $collectorExe `
        -ArgumentList @('serve', '--otlp-bind', $otlpAddr, '--query-bind', $queryAddr, '--data-dir', $dataDir) `
        -RedirectStandardOutput $collectorOut -RedirectStandardError $collectorErr `
        -NoNewWindow -PassThru

    # 4. Readiness: poll the query port for TCP accept (up to 15s).
    $deadline = (Get-Date).AddSeconds(15)
    $ready = $false
    while ((Get-Date) -lt $deadline) {
        if ($collector.HasExited) { Fail "collector exited early with code $($collector.ExitCode)" }
        if (Test-TcpPortOpen $queryAddr) { $ready = $true; break }
        Start-Sleep -Milliseconds 250
    }
    if (-not $ready) { Fail "collector query port $queryAddr not accepting within 15s" }
    Write-Host 'Collector ready.'

    # 5. One agent export tick against the collector.
    @(
        "collector_endpoint = `"http://$otlpAddr`"",
        "node_id = `"$nodeId`"",
        'interval_secs = 1'
    ) | Set-Content -Path $agentToml -Encoding Ascii
    Write-Host 'Running crossx-agent run --once...'
    & $agentExe run --config $agentToml --once
    if ($LASTEXITCODE -ne 0) { Fail "crossx-agent run --once exited $LASTEXITCODE" }

    # 6. Query back. CLI contract: exit 0 = non-empty frames, exit 2 = empty.
    Write-Host 'Querying system.cpu.utilization...'
    $frames = & $collectorExe query --addr $queryAddr --metric system.cpu.utilization --node $nodeId --last-secs 120
    $queryExit = $LASTEXITCODE
    Write-Host "Query output: $frames"
    if ($queryExit -eq 2) { Fail 'query returned no frames (ingest -> storage -> query round-trip broke)' }
    if ($queryExit -ne 0) { Fail "query exited $queryExit" }

    # 7. Prometheus API leg (M4): query_range over the HTTP surface must
    # return a non-empty matrix for the same metric.
    Write-Host 'Querying Prometheus API query_range...'
    $nowSec = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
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

    Write-Host 'E2E OK'
    exit 0
} finally {
    if ($null -ne $collector -and -not $collector.HasExited) {
        Stop-Process -Id $collector.Id -Force -Confirm:$false
        $collector.WaitForExit()
    }
    if (Test-Path $workDir) {
        try { Remove-Item -Recurse -Force $workDir -Confirm:$false -ErrorAction Stop } catch {}
    }
}
