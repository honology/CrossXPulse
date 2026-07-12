# M3 interop E2E (plan task M3.E): telemetry over the crossx-relay.
#
# Proves the relay transport path end to end across THREE languages:
#   crossx-agent (Rust) --registers--> crossx-relay (Go) <--dials-- pulse-collector (Rust)
# The agent's DIRECT collector_endpoint points at a dead port, so any samples
# that reach the collector's query API MUST have travelled over the relay.
#
# Legs: (1) happy path — samples flow over relay; (2) collector restart —
# agent WAL backfills over relay; (3) relay restart — agent re-registers and
# collector redials. Prints "E2E RELAY OK" and exits 0 on success.
$ErrorActionPreference = 'Stop'

$pulseRepo = Split-Path -Parent $PSScriptRoot
$root      = Split-Path -Parent $pulseRepo
$agentRepo = Join-Path $root 'crossx-agent'
$relayRepo = Join-Path $root 'crossx-relay'

$collectorExe = Join-Path $pulseRepo 'target\release\pulse-collector.exe'
$agentExe     = Join-Path $agentRepo 'target\release\crossx-agent.exe'
$relayExe     = Join-Path $relayRepo 'relay.exe'
$devmatExe    = Join-Path $relayRepo 'devmaterial.exe'

$relayAddr = '127.0.0.1:8443'
$queryAddr = '127.0.0.1:4600'
$otlpAddr  = '127.0.0.1:4319'   # collector's DIRECT OTLP bind — unused in relay mode, just must not clash
$deadPort  = 'http://127.0.0.1:59999'  # agent's direct endpoint: intentionally dead
$nodeId    = 'e2e-node'

$workDir   = Join-Path ([System.IO.Path]::GetTempPath()) ('pulse-relay-e2e-' + [Guid]::NewGuid().ToString('N'))
$dataDir   = Join-Path $workDir 'pulse-data'
$mat       = Join-Path $workDir 'material'
$collLog   = Join-Path $workDir 'collector.log'
$collErr   = Join-Path $workDir 'collector.err'
$relayLog  = Join-Path $workDir 'relay.log'
$relayErr  = Join-Path $workDir 'relay.err'
$agentToml = Join-Path $workDir 'agent.toml'
$collToml  = Join-Path $workDir 'collector.toml'

$relay = $null; $collector = $null; $agent = $null

function Test-Port([string]$addr) {
    $p = $addr.Split(':'); $c = New-Object System.Net.Sockets.TcpClient
    try {
        $a = $c.BeginConnect($p[0], [int]$p[1], $null, $null)
        if ($a.AsyncWaitHandle.WaitOne(500) -and $c.Connected) { $c.EndConnect($a); return $true }
        return $false
    } catch { return $false } finally { $c.Close() }
}
function Wait-Port([string]$addr, [int]$secs) {
    $end = (Get-Date).AddSeconds($secs)
    while ((Get-Date) -lt $end) { if (Test-Port $addr) { return $true }; Start-Sleep -Milliseconds 250 }
    return $false
}
function Stop-Proc($p) { if ($null -ne $p -and -not $p.HasExited) { Stop-Process -Id $p.Id -Force -Confirm:$false; try { $p.WaitForExit() } catch {} } }
function Dump-Logs { foreach ($l in @($relayLog,$relayErr,$collLog,$collErr)) { if (Test-Path $l) { $t = Get-Content $l -Raw; if ($t) { Write-Host "--- $(Split-Path -Leaf $l) ---"; Write-Host $t } } } }
function Fail([string]$m) { Write-Host "E2E RELAY FAIL: $m"; Dump-Logs; exit 1 }

# Query the collector; return $true iff non-empty frames (query exit 0).
function Has-Samples {
    & $collectorExe query --addr $queryAddr --metric system.cpu.utilization --node $nodeId --last-secs 120 | Out-Null
    return ($LASTEXITCODE -eq 0)
}
function Wait-Samples([int]$secs) {
    $end = (Get-Date).AddSeconds($secs)
    while ((Get-Date) -lt $end) { if (Has-Samples) { return $true }; Start-Sleep -Seconds 2 }
    return $false
}

function Start-Collector {
    $script:collector = Start-Process -FilePath $collectorExe `
        -ArgumentList @('serve','--config', $collToml) `
        -RedirectStandardOutput $collLog -RedirectStandardError $collErr -NoNewWindow -PassThru
}
function Start-Relay {
    $script:relay = Start-Process -FilePath $relayExe `
        -ArgumentList @('-listen', $relayAddr, '-peers', (Join-Path $mat 'peers.json'), '-cert', (Join-Path $mat 'relay-cert.pem'), '-key', (Join-Path $mat 'relay-key.pem')) `
        -RedirectStandardOutput $relayLog -RedirectStandardError $relayErr -NoNewWindow -PassThru
}

try {
    Write-Host '[1/8] building binaries...'
    Push-Location $pulseRepo; cargo build --release -p pulse-collector; if ($LASTEXITCODE) { Pop-Location; Fail 'collector build' }; Pop-Location
    Push-Location $agentRepo; cargo build --release -p crossx-agent;   if ($LASTEXITCODE) { Pop-Location; Fail 'agent build' };   Pop-Location
    Push-Location $relayRepo
    go build -o relay.exe ./cmd/relay;            if ($LASTEXITCODE) { Pop-Location; Fail 'relay build' }
    go build -o devmaterial.exe ./cmd/devmaterial; if ($LASTEXITCODE) { Pop-Location; Fail 'devmaterial build' }
    Pop-Location

    New-Item -ItemType Directory -Force $dataDir | Out-Null
    New-Item -ItemType Directory -Force $mat | Out-Null

    Write-Host '[2/8] generating relay material...'
    & $devmatExe -out $mat; if ($LASTEXITCODE) { Fail 'devmaterial run' }

    # Collector dials the relay as the desktop principal; agent registers as the agent principal.
    @(
        "otlp_bind = `"$otlpAddr`""
        "query_bind = `"$queryAddr`""
        "data_dir = `"$($dataDir -replace '\\','/')`""
        ''
        '[relay]'
        'enabled = true'
        "addr = `"$relayAddr`""
        "root_cert = `"$(( Join-Path $mat 'relay-cert.pem') -replace '\\','/')`""
        "key_file = `"$(( Join-Path $mat 'desktop.ed25519') -replace '\\','/')`""
        'principal = "desktop-e2e"'
        "targets = [`"$nodeId`"]"
        'telemetry_port = 4317'
    ) | Set-Content -Path $collToml -Encoding Ascii

    @(
        "collector_endpoint = `"$deadPort`""   # intentionally dead: relay is the only working path
        "node_id = `"$nodeId`""
        'interval_secs = 2'
        ''
        '[relay]'
        'enabled = true'
        "addr = `"$relayAddr`""
        "root_cert = `"$(( Join-Path $mat 'relay-cert.pem') -replace '\\','/')`""
        "key_file = `"$(( Join-Path $mat 'agent.ed25519') -replace '\\','/')`""
        'principal = "agent-e2e"'
        "target_id = `"$nodeId`""
        'telemetry_port = 4317'
    ) | Set-Content -Path $agentToml -Encoding Ascii

    Write-Host '[3/8] starting relay...'
    Start-Relay
    if (-not (Wait-Port $relayAddr 15)) { Fail 'relay not listening' }

    Write-Host '[4/8] starting collector (relay dial mode)...'
    Start-Collector
    if (-not (Wait-Port $queryAddr 15)) { Fail 'collector query port not ready' }

    Write-Host '[5/8] starting agent (relay register mode, dead direct endpoint)...'
    $agent = Start-Process -FilePath $agentExe -ArgumentList @('run','--config', $agentToml) -NoNewWindow -PassThru

    Write-Host '[6/8] leg 1 — waiting for samples over relay (60s)...'
    if (-not (Wait-Samples 60)) { Fail 'no samples arrived over relay (leg 1)' }
    Write-Host '      leg 1 OK: telemetry flowed over the relay.'

    Write-Host '[7/8] leg 2 — collector restart (agent WAL backfill over relay)...'
    Stop-Proc $collector; Start-Sleep -Seconds 8
    Start-Collector
    if (-not (Wait-Port $queryAddr 15)) { Fail 'collector query port not ready after restart' }
    if (-not (Wait-Samples 60)) { Fail 'no samples after collector restart (leg 2)' }
    Write-Host '      leg 2 OK: samples resumed after collector restart.'

    Write-Host '[8/8] leg 3 — relay restart (agent re-register + collector redial)...'
    Stop-Proc $relay; Start-Sleep -Seconds 8
    Start-Relay
    if (-not (Wait-Port $relayAddr 15)) { Fail 'relay not listening after restart' }
    if (-not (Wait-Samples 90)) { Fail 'no samples after relay restart (leg 3)' }
    Write-Host '      leg 3 OK: recovered after relay restart.'

    Write-Host 'E2E RELAY OK'
    exit 0
} finally {
    Stop-Proc $agent; Stop-Proc $collector; Stop-Proc $relay
    if (Test-Path $workDir) { try { Remove-Item -Recurse -Force $workDir -Confirm:$false -ErrorAction Stop } catch {} }
}
