#!/usr/bin/env pwsh
<#
  ETL4 dashboard presentation driver.

  Three modes:
    -Mode Step      open one dashboard at a time, advance on Enter (default)
    -Mode Playlist  build a Grafana playlist and run it in kiosk mode
    -Mode Check     verify the stack and the data behind every panel, open nothing

  Examples:
    pwsh etl4/infra/present_dashboards.ps1
    pwsh etl4/infra/present_dashboards.ps1 -Mode Playlist -Interval 45s
    pwsh etl4/infra/present_dashboards.ps1 -Mode Check
    pwsh etl4/infra/present_dashboards.ps1 -Only accuracy, analyst

  The script never writes to Postgres and never restarts a container.
#>
[CmdletBinding()]
param(
    [ValidateSet('Step', 'Playlist', 'Check')]
    [string]$Mode = 'Step',

    [string]$Interval = '40s',

    # Substrings of the dashboard keys below; empty means all, in order.
    [string[]]$Only = @(),

    [string]$Grafana = 'http://localhost:3000',

    # Pinned so a demo never depends on a remembered time picker.
    [string]$From = '2022-06-01',
    [string]$To = '2026-12-31',

    [switch]$NoKiosk
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Continue'

$Root = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$EnvFile = Join-Path $Root 'etl4\.env'

# ---------------------------------------------------------------- presentation
# Order is the running order of the talk: what we built, what came in,
# how it was ingested, what the pipeline produced, the core trade-off,
# the analyst reading, the trajectories themselves, then the host.
$Order = @(
    @{ key = 'pipeline';   uid = 'etl4-de-pipeline';        title = 'DE Pipeline (End-to-End)';  say = 'Medallion architecture: sources, ingest, bronze, silver vault, gold marts, Postgres.' }
    @{ key = 'throughput'; uid = 'etl4-ingest-throughput';  title = 'Ingest Throughput';         say = 'Live Kafka producer rates, drops by reason, produce latency p50/p95/p99.' }
    @{ key = 'comparison'; uid = 'etl4-ingest-comparison';  title = 'Ingest Comparison';         say = 'Batch archive pull against live REST streaming: volume, wall time, bytes.' }
    @{ key = 'results';    uid = 'etl4-pipeline-results';   title = 'Pipeline Results';          say = 'Per-run telemetry for the reconstruction matrix and the deviation detector.' }
    @{ key = 'accuracy';   uid = 'etl4-accuracy-cost';      title = 'Accuracy vs Cost (WI-1)';   say = 'The project question: accuracy against compute cost, and the Pareto frontier.' }
    @{ key = 'analyst';    uid = 'etl4-analyst-view';       title = 'Aviation Insights';         say = 'Fleet composition, altitude and speed distributions, continuity by method.' }
    @{ key = 'paths';      uid = 'etl4-flight-paths';       title = 'Flight Paths';              say = 'Reconstructed trajectories on the map, raw against smoothed.' }
    @{ key = 'resources';  uid = 'etl4-system-resources';   title = 'System Resources';          say = 'Host CPU, memory and disk during a run, scraped by Prometheus.' }
)

# ------------------------------------------------------------------- utilities
function Read-DotEnv([string]$path) {
    $map = @{}
    if (-not (Test-Path $path)) { return $map }
    foreach ($line in Get-Content $path) {
        $t = $line.Trim()
        if ($t -eq '' -or $t.StartsWith('#') -or -not $t.Contains('=')) { continue }
        $i = $t.IndexOf('=')
        $map[$t.Substring(0, $i).Trim()] = $t.Substring($i + 1).Trim()
    }
    return $map
}

function Get-AuthHeader([string]$user, [string]$pass) {
    $raw = [Text.Encoding]::UTF8.GetBytes("${user}:${pass}")
    return @{ Authorization = 'Basic ' + [Convert]::ToBase64String($raw) }
}

function Invoke-Grafana([string]$path, [string]$method = 'Get', $body = $null) {
    $args = @{
        Uri             = "$Grafana$path"
        Method          = $method
        Headers         = $script:Auth
        UseBasicParsing = $true
        TimeoutSec      = 30
    }
    if ($null -ne $body) {
        $args.Body = ($body | ConvertTo-Json -Depth 8 -Compress)
        $args.ContentType = 'application/json'
    }
    return Invoke-RestMethod @args
}

function Write-Head([string]$text) {
    Write-Host ''
    Write-Host ('-' * 72)
    Write-Host $text
    Write-Host ('-' * 72)
}

function Get-Browser {
    $c = @(
        "$env:ProgramFiles (x86)\Microsoft\Edge\Application\msedge.exe",
        "$env:ProgramFiles\Microsoft\Edge\Application\msedge.exe",
        "$env:ProgramFiles\Google\Chrome\Application\chrome.exe",
        "${env:ProgramFiles(x86)}\Google\Chrome\Application\chrome.exe"
    )
    foreach ($p in $c) { if (Test-Path $p) { return $p } }
    return $null
}

function Build-Url([string]$uid) {
    $q = "orgId=1&from=$From&to=$To"
    if (-not $NoKiosk) { $q = "$q&kiosk" }
    return "$Grafana/d/$uid/?$q"
}

# ----------------------------------------------------------------- preflight
$envMap = Read-DotEnv $EnvFile
$gpass = 'admin'
if ($envMap.ContainsKey('GRAFANA_PASSWORD')) { $gpass = $envMap['GRAFANA_PASSWORD'] }
$script:Auth = Get-AuthHeader 'admin' $gpass

Write-Head 'ETL4 presentation preflight'

# 1. containers
$needed = @('etl4-grafana', 'etl4-postgres', 'etl4-prometheus')
$running = @(docker ps --format '{{.Names}}')
$missing = @($needed | Where-Object { $running -notcontains $_ })
if ($missing.Count -gt 0) {
    Write-Host ("  containers down: " + ($missing -join ', '))
    Write-Host '  start them first:'
    Write-Host '    docker compose -f etl4/infra/docker-compose.yml up -d'
    exit 1
}
Write-Host ("  containers        " + ($needed -join ', ') + '  up')

# 2. grafana reachable and the credential works
try {
    $h = Invoke-RestMethod -Uri "$Grafana/api/health" -UseBasicParsing -TimeoutSec 10
    Write-Host ("  grafana           " + $h.version + '  database=' + $h.database)
}
catch {
    Write-Host "  grafana           NOT REACHABLE at $Grafana"
    exit 1
}

try {
    $null = Invoke-Grafana '/api/datasources'
    Write-Host '  credential        admin accepted'
}
catch {
    Write-Host '  credential        REJECTED for user admin'
    Write-Host '  Grafana locks the account for five minutes after five bad attempts.'
    Write-Host '  Reset it and do not retry in the browser meanwhile:'
    Write-Host ('    docker exec etl4-grafana grafana cli admin reset-admin-password ' + $gpass)
    exit 1
}

# 3. every dashboard present
$found = Invoke-Grafana '/api/search?type=dash-db&limit=100'
$uids = @($found | ForEach-Object { $_.uid })
foreach ($d in $Order) {
    $mark = 'MISSING'
    if ($uids -contains $d.uid) { $mark = 'ok' }
    Write-Host ("  {0,-18}{1}" -f $d.key, $mark)
}

# 4. the data behind the panels
Write-Head 'Data behind the panels'
$pw = ''
if ($envMap.ContainsKey('POSTGRES_PASSWORD')) { $pw = $envMap['POSTGRES_PASSWORD'] }
$user = 'etl4'
if ($envMap.ContainsKey('POSTGRES_USER')) { $user = $envMap['POSTGRES_USER'] }
$db = 'etl4'
if ($envMap.ContainsKey('POSTGRES_DB')) { $db = $envMap['POSTGRES_DB'] }

$tables = @('dim_aircraft', 'fact_trajectory_enriched', 'fact_experiment_result',
    'eval_results', 'pipeline_runs', 'ingest_runs', 'scale_runs',
    'pipeline_volumes', 'deviation_events')
$sql = ($tables | ForEach-Object { "select '$_' t, count(*) n from $_" }) -join ' union all '
$out = docker exec -e "PGPASSWORD=$pw" etl4-postgres psql -U $user -d $db -tAF '|' -c "$sql order by 1"
foreach ($line in $out) {
    if ($line -notmatch '\|') { continue }
    $parts = $line.Split('|')
    $note = ''
    if ([int]$parts[1] -eq 0) { $note = '   EMPTY - its panels will read No data' }
    Write-Host ("  {0,-26}{1,12}{2}" -f $parts[0], $parts[1], $note)
}

if ($Mode -eq 'Check') {
    Write-Head 'Check only. Nothing opened.'
    exit 0
}

# ------------------------------------------------------------------ selection
$plan = $Order
if ($Only.Count -gt 0) {
    $plan = @()
    foreach ($want in $Only) {
        foreach ($d in $Order) {
            if ($d.key -like "*$want*" -and $plan -notcontains $d) { $plan += $d }
        }
    }
    if ($plan.Count -eq 0) {
        Write-Host ''
        Write-Host ("  no dashboard key matched: " + ($Only -join ', '))
        Write-Host ("  keys: " + (($Order | ForEach-Object { $_.key }) -join ', '))
        exit 1
    }
}

$browser = Get-Browser
if ($null -eq $browser) { Write-Host '  no Edge or Chrome found; using the default handler' }

# ------------------------------------------------------------------- playlist
if ($Mode -eq 'Playlist') {
    Write-Head ('Playlist mode, ' + $Interval + ' per dashboard')

    $existing = Invoke-Grafana '/api/playlists'
    foreach ($p in $existing) {
        if ($p.name -eq 'ETL4 Presentation') {
            try { $null = Invoke-Grafana ('/api/playlists/' + $p.uid) 'Delete' } catch {}
        }
    }

    $items = @()
    $i = 0
    foreach ($d in $plan) {
        $items += @{ type = 'dashboard_by_uid'; value = $d.uid; order = $i; title = $d.title }
        $i++
    }
    $made = Invoke-Grafana '/api/playlists' 'Post' @{
        name = 'ETL4 Presentation'; interval = $Interval; items = $items
    }
    Write-Host ('  playlist uid      ' + $made.uid)
    foreach ($d in $plan) { Write-Host ('  ' + $d.title) }

    $mode = 'normal'
    if (-not $NoKiosk) { $mode = 'kiosk' }
    $url = "$Grafana/playlists/play/" + $made.uid + "?kiosk=" + $mode
    Write-Host ''
    Write-Host ('  opening ' + $url)
    if ($null -ne $browser) { Start-Process $browser -ArgumentList @('--new-window', $url) }
    else { Start-Process $url }
    Write-Host '  Escape leaves kiosk mode. Left and right arrows step through.'
    exit 0
}

# ----------------------------------------------------------------- step mode
Write-Head ('Step mode, ' + $plan.Count + ' dashboards. Enter advances, Q quits.')
$n = 0
foreach ($d in $plan) {
    $n++
    $url = Build-Url $d.uid
    Write-Host ''
    Write-Host ("  [{0}/{1}] {2}" -f $n, $plan.Count, $d.title)
    Write-Host ("          " + $d.say)
    Write-Host ("          " + $url)
    if ($null -ne $browser) { Start-Process $browser -ArgumentList @('--new-window', $url) }
    else { Start-Process $url }

    if ($n -lt $plan.Count) {
        $k = Read-Host '          Enter for the next one, Q to stop'
        if ($k -match '^[Qq]') { break }
    }
}

Write-Head 'End of the running order.'
Write-Host '  Escape leaves kiosk mode if a panel needs a closer look.'
