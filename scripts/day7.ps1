# Day 7 in one command (Windows PowerShell), from the project folder:
#   powershell -ExecutionPolicy Bypass -File scripts\day7.ps1
#
# What it does, in order, and prints PASS or FAIL for each part:
#   1. starts the stack and builds the new dashboard container (first time: ~2 min)
#   2. builds the new dbt models: 2 gold tables + 10 bi views for the dashboards
#   3. checks every bi view has rows (what Power BI imports)
#   4. writes the dbt docs with the lineage graph to docs\dbt_docs.html (one file)
#   5. checks the Streamlit dashboard answers on http://localhost:8501
#   6. opens the dashboard, the dbt docs and the Power BI report
# Takes about 5 minutes. Safe to run again.
param([switch]$NoOpen)
$ErrorActionPreference = "Continue"
Set-Location (Split-Path -Parent $PSScriptRoot)
$results = [ordered]@{}

function Step($text) { Write-Host ""; Write-Host "=== $text" -ForegroundColor Cyan }
function Done($name, $ok, $detail) {
    if ($ok) { Write-Host "PASS  $name  $detail" -ForegroundColor Green; $results[$name] = "PASS" }
    else     { Write-Host "FAIL  $name  $detail" -ForegroundColor Red;   $results[$name] = "FAIL" }
}
function Dbt($dbtArgs) {
    $cmd = 'cd $DBT_PROJECT_DIR && $DBT_BIN ' + $dbtArgs
    $out = & docker compose exec -T airflow-scheduler bash -c $cmd 2>&1 | ForEach-Object { "$_" }
    $script:lastExit = $LASTEXITCODE
    return $out
}

Step "1/6 Start the stack and build the dashboard container"
& docker compose up -d --build
Done "stack" ($LASTEXITCODE -eq 0) ""

Step "2/6 Build the new dbt models (gold aggregates + bi views)"
$out = Dbt "build -s agg_daily_product agg_hourly_activity path:models/bi"
$out | Select-String -Pattern "OK created|OK loaded|PASS |FAIL |ERROR|Done\." | ForEach-Object { Write-Host ($_.Line -replace '^\S*\s+', '') }
Done "dbt models" ($script:lastExit -eq 0) ""

Step "3/6 Check the dashboard data"
$out = & docker compose exec -T airflow-scheduler python -m jobs.bi_check 2>&1 | ForEach-Object { "$_" }
$out | ForEach-Object { Write-Host $_ }
Done "bi views" ($LASTEXITCODE -eq 0) ""

Step "4/6 dbt docs with the lineage graph -> docs\dbt_docs.html"
$out = Dbt "docs generate --static --target-path /tmp/dbt-docs -q"
$ok = $script:lastExit -eq 0
if ($ok) {
    & docker cp airflow-scheduler:/tmp/dbt-docs/static_index.html docs/dbt_docs.html | Out-Null
    $ok = ($LASTEXITCODE -eq 0) -and (Test-Path docs/dbt_docs.html)
} else { $out | Select-Object -Last 10 | ForEach-Object { Write-Host $_ } }
Done "dbt docs" $ok ""

Step "5/6 Streamlit dashboard on http://localhost:8501"
$port = 8501
$envPort = Get-Content .env -ErrorAction SilentlyContinue | Select-String -Pattern '^DASHBOARD_PORT=(\d+)'
if ($envPort) { $port = [int]$envPort.Matches[0].Groups[1].Value }
$healthy = $false
for ($i = 0; $i -lt 24 -and -not $healthy; $i++) {
    try {
        $r = Invoke-WebRequest -UseBasicParsing -TimeoutSec 5 "http://localhost:$port/_stcore/health"
        $healthy = ($r.StatusCode -eq 200)
    } catch { Start-Sleep -Seconds 5 }
}
Done "dashboard" $healthy "http://localhost:$port"

Step "6/6 Open the results"
if (-not $NoOpen) {
    try { if ($healthy) { Start-Process "http://localhost:$port" -ErrorAction Stop } } catch { }
    try { if (Test-Path docs/dbt_docs.html) { Start-Process (Resolve-Path docs/dbt_docs.html) -ErrorAction Stop } } catch { }
    try {
        Start-Process (Resolve-Path powerbi/REES46.pbip) -ErrorAction Stop
        Write-Host "Power BI is opening powerbi\REES46.pbip."
        Write-Host "  When it asks: Database -> user dw_etl, password = DW_PASSWORD from .env -> Connect,"
        Write-Host "  OK if it asks about encryption, then Home -> Refresh. Details: docs\powerbi.md"
    } catch {
        Write-Host "Power BI Desktop is not installed (or .pbip is not linked to it). Open powerbi\REES46.pbip by hand later."
    }
}

Write-Host ""
Write-Host "=== Summary" -ForegroundColor Cyan
$results.GetEnumerator() | ForEach-Object { Write-Host ("{0,-12} {1}" -f $_.Key, $_.Value) }
if ($results.Values -contains "FAIL") { Write-Host "DAY 7: FAIL (send a screenshot of this window)" -ForegroundColor Red; exit 1 }
Write-Host "DAY 7: PASS" -ForegroundColor Green
