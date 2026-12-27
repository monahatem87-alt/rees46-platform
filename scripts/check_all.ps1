# Health check of the whole project in one command (Windows PowerShell), from the project folder:
#   powershell -ExecutionPolicy Bypass -File scripts\check_all.ps1
#
# Use it on day 8 and again before the demo. It changes no data. PASS or FAIL for each part:
#   1. the stack is up (docker compose up -d)
#   2. every Airflow DAG loads without import errors
#   3. the unit tests pass (pytest inside the spark-master container)
#   4. every dbt data test passes on the whole warehouse (dbt test)
#   5. the dashboard data is there (bi views, headline numbers)
#   6. the Streamlit dashboard answers
# Takes about 3 to 5 minutes.
$ErrorActionPreference = "Continue"
Set-Location (Split-Path -Parent $PSScriptRoot)
$results = [ordered]@{}

function Step($text) { Write-Host ""; Write-Host "=== $text" -ForegroundColor Cyan }
function Done($name, $ok, $detail) {
    if ($ok) { Write-Host "PASS  $name  $detail" -ForegroundColor Green; $results[$name] = "PASS" }
    else     { Write-Host "FAIL  $name  $detail" -ForegroundColor Red;   $results[$name] = "FAIL" }
}

Step "1/6 Start the stack"
& docker compose up -d
Done "stack" ($LASTEXITCODE -eq 0) ""

Step "2/6 Airflow DAGs load"
$out = & docker compose exec -T airflow-scheduler airflow dags list-import-errors 2>&1 | ForEach-Object { "$_" }
$noErrors = ($LASTEXITCODE -eq 0) -and ($out | Select-String -SimpleMatch "No data found")
if (-not $noErrors) { $out | Select-Object -Last 15 | ForEach-Object { Write-Host $_ } }
$dags = & docker compose exec -T airflow-scheduler airflow dags list -o plain 2>$null | Select-String -Pattern "^\s*(platform_|rees46_)"
Done "airflow dags" $noErrors "$(@($dags).Count) DAGs"

Step "3/6 Unit tests"
$out = & docker compose exec -T spark-master python -m pytest -q -p no:cacheprovider 2>&1 | ForEach-Object { "$_" }
$ok = $LASTEXITCODE -eq 0
$out | Select-Object -Last 3 | ForEach-Object { Write-Host $_ }
Done "unit tests" $ok ""

Step "4/6 dbt data tests on the whole warehouse"
$cmd = 'cd $DBT_PROJECT_DIR && $DBT_BIN test --target-path /tmp/dbt-check'
$out = & docker compose exec -T airflow-scheduler bash -c $cmd 2>&1 | ForEach-Object { "$_" }
$ok = $LASTEXITCODE -eq 0
$out | Select-String -Pattern "FAIL |ERROR|Done\." | ForEach-Object { Write-Host ($_.Line -replace '^\S*\s+', '') }
Done "dbt tests" $ok ""

Step "5/6 Dashboard data"
$out = & docker compose exec -T airflow-scheduler python -m jobs.bi_check 2>&1 | ForEach-Object { "$_" }
$ok = $LASTEXITCODE -eq 0
$out | ForEach-Object { Write-Host $_ }
Done "bi views" $ok ""

Step "6/6 Streamlit dashboard"
$port = 8501
$envPort = Get-Content .env -ErrorAction SilentlyContinue | Select-String -Pattern '^DASHBOARD_PORT=(\d+)'
if ($envPort) { $port = [int]$envPort.Matches[0].Groups[1].Value }
$healthy = $false
for ($i = 0; $i -lt 12 -and -not $healthy; $i++) {
    try {
        $r = Invoke-WebRequest -UseBasicParsing -TimeoutSec 5 "http://localhost:$port/_stcore/health"
        $healthy = ($r.StatusCode -eq 200)
    } catch { Start-Sleep -Seconds 5 }
}
Done "dashboard" $healthy "http://localhost:$port"

Write-Host ""
Write-Host "=== Summary" -ForegroundColor Cyan
$results.GetEnumerator() | ForEach-Object { Write-Host ("{0,-13} {1}" -f $_.Key, $_.Value) }
if ($results.Values -contains "FAIL") { Write-Host "CHECK: FAIL (send a screenshot of this window)" -ForegroundColor Red; exit 1 }
Write-Host "CHECK: PASS" -ForegroundColor Green
