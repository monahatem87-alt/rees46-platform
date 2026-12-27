# Day 6 in one command (Windows PowerShell), from the project folder:
#   powershell -ExecutionPolicy Bypass -File scripts\day6.ps1
#
# What it does, in order, and prints PASS or FAIL for each part:
#   1. starts the stack (docker compose up -d)
#   2. restores the "before" run times from Airflow's history (only if they match the
#      original numbers; otherwise it writes nothing)
#   3. starts the streaming job (stream-processor)
#   4. sends 12,000 live events to Kafka and checks that every one was processed
#   5. crash test: stops the streaming job, sends 6,000 more, starts it again and
#      checks it caught up from its checkpoint: nothing lost, nothing counted twice
#   6. stops the streaming job again (to free memory)
# Takes about 5 minutes. Safe to run again.
param(
    [string]$Day = "2019-10-31",
    [switch]$SkipRestore
)
$ErrorActionPreference = "Continue"
Set-Location (Split-Path -Parent $PSScriptRoot)
$results = [ordered]@{}

function Step($text) { Write-Host ""; Write-Host "=== $text" -ForegroundColor Cyan }
function Done($name, $ok, $detail) {
    if ($ok) { Write-Host "PASS  $name  $detail" -ForegroundColor Green; $results[$name] = "PASS" }
    else     { Write-Host "FAIL  $name  $detail" -ForegroundColor Red;   $results[$name] = "FAIL" }
}
function Check([string[]]$CheckArgs) {
    $lines = & docker compose exec -T airflow-scheduler python -m jobs.stream.check @CheckArgs 2>&1 | ForEach-Object { "$_" }
    $script:lastExit = $LASTEXITCODE
    return $lines
}
function Value($lines, $name) {
    $m = $lines | Select-String -Pattern "$name=(\d+)" | Select-Object -Last 1
    if ($m) { return [int]$m.Matches[0].Groups[1].Value } else { return $null }
}
function Wait-StreamStarted($since) {
    for ($i = 0; $i -lt 36; $i++) {
        Start-Sleep -Seconds 5
        $log = & docker logs --since $since stream-processor 2>&1 | ForEach-Object { "$_" }
        if ($log | Select-String -SimpleMatch '"msg": "stream started"') { return $true }
    }
    return $false
}
function Send-And-Check($name, $maxEvents, [switch]$CrashTest) {
    $start = Value (Check @("total")) "TOTAL"
    if ($null -eq $start) { Done $name $false "could not read ops.stream_batches"; return }
    if ($CrashTest) {
        Write-Host "Stopping the streaming job (simulated crash)..."
        & docker compose --profile streaming stop stream-processor | Out-Null
    }
    Write-Host "Sending $maxEvents live events from $Day ..."
    $out = Check @("produce", "--day", $Day, "--max-events", "$maxEvents", "--events-per-sec", "400")
    $expected = Value $out "EXPECTED"
    if ($null -eq $expected) { $out | Select-Object -Last 5 | ForEach-Object { Write-Host $_ }; Done $name $false "producer failed"; return }
    Write-Host "Producer done: $expected events must be processed (duplicates are dropped)."
    if ($CrashTest) {
        Write-Host "Starting the streaming job again; it must continue from its checkpoint..."
        $since = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
        & docker compose --profile streaming start stream-processor | Out-Null
        if (-not (Wait-StreamStarted $since)) { Done $name $false "streaming job did not start again"; return }
    }
    $out = Check @("wait", "--start", "$start", "--expected", "$expected", "--timeout", "240")
    $out | Where-Object { $_ -notmatch "^\s+processed " } | ForEach-Object { Write-Host $_ }
    Done $name ($script:lastExit -eq 0) ""
}

Step "1/6 Start the stack"
& docker compose up -d
Done "stack" ($LASTEXITCODE -eq 0) ""

if (-not $SkipRestore) {
    Step "2/6 Restore the 'before' run times from Airflow history"
    $out = & docker compose exec -T airflow-scheduler airflow tasks test rees46_perf_restore_before restore_before_from_history 2026-12-27 2>&1 | ForEach-Object { "$_" }
    $ok = ($LASTEXITCODE -eq 0) -and ($out | Select-String -SimpleMatch "Restored ")
    $out | Select-String -Pattern "Attempts found|found \(runs|  OK|DIFFERENT|__whole_run__|Restored |nothing was written|No history" |
        ForEach-Object { Write-Host ($_.Line -replace '^.*? - ', '') }
    Done "restore before" $ok ""
}

Step "3/6 Start the streaming job"
$since = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
& docker compose --profile streaming up -d stream-processor
Done "stream start" (Wait-StreamStarted $since) ""

Step "4/6 Live events: 12,000 messages"
Send-And-Check "live events" 12000

Step "5/6 Crash test: 6,000 messages while the job is stopped"
Send-And-Check "crash test" 6000 -CrashTest

Step "6/6 Stop the streaming job (frees about 1 GB)"
& docker compose --profile streaming stop stream-processor | Out-Null
Done "stream stop" ($LASTEXITCODE -eq 0) ""

Write-Host ""
Write-Host "=== Summary" -ForegroundColor Cyan
$results.GetEnumerator() | ForEach-Object { Write-Host ("{0,-16} {1}" -f $_.Key, $_.Value) }
if ($results.Values -contains "FAIL") { Write-Host "DAY 6: FAIL (send a screenshot of this window)" -ForegroundColor Red; exit 1 }
Write-Host "DAY 6: PASS" -ForegroundColor Green
