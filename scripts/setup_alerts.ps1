# Turn on the Telegram failure alert in one command (Windows PowerShell), from the project folder:
#   powershell -ExecutionPolicy Bypass -File scripts\setup_alerts.ps1
#
# Before: in Telegram, open @BotFather, send /newbot, choose a name, copy the token,
# then open your new bot and send it any message (for example "hi").
#
# What it does, and prints PASS or FAIL for each part:
#   1. asks for the bot token (typing is hidden) and checks it with Telegram
#   2. finds your chat id by itself (from the message you sent to the bot)
#   3. writes TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID into .env (no other line changes)
#   4. restarts the Airflow containers so they read the new values
#   5. sends a direct test message
#   6. triggers rees46_alert_test (fails on purpose) and checks the alert was sent
param([string]$ApiBase = "https://api.telegram.org", [string]$Token = "")   # -Token only for automated tests
$ErrorActionPreference = "Continue"
Set-Location (Split-Path -Parent $PSScriptRoot)
$results = [ordered]@{}

function Step($text) { Write-Host ""; Write-Host "=== $text" -ForegroundColor Cyan }
function Done($name, $ok, $detail) {
    if ($ok) { Write-Host "PASS  $name  $detail" -ForegroundColor Green; $results[$name] = "PASS" }
    else     { Write-Host "FAIL  $name  $detail" -ForegroundColor Red;   $results[$name] = "FAIL" }
}
function Finish {
    Write-Host ""
    Write-Host "=== Summary" -ForegroundColor Cyan
    $results.GetEnumerator() | ForEach-Object { Write-Host ("{0,-14} {1}" -f $_.Key, $_.Value) }
    if ($results.Values -contains "FAIL") { Write-Host "ALERTS: FAIL (send a screenshot of this window; the token is never printed)" -ForegroundColor Red; exit 1 }
    Write-Host "ALERTS: PASS" -ForegroundColor Green; exit 0
}
function Set-EnvLine($lines, $name, $value) {
    $found = $false
    $out = foreach ($l in $lines) {
        if ($l -match "^\s*$name\s*=") { $found = $true; "$name=$value" } else { $l }
    }
    if (-not $found) { $out = @($out) + "$name=$value" }
    return ,@($out)
}
try { [Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12 } catch { }

if (-not (Test-Path .env)) { Write-Host ".env not found. Run this from the project folder." -ForegroundColor Red; exit 1 }

Step "1/6 Bot token"
if ($Token) { $token = $Token.Trim() } else {
    $secure = Read-Host "Paste the bot token from @BotFather (it stays hidden)" -AsSecureString
    $token = [Runtime.InteropServices.Marshal]::PtrToStringBSTR([Runtime.InteropServices.Marshal]::SecureStringToBSTR($secure)).Trim()
}
$bot = $null
try { $bot = Invoke-RestMethod -TimeoutSec 15 "$ApiBase/bot$token/getMe" } catch { }
if (-not ($bot -and $bot.ok)) { Done "token" $false "Telegram did not accept this token. Copy it again from @BotFather."; Finish }
Done "token" $true "bot @$($bot.result.username)"

Step "2/6 Find your chat id"
$chatId = $null
for ($i = 0; $i -lt 12 -and -not $chatId; $i++) {
    try {
        $upd = Invoke-RestMethod -TimeoutSec 15 "$ApiBase/bot$token/getUpdates"
        $msgs = @($upd.result | Where-Object { $_.message } | ForEach-Object { $_.message })
        if ($msgs.Count -gt 0) { $chatId = [string]$msgs[-1].chat.id }
    } catch { }
    if (-not $chatId) {
        if ($i -eq 0) { Write-Host "No message yet. Open @$($bot.result.username) in Telegram and send it any message; waiting up to 1 minute..." }
        Start-Sleep -Seconds 5
    }
}
Done "chat id" ([bool]$chatId) $(if ($chatId) { "found" } else { "no message reached the bot" })
if (-not $chatId) { Finish }

Step "3/6 Save to .env"
$path = (Resolve-Path .env).Path
$lines = [IO.File]::ReadAllLines($path)
$lines = Set-EnvLine $lines "TELEGRAM_BOT_TOKEN" $token
$lines = Set-EnvLine $lines "TELEGRAM_CHAT_ID" $chatId
[IO.File]::WriteAllLines($path, [string[]]$lines, (New-Object Text.UTF8Encoding($false)))   # no BOM
$check = Get-Content .env | Select-String -Pattern '^TELEGRAM_(BOT_TOKEN|CHAT_ID)=.+'
Done ".env" (@($check).Count -eq 2) "2 lines set, the rest unchanged"

Step "4/6 Restart Airflow with the new settings"
& docker compose up -d
$ok = $LASTEXITCODE -eq 0
$seen = & docker compose exec -T airflow-scheduler bash -c 'test -n "$TELEGRAM_BOT_TOKEN" && test -n "$TELEGRAM_CHAT_ID" && echo SET' 2>$null
Done "restart" ($ok -and ($seen -match "SET")) ""

Step "5/6 Direct test message"
$sent = $null
try {
    $body = @{ chat_id = $chatId; text = "REES46 platform: alerts are on. Failures will be reported here." } | ConvertTo-Json
    $sent = Invoke-RestMethod -TimeoutSec 15 -Method Post -ContentType "application/json; charset=utf-8" -Body $body "$ApiBase/bot$token/sendMessage"
} catch { }
Done "test message" ($sent -and $sent.ok) "check Telegram"

Step "6/6 Real failure alert from Airflow (rees46_alert_test fails on purpose)"
$runId = "alert_check_" + (Get-Date).ToUniversalTime().ToString("yyyyMMddTHHmmss")
& docker compose exec -T airflow-scheduler airflow dags unpause rees46_alert_test 2>$null | Out-Null
& docker compose exec -T airflow-scheduler airflow dags trigger rees46_alert_test -r $runId 2>$null | Out-Null
$state = ""
for ($i = 0; $i -lt 36 -and $state -notin @("failed", "success"); $i++) {
    Start-Sleep -Seconds 5
    $state = (& docker compose exec -T airflow-scheduler airflow tasks state rees46_alert_test fail_on_purpose $runId 2>$null |
        Select-Object -Last 1) -as [string]
    $state = "$state".Trim()
}
$cmd = "grep -rl 'Telegram alert sent' /opt/airflow/logs/dag_id=rees46_alert_test/run_id=$runId/ 2>/dev/null | head -1"
$log = & docker compose exec -T airflow-scheduler bash -c $cmd 2>$null
Done "airflow alert" (($state -eq "failed") -and [bool]$log) "task state: $state; you should get a 'Pipeline failed' message in Telegram"

Finish
