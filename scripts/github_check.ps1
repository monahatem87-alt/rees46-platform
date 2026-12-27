# Safety check before the first push to GitHub (Windows PowerShell), from the project folder:
#   powershell -ExecutionPolicy Bypass -File scripts\github_check.ps1
#
# It changes nothing and pushes nothing. PASS or FAIL for each part:
#   1. git is installed and this folder is the project's git repository
#   2. .env and the data folder are ignored by git
#   3. no commit in the whole history contains .env, data files or exported Power BI files
#   4. none of the passwords or tokens in your .env appears in any commit
#   5. what is not committed yet (only shown)
# When everything is PASS it prints the exact commands to push.
$ErrorActionPreference = "Continue"
Set-Location (Split-Path -Parent $PSScriptRoot)
$results = [ordered]@{}

function Step($text) { Write-Host ""; Write-Host "=== $text" -ForegroundColor Cyan }
function Done($name, $ok, $detail) {
    if ($ok) { Write-Host "PASS  $name  $detail" -ForegroundColor Green; $results[$name] = "PASS" }
    else     { Write-Host "FAIL  $name  $detail" -ForegroundColor Red;   $results[$name] = "FAIL" }
}

Step "1/5 git"
$ver = & git --version 2>$null
if (-not $ver) {
    Done "git" $false "git is not installed. Install 'Git for Windows' from https://git-scm.com/download/win, then open a new PowerShell and run this again."
    exit 1
}
$inside = (& git rev-parse --is-inside-work-tree 2>$null) -eq "true"
$commits = [int](& git rev-list --all --count 2>$null)
Done "git" ($inside -and $commits -gt 0) "$ver, $commits commits"
if (-not $inside) { exit 1 }

Step "2/5 .env and data are ignored"
& git check-ignore -q .env;                              $envIgnored  = $LASTEXITCODE -eq 0
& git check-ignore -q data/source/2019-Oct.csv;          $dataIgnored = $LASTEXITCODE -eq 0
& git check-ignore -q data/landing/rees46_events/x.csv.gz; $landIgnored = $LASTEXITCODE -eq 0
Done "ignore rules" ($envIgnored -and $dataIgnored -and $landIgnored) ""

Step "3/5 No secret or data file in any commit"
$paths = & git log --all --name-only --format="" 2>$null | Where-Object { $_ } | Sort-Object -Unique
$bad = $paths | Where-Object {
    ($_ -match '(^|/)\.env$') -or
    (($_ -match '^data/') -and ($_ -notmatch '\.gitkeep$')) -or
    (($_ -match '\.(csv|csv\.gz|parquet|pbix|abf|zip)$') -and ($_ -notmatch '^dbt/seeds/'))
}
if ($bad) { $bad | ForEach-Object { Write-Host "  in history: $_" -ForegroundColor Red } }
Done "history files" (-not $bad) "$(@($paths).Count) file names checked"

Step "4/5 No password or token from .env in any commit"
$example = @{}
if (Test-Path .env.example) {
    Get-Content .env.example | ForEach-Object { if ($_ -match '^\s*([A-Z0-9_]+)\s*=\s*(.*)$') { $example[$matches[1]] = $matches[2].Trim() } }
}
$secrets = @()
if (Test-Path .env) {
    Get-Content .env | ForEach-Object {
        if ($_ -match '^\s*([A-Z0-9_]+)\s*=\s*(.*)$') {
            $name = $matches[1]; $value = $matches[2].Trim().Trim('"')
            if ($value.Length -ge 8 -and $value -ne $example[$name] -and $name -match 'PASSWORD|TOKEN|KEY|SECRET') {
                $secrets += [pscustomobject]@{ Name = $name; Value = $value }
            }
        }
    }
}
$revs = & git rev-list --all
$leaks = @()
foreach ($s in $secrets) {
    $hit = & git grep -l -F -e $s.Value $revs 2>$null | Select-Object -First 1
    if ($hit) { $leaks += $s.Name; Write-Host "  $($s.Name) is in a commit: $hit" -ForegroundColor Red }
}
Done "history secrets" ($leaks.Count -eq 0) "$($secrets.Count) values from .env checked (values are never printed)"

Step "5/5 Not committed yet"
$changes = & git status --porcelain
if ($changes) { $changes | Select-Object -First 15 | ForEach-Object { Write-Host "  $_" } } else { Write-Host "  nothing: the folder matches the last commit" }
Write-Host "  (not a failure; commit these first if you want them on GitHub)"

Write-Host ""
Write-Host "=== Summary" -ForegroundColor Cyan
$results.GetEnumerator() | ForEach-Object { Write-Host ("{0,-16} {1}" -f $_.Key, $_.Value) }
if ($results.Values -contains "FAIL") { Write-Host "GITHUB CHECK: FAIL - do not push (send a screenshot of this window)" -ForegroundColor Red; exit 1 }
Write-Host "GITHUB CHECK: PASS - safe to push" -ForegroundColor Green
Write-Host ""
Write-Host "To push (once):"
Write-Host "  1. github.com -> New repository -> name: rees46-platform -> Private -> do NOT add a README -> Create"
Write-Host "  2. copy the HTTPS address it shows, then run here:"
Write-Host "       git remote add origin <the address>"
Write-Host "       git push -u origin main --tags"
Write-Host "     A browser window asks you to sign in to GitHub the first time."
Write-Host "  3. On GitHub open the 'Actions' tab: the 'ci' run should turn green in about 5 minutes."
