# kick_miner.ps1 - starts the cloud miner (GitHub Actions "alpha-miner") from this PC.
# Run by Windows Task Scheduler (task "Quant miner morning start") at 08:05 and 14:05 Lagos, and as soon as
# the PC is back on if it was off at that time. GitHub's own timer fires hours late (2026-12), so this is the
# morning start. It never mines locally, and does nothing if a run is already going or it is after 19:30.
$ErrorActionPreference = "Stop"
$repo = "bamidele-yetunde/Quant"
$logFile = Join-Path $env:LOCALAPPDATA "quant_kick.log"
function Write-KickLog($msg) { Add-Content -Path $logFile -Value ("{0:yyyy-MM-dd HH:mm} {1}" -f (Get-Date), $msg) }

try {
    $lagos = [System.TimeZoneInfo]::ConvertTimeBySystemTimeZoneId((Get-Date), "W. Central Africa Standard Time")
    if ($lagos.Hour -lt 8 -or ($lagos.Hour -eq 19 -and $lagos.Minute -ge 30) -or $lagos.Hour -ge 20) {
        Write-KickLog "outside 08:00-19:30 Lagos ($($lagos.ToString('HH:mm'))): nothing to do"
        exit 0
    }
    $runs = gh run list -R $repo --workflow miner.yml -L 5 --json status | ConvertFrom-Json
    $busy = @($runs | Where-Object { $_.status -in @("in_progress", "queued", "pending", "waiting", "requested") })
    if ($busy.Count -gt 0) {
        Write-KickLog "a miner run is already going: nothing to do"
        exit 0
    }
    gh workflow run miner.yml -R $repo --ref main
    Write-KickLog "started the miner"
} catch {
    Write-KickLog "error: $_"
    exit 1
}
