# install_morning_start.ps1 - run once (right-click > Run with PowerShell).
# Creates the Windows task "Quant miner morning start", which runs kick_miner.ps1:
#   08:05 and 14:05 every day (Lagos time), and 3 minutes after you log on,
#   and as soon as the PC is back on if it was off or asleep at those times.
# kick_miner.ps1 only starts the GitHub miner if none is running and it is 08:00-19:30 Lagos.
# To remove it later: Unregister-ScheduledTask -TaskName "Quant miner morning start"
$p = Join-Path $PSScriptRoot "kick_miner.ps1"
$action = New-ScheduledTaskAction -Execute "powershell.exe" -Argument "-NoProfile -WindowStyle Hidden -ExecutionPolicy Bypass -File `"$p`""
$logon = New-ScheduledTaskTrigger -AtLogOn -User "$env:USERDOMAIN\$env:USERNAME"
$logon.Delay = "PT3M"
$triggers = @((New-ScheduledTaskTrigger -Daily -At "08:05"), (New-ScheduledTaskTrigger -Daily -At "14:05"), $logon)
$settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -WakeToRun -RunOnlyIfNetworkAvailable `
    -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -ExecutionTimeLimit (New-TimeSpan -Minutes 5)
Register-ScheduledTask -TaskName "Quant miner morning start" -Action $action -Trigger $triggers -Settings $settings `
    -Description "Starts the GitHub Actions alpha-miner (GitHub's own timer fires hours late)." -Force | Out-Null
$info = Get-ScheduledTask -TaskName "Quant miner morning start" | Get-ScheduledTaskInfo
Write-Host "Done. Next start: $($info.NextRunTime)" -ForegroundColor Green
Write-Host "Log of what it did: $env:LOCALAPPDATA\quant_kick.log"
Read-Host "Press Enter to close"
