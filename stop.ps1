# ==========================================
# colab-video-gui 进程优雅终止器
# ==========================================
$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$PidFile = Join-Path $ScriptDir "data\app.pid"
$PortFile = Join-Path $ScriptDir "data\active_port.txt"

if (Test-Path $PortFile) {
    $activePort = (Get-Content $PortFile -ErrorAction SilentlyContinue | Out-String).Trim()
    if ($activePort -match '^\d+$') {
        try {
            Invoke-RestMethod -Uri "http://127.0.0.1:$activePort/api/system/shutdown" -Method Post -TimeoutSec 2 -ErrorAction SilentlyContinue | Out-Null
            Start-Sleep -Milliseconds 450
        } catch {}
    }
}

if (Test-Path $PidFile) {
    $targetPid = (Get-Content $PidFile -ErrorAction SilentlyContinue | Out-String).Trim()
    if ($targetPid -and ($targetPid -match '^\d+$')) {
        $proc = Get-Process -Id ([int]$targetPid) -ErrorAction SilentlyContinue
        if ($proc) {
            Write-Host "[*] 正在停止 Colab Video Studio (PID: $targetPid)..." -ForegroundColor Cyan
            Stop-Process -Id ([int]$targetPid) -Force -ErrorAction SilentlyContinue
            Write-Host "[+] 已成功停止。" -ForegroundColor Green
        } else {
            Write-Host "[+] Colab Video Studio 已优雅退出。" -ForegroundColor Green
        }
    }
} else {
    Write-Host "[*] 未检测到运行中的 Colab Video Studio。" -ForegroundColor Yellow
}

Remove-Item $PidFile -Force -ErrorAction SilentlyContinue
Remove-Item $PortFile -Force -ErrorAction SilentlyContinue
