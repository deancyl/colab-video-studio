# ==========================================
# Colab Video Studio 一键装机引导脚本（适配外发空白电脑）
# ==========================================
param(
    [switch]$AlsoDesktop
)

$ErrorActionPreference = "Stop"
$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$VenvDir = Join-Path $ScriptDir ".venv"
$VenvPy = Join-Path $VenvDir "Scripts\python.exe"

function Find-PythonInterpreter {
    $cands = @()
    $uvDir = Join-Path $env:APPDATA "uv\python"
    if (Test-Path $uvDir) {
        $uvFound = Get-ChildItem -Path $uvDir -Filter "python.exe" -Recurse -ErrorAction SilentlyContinue |
            Where-Object { $_.FullName -match "3\.1[1-9]" } |
            Select-Object -First 1 -ExpandProperty FullName
        if ($uvFound) { $cands += $uvFound }
    }
    foreach ($tag in @("-3.12", "-3.11", "-3")) {
        if (Get-Command py -ErrorAction SilentlyContinue) {
            $p = & py $tag -c "import sys; print(sys.executable)" 2>$null
            if ($LASTEXITCODE -eq 0 -and $p -and (Test-Path $p.Trim())) { $cands += $p.Trim() }
        }
    }
    foreach ($name in @("python", "python3")) {
        $cmd = Get-Command $name -ErrorAction SilentlyContinue
        if ($cmd) { $cands += $cmd.Source }
    }
    foreach ($c in $cands) {
        if ($c -and (Test-Path $c)) { return $c }
    }
    throw "未找到 Python 3.11+。请先安装 Python 3.12 后重试。"
}

Push-Location $ScriptDir
try {
    if (-not (Test-Path $VenvPy)) {
        $pyExe = Find-PythonInterpreter
        Write-Host "[*] 正在创建隔离虚拟环境 (.venv): $pyExe" -ForegroundColor Cyan
        & $pyExe -m venv $VenvDir
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    }

    Write-Host "[*] 正在安装桌面端依赖..." -ForegroundColor Yellow
    & $VenvPy -m pip install --upgrade pip -q
    & $VenvPy -m pip install -r (Join-Path $ScriptDir "requirements.txt")
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

    $SiblingBridgeRoot = Join-Path (Split-Path -Parent $ScriptDir) "colab-bridge"
    $SiblingBridge = Join-Path $SiblingBridgeRoot "src"
    $VendorBridge = Join-Path $ScriptDir "vendor\colab-bridge\src"
    if ((-not (Test-Path $SiblingBridge)) -and (Test-Path $VendorBridge)) {
        Write-Host "[*] 检测到独立便携模式：正在安装/升级内置 Google Colab CLI (>=0.8.1)..." -ForegroundColor Yellow
        & $VenvPy -m pip install --upgrade "google-colab-cli>=0.8.1" "filelock>=3.12" "html2text>=2024.2" "nbformat>=5.9"
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    } elseif (Test-Path $SiblingBridge) {
        $sibPy = Join-Path $SiblingBridgeRoot ".venv\Scripts\python.exe"
        if (Test-Path $sibPy) {
            $cliVer = & $sibPy -c "import importlib.metadata as m; print(m.version('google-colab-cli'))" 2>$null
            if ($LASTEXITCODE -eq 0 -and $cliVer -and ([version](($cliVer.Trim() -replace '[^0-9.].*','')) -lt [version]"0.8.1")) {
                Write-Warning "[!] 检测到工作区共享 colab-bridge 的 google-colab-cli 版本过低 ($($cliVer.Trim()) < 0.8.1)。"
                Write-Warning "    请手动在 colab-bridge 环境执行升级：& `"$sibPy`" -m pip install --upgrade `"google-colab-cli>=0.8.1`""
            }
        }
    }

    $ffCheck = & $VenvPy -c "import sys; sys.path.insert(0, 'src'); from core.storage_utils import find_ffmpeg_binaries; print(int(find_ffmpeg_binaries()['ok']))" 2>$null
    if ($ffCheck -ne "1") {
        Write-Warning "[!] 未检测到 FFmpeg。尝试通过 Winget 自动安装 (Gyan.FFmpeg)..."
        if (Get-Command winget -ErrorAction SilentlyContinue) {
            winget install -e --id Gyan.FFmpeg --accept-source-agreements --accept-package-agreements
        } else {
            Write-Warning "请手动安装 FFmpeg 后再启动软件（https://ffmpeg.org/download.html）。"
        }
    } else {
        Write-Host "[+] FFmpeg / FFprobe 检测就绪。" -ForegroundColor Green
    }

    & (Join-Path $ScriptDir "create-shortcut.ps1") -AlsoDesktop:$AlsoDesktop
    Write-Host "`n[✔] 安装完成！双击「启动 Colab Video Studio.lnk」即可打开桌面端。" -ForegroundColor Green
} finally {
    Pop-Location
}
