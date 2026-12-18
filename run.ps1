# ==========================================
# colab-video-gui 控制台调试运行器 (含控制台日志)
# ==========================================
$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$VenvPython = Join-Path $ScriptDir ".venv\Scripts\python.exe"

Push-Location $ScriptDir
try {
    if (-not (Test-Path $VenvPython)) {
        Write-Host "[!] 检测到专属虚拟环境尚未就绪，正在就地初始化 (.venv)..." -ForegroundColor Yellow
        $pyCmd = $null
        if (Get-Command py -ErrorAction SilentlyContinue) {
            $pyCmd = "py -3.12"
            & py -3.12 --version *> $null
            if ($LASTEXITCODE -ne 0) { $pyCmd = "py -3" }
        } elseif (Get-Command python -ErrorAction SilentlyContinue) {
            $pyCmd = "python"
        }
        if (-not $pyCmd) {
            Write-Error "[-] 系统未找到 Python 3 运行环境，请先安装 Python 3.12+。"
            exit 1
        }
        Invoke-Expression "$pyCmd -m venv `"$ScriptDir\.venv`""
        if (-not (Test-Path $VenvPython)) {
            Write-Error "[-] 虚拟环境创建失败。"
            exit 1
        }
        $ReqFile = Join-Path $ScriptDir "requirements.txt"
        if (Test-Path $ReqFile) {
            & $VenvPython -m pip install -r $ReqFile
            if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
        }
        $VendorBridge = Join-Path $ScriptDir "vendor\colab-bridge\src"
        $SiblingBridge = Join-Path (Split-Path -Parent $ScriptDir) "colab-bridge\src"
        if ((Test-Path $VendorBridge) -and (-not (Test-Path $SiblingBridge))) {
            Write-Host "[*] 独立便携模式：正在安装/升级内置 Google Colab CLI (>=0.8.1)..." -ForegroundColor Yellow
            & $VenvPython -m pip install --upgrade "google-colab-cli>=0.8.1" "filelock>=3.12" "html2text>=2024.2" "nbformat>=5.9"
            if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
        }
    }

    $MainScript = Join-Path $ScriptDir "src\main.py"
    Write-Host "[*] 正在启动 Colab Video Studio (按 Ctrl+C 终止)..." -ForegroundColor Cyan
    & $VenvPython $MainScript @args
} finally {
    Pop-Location
}
