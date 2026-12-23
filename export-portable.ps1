# ==========================================
# 一键打外发便携压缩包（不含任何个人账号 Token / 本地视频任务 / .venv）
# 运行完成后生成 tools/colab-video-gui/dist/Colab-Video-Studio-Portable.zip
# ==========================================
param(
    [string]$OutZip = ""
)

$ErrorActionPreference = "Stop"
$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$WorkspaceRoot = Split-Path -Parent (Split-Path -Parent $ScriptDir)
$BridgeRoot = Join-Path $WorkspaceRoot "tools\colab-bridge"
$DistDir = Join-Path $ScriptDir "dist"
$StageDir = Join-Path $DistDir "stage\Colab-Video-Studio"

if (-not $OutZip) {
    $OutZip = Join-Path $DistDir "Colab-Video-Studio-Portable.zip"
}

Push-Location $ScriptDir
try {
    if (Test-Path (Join-Path $DistDir "stage")) {
        Remove-Item (Join-Path $DistDir "stage") -Recurse -Force
    }
    New-Item -ItemType Directory -Path $StageDir -Force | Out-Null

    foreach ($file in @("README.md", "CHANGELOG.md", "requirements.txt", "install.ps1", "create-shortcut.ps1", "run-gui.vbs", "run.ps1", "stop.ps1", ".gitignore")) {
        if (Test-Path (Join-Path $ScriptDir $file)) {
            Copy-Item (Join-Path $ScriptDir $file) -Destination (Join-Path $StageDir $file) -Force
        }
    }

    New-Item -ItemType Directory -Path (Join-Path $StageDir "config") -Force | Out-Null
    Copy-Item (Join-Path $ScriptDir "config\config.json") -Destination (Join-Path $StageDir "config\config.json") -Force

    New-Item -ItemType Directory -Path (Join-Path $StageDir "src") -Force | Out-Null
    Copy-Item (Join-Path $ScriptDir "src\*") -Destination (Join-Path $StageDir "src") -Recurse -Force
    if (Test-Path (Join-Path $ScriptDir "scripts")) {
        New-Item -ItemType Directory -Path (Join-Path $StageDir "scripts") -Force | Out-Null
        Copy-Item (Join-Path $ScriptDir "scripts\*") -Destination (Join-Path $StageDir "scripts") -Recurse -Force
    }
    Get-ChildItem -Path $StageDir -Filter "__pycache__" -Recurse -Directory | Remove-Item -Recurse -Force

    # 内置零个人数据的 colab-bridge 纯源码骨架（优先取工作区同级，回退取仓库内置 vendor）
    $BridgeSrcDir = Join-Path $BridgeRoot "src"
    $BridgeCfgExample = Join-Path $BridgeRoot "config\config.example.json"
    if (-not (Test-Path $BridgeSrcDir)) {
        $BridgeSrcDir = Join-Path $ScriptDir "vendor\colab-bridge\src"
        $BridgeCfgExample = Join-Path $ScriptDir "vendor\colab-bridge\config\config.example.json"
    }
    if (Test-Path $BridgeSrcDir) {
        $VendorBridgeSrc = Join-Path $StageDir "vendor\colab-bridge\src"
        $VendorBridgeCfg = Join-Path $StageDir "vendor\colab-bridge\config"
        New-Item -ItemType Directory -Path $VendorBridgeSrc -Force | Out-Null
        New-Item -ItemType Directory -Path $VendorBridgeCfg -Force | Out-Null
        Copy-Item (Join-Path $BridgeSrcDir "*.py") -Destination $VendorBridgeSrc -Force
        if (Test-Path $BridgeCfgExample) {
            Copy-Item $BridgeCfgExample -Destination (Join-Path $VendorBridgeCfg "config.example.json") -Force
        }
    }

    # 内置视频增强引擎 (SSOT: colab_video_enhance.py + video_local_helper.py)
    $ExamplesDir = Join-Path $BridgeRoot "examples"
    if (-not (Test-Path (Join-Path $ExamplesDir "colab_video_enhance.py"))) {
        $ExamplesDir = Join-Path $ScriptDir "vendor\colab-video-engine"
    }
    $VendorEngineDir = Join-Path $StageDir "vendor\colab-video-engine"
    if (Test-Path $ExamplesDir) {
        New-Item -ItemType Directory -Path $VendorEngineDir -Force | Out-Null
        foreach ($engFile in @("colab_video_enhance.py", "video_local_helper.py")) {
            $srcEng = Join-Path $ExamplesDir $engFile
            if (Test-Path $srcEng) {
                Copy-Item $srcEng -Destination (Join-Path $VendorEngineDir $engFile) -Force
            }
        }
    }

    if (Test-Path $OutZip) { Remove-Item $OutZip -Force }
    Compress-Archive -Path "$StageDir\*" -DestinationPath $OutZip -CompressionLevel Optimal
    Remove-Item (Join-Path $DistDir "stage") -Recurse -Force
    Write-Host "[+] 已生成干净便携外发包: $OutZip" -ForegroundColor Green
} finally {
    Pop-Location
}
