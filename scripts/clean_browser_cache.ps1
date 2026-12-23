[CmdletBinding()]
param(
    [string]$DataDir = "",
    [switch]$DryRun,
    [switch]$Apply
)

$ErrorActionPreference = "Stop"
$ToolRoot = Split-Path -Parent $PSScriptRoot
if (-not $DataDir) {
    $DataDir = Join-Path $ToolRoot "data"
}
$ResolvedDataDir = [System.IO.Path]::GetFullPath($DataDir)

# Default to DryRun unless -Apply is explicitly requested
$IsDryRun = $DryRun.IsPresent -or (-not $Apply.IsPresent)

# Strict allowlist of regenerable browser caches/models ONLY.
# NEVER touches Default\Network\Cookies, Local Storage, Session Storage, Login Data, Web Data, Preferences, or Local State.
$ProfileNames = @("edge-profile", "chrome-profile")
$SafeCacheRelDirs = @(
    "component_crx_cache",
    "ProvenanceData",
    "Edge Entity Extraction",
    "Subresource Filter",
    "Edge Wallet",
    "Edge Shopping",
    "Crashpad",
    "BrowserMetrics",
    "GPUPersistentCache",
    "EdgeLanguageDetectionModel",
    "Speech Recognition",
    "optimization_guide_model_store",
    "WasmTtsEngine",
    "CertificateRevocation",
    "Safe Browsing",
    "ActorSafetyLists",
    "hyphen-data",
    "Default\Cache",
    "Default\Code Cache",
    "Default\GPUCache",
    "Default\DawnGraphiteCache",
    "Default\DawnWebGPUCache",
    "Default\Service Worker\CacheStorage"
)

function Get-DirBytes([string]$Path) {
    if (-not (Test-Path -LiteralPath $Path -PathType Container)) { return [int64]0 }
    $sum = [int64]0
    Get-ChildItem -LiteralPath $Path -Recurse -Force -File -ErrorAction SilentlyContinue | ForEach-Object {
        $sum += $_.Length
    }
    return $sum
}

$modeLabel = if ($IsDryRun) { "DRY-RUN" } else { "APPLY" }
Write-Output "=== Browser Cache Cleanup ($modeLabel) ==="
Write-Output "DataDir: $ResolvedDataDir"

$totalBytes = [int64]0
$removedCount = 0
$skippedLocked = 0

foreach ($prof in $ProfileNames) {
    $profDir = Join-Path $ResolvedDataDir $prof
    if (-not (Test-Path -LiteralPath $profDir -PathType Container)) { continue }
    foreach ($rel in $SafeCacheRelDirs) {
        $target = Join-Path $profDir $rel
        if (-not (Test-Path -LiteralPath $target -PathType Container)) { continue }
        $fullTarget = [System.IO.Path]::GetFullPath($target)
        if (-not $fullTarget.StartsWith($ResolvedDataDir, [System.StringComparison]::OrdinalIgnoreCase)) {
            continue
        }
        $bytes = Get-DirBytes $fullTarget
        $mb = [math]::Round($bytes / 1048576.0, 2)
        if ($IsDryRun) {
            Write-Output ("[WOULD DELETE] {0,8:N2} MB  {1}\{2}" -f $mb, $prof, $rel)
            $totalBytes += $bytes
            $removedCount++
        } else {
            try {
                Remove-Item -LiteralPath $fullTarget -Recurse -Force -ErrorAction Stop
                Write-Output ("[DELETED]      {0,8:N2} MB  {1}\{2}" -f $mb, $prof, $rel)
                $totalBytes += $bytes
                $removedCount++
            } catch {
                Write-Output ("[SKIP LOCKED]  {0,8:N2} MB  {1}\{2} (close GUI window first)" -f $mb, $prof, $rel)
                $skippedLocked++
            }
        }
    }
}

$totalMb = [math]::Round($totalBytes / 1048576.0, 2)
Write-Output ("Summary: mode={0}, targets={1}, total={2:N2} MB, locked_skipped={3}" -f $modeLabel, $removedCount, $totalMb, $skippedLocked)
