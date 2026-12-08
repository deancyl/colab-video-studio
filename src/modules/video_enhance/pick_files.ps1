# Helper invoked silently by backend to open native Windows multi-file picker
$ErrorActionPreference = "Stop"
Add-Type -AssemblyName System.Windows.Forms
$dlg = New-Object System.Windows.Forms.OpenFileDialog
$dlg.Title = "选择需要增强的视频或 .zip 压缩包（支持多选）"
$dlg.Filter = "视频或压缩包 (*.mp4;*.mkv;*.mov;*.webm;*.avi;*.m4v;*.ts;*.zip)|*.mp4;*.mkv;*.mov;*.webm;*.avi;*.m4v;*.ts;*.zip|所有文件 (*.*)|*.*"
$dlg.Multiselect = $true
$dlg.CheckFileExists = $true
$res = $dlg.ShowDialog()
if ($res -eq [System.Windows.Forms.DialogResult]::OK) {
    $out = @{ ok = $true; paths = @($dlg.FileNames) } | ConvertTo-Json -Compress
} else {
    $out = @{ ok = $false; cancelled = $true; paths = @() } | ConvertTo-Json -Compress
}
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
Write-Output $out
