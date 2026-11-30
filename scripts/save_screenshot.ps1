# Saves the image from the clipboard (Win+Shift+S) into docs/screenshots.
# Usage:  .\scripts\save_screenshot.ps1 02_dags_list
param([Parameter(Mandatory = $true)][string]$Name)

Add-Type -AssemblyName System.Windows.Forms, System.Drawing
$dir = Join-Path $PSScriptRoot "..\docs\screenshots"
$img = [System.Windows.Forms.Clipboard]::GetImage()
if ($null -eq $img) {
    Write-Host "No image in clipboard. Press Win+Shift+S, select an area, then run again." -ForegroundColor Red
    exit 1
}
if (-not $Name.EndsWith(".png")) { $Name = "$Name.png" }
$path = Join-Path (Resolve-Path $dir) $Name
$img.Save($path, [System.Drawing.Imaging.ImageFormat]::Png)
Write-Host "Saved $($img.Width)x$($img.Height) -> $path" -ForegroundColor Green
