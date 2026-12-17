# Dừng crawler chạy nền (đã chạy bằng crawler_start.ps1).
$root = Split-Path -Parent $PSScriptRoot
$pidFile = Join-Path $root "ingestion\news-crawler\data\crawler.pid"
if (-not (Test-Path $pidFile)) { Write-Host "Không thấy crawler.pid."; exit 0 }
$id = Get-Content $pidFile
$p = Get-Process -Id $id -ErrorAction SilentlyContinue
if ($p) { Stop-Process -Id $id; Write-Host "Đã dừng crawler (PID $id)." } else { Write-Host "Crawler (PID $id) không còn chạy." }
Remove-Item $pidFile
