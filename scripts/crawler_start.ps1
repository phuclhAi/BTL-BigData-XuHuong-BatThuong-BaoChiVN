# Chạy crawler nền (vẫn chạy khi đóng VS Code / terminal): RSS bài mới + crawl ngược, ghi Kafka + file cục bộ.
#   powershell -ExecutionPolicy Bypass -File scripts\crawler_start.ps1
#   powershell -ExecutionPolicy Bypass -File scripts\crawler_start.ps1 -Until 2026-05-08 -NoBackfill
# Xem tiến độ:  Get-Content ingestion\news-crawler\data\logs\crawler.log -Tail 20 -Wait
# Dừng:          powershell -ExecutionPolicy Bypass -File scripts\crawler_stop.ps1
# VnExpress: trang lưu trữ theo ngày trả 404 từ 17/12/2026 nên mặc định bỏ qua khi crawl ngược
# Mặc định chỉ ghi Kafka (-> Flume -> HDFS trên ổ D); -KeepLocalCopy để giữ thêm bản JSONL cục bộ
param([string]$Until = "2026-05-08", [switch]$NoBackfill, [string[]]$SkipBackfill = @("vnexpress"), [switch]$KeepLocalCopy)

$root = Split-Path -Parent $PSScriptRoot
$pidFile = Join-Path $root "ingestion\news-crawler\data\crawler.pid"
if ((Test-Path $pidFile) -and (Get-Process -Id (Get-Content $pidFile) -ErrorAction SilentlyContinue)) {
    Write-Host "Crawler đang chạy (PID $(Get-Content $pidFile))."; exit 0
}
$py = Join-Path $root ".venv\Scripts\python.exe"
# PowerShell 5.1 không tự bọc ngoặc kép cho đối số có dấu cách: tự bọc đường dẫn
$script = Join-Path $root "ingestion\kafka_producer\run_crawler.py"
$pyArgs = @("-W", "ignore", "`"$script`"")
if (-not $KeepLocalCopy) { $pyArgs += "--no-file" }
if (-not $NoBackfill) {
    $pyArgs += @("--backfill", "--until", $Until)
    if ($SkipBackfill) { $pyArgs += @("--skip-backfill", ($SkipBackfill -join ",")) }
}
$pyArgs += "run"
$out = Join-Path $root "ingestion\news-crawler\data\logs\crawler-console.log"
New-Item -ItemType Directory -Force (Split-Path $out) | Out-Null
$p = Start-Process -FilePath $py -ArgumentList $pyArgs -WorkingDirectory $root -WindowStyle Hidden `
     -RedirectStandardOutput $out -RedirectStandardError "$out.err" -PassThru
$p.Id | Set-Content $pidFile
Write-Host "Đã chạy crawler, PID $($p.Id). Log: ingestion\news-crawler\data\logs\crawler.log"
