#!/usr/bin/env bash
# Đóng các file Flume "mồ côi" trên HDFS: khi agent Flume bị tắt đột ngột, file đang ghi
# (_part-flume.*.jsonl.gz.tmp) không được đóng/đổi tên, Spark bỏ qua vì có tiền tố "_".
#
# File được coi là mồ côi khi không được ghi thêm quá MAX_AGE_MIN phút. Flume luôn đóng file sau tối đa
# rollInterval (60 phút) + idleTimeout (10 phút), nên 90 phút là an toàn.
#
#   bash scripts/recover_flume_orphans.sh            # liệt kê và xử lý
#   DRY_RUN=1 bash scripts/recover_flume_orphans.sh  # chỉ liệt kê
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1

MAX_AGE_MIN="${MAX_AGE_MIN:-90}"
ROOT="${ROOT:-/news/landing/articles}"
NN="docker compose -f infra/docker-compose.yml exec -T namenode"

now=$(date +%s)
$NN hdfs dfs -ls -R "$ROOT" | awk '$1 !~ /^d/ && $8 ~ /\/_[^\/]*\.tmp$/ {print $6" "$7" "$8}' |
while read -r day time path; do
  mtime=$(date -u -d "$day $time" +%s)          # hdfs dfs -ls in giờ UTC của container
  age=$(( (now - mtime) / 60 ))
  if (( age < MAX_AGE_MIN )); then
    echo "đang ghi (${age} phút): $path"
    continue
  fi
  dir=$(dirname "$path"); base=$(basename "$path")
  final="$dir/${base#_}"; final="${final%.tmp}"
  echo "mồ côi (${age} phút): $path -> $final"
  [[ "${DRY_RUN:-0}" == 1 ]] && continue
  $NN hdfs debug recoverLease -path "$path" -retries 5 </dev/null >/dev/null   # </dev/null: exec -T sẽ đọc mất danh sách của vòng while
  $NN hdfs dfs -mv "$path" "$final" </dev/null
done
