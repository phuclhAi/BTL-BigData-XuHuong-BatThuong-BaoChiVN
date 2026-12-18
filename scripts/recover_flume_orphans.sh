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

# Sau khi Docker/VM sập (2026-12-18): Flume có thể để lại
#  (1) file ĐÃ đổi tên nhưng còn giữ lease ghi -> Spark lỗi CannotObtainBlockLengthException khi đọc;
#  (2) file 0 byte (mở rồi không ghi được gì) -> không có bản ghi, xóa đi cho gọn.
# File .tmp đang ghi bình thường không bị đụng tới.
$NN bash -c "
  hdfs dfs -ls -R '$ROOT' 2>/dev/null | awk '\$1 !~ /^d/ && \$8 !~ /\.tmp\$/ {print \$5, \$8}' |
  while read -r size f; do
    if hdfs fsck \"\$f\" 2>/dev/null | grep -q 'Total open files size'; then
      echo \"còn lease ghi: \$f\"
      [ '${DRY_RUN:-0}' = 1 ] || hdfs debug recoverLease -path \"\$f\" -retries 5 >/dev/null 2>&1
    elif [ \"\$size\" = 0 ]; then
      echo \"0 byte: \$f\"
      [ '${DRY_RUN:-0}' = 1 ] || hdfs dfs -rm -skipTrash \"\$f\" >/dev/null 2>&1
    fi
  done" </dev/null
