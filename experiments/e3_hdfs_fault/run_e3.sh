#!/usr/bin/env bash
# E3 - Chịu lỗi HDFS (đề xuất bản 2, mục 9; bài giảng chương 3.1, 3.3).
#
# Cụm 3 DataNode. Ghi cùng một file 300 MB (3 block) với hệ số nhân bản 1, 2, 3; "giết" một DataNode
# (docker kill, mô phỏng máy hỏng đột ngột) rồi đo:
#   - đọc file ngay sau sự cố: file nào còn đọc được, checksum có đúng không;
#   - NameNode mất bao lâu để coi DataNode là chết (2 x recheck-interval + 10 x heartbeat);
#   - mất bao lâu để chép bù các block thiếu bản sao (re-replication);
#   - bật lại DataNode: block quay về, bản sao thừa bị xóa, hệ thống về HEALTHY.
#
#   bash experiments/e3_hdfs_fault/run_e3.sh            # chạy từ thư mục gốc project (Git Bash)
#   VICTIM=datanode2 bash experiments/e3_hdfs_fault/run_e3.sh
set -u
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/../.."
DC="docker compose -f infra/docker-compose.yml"
NN="$DC exec -T namenode"
DIR=/news/experiments/e3
SIZE_MB=${SIZE_MB:-300}
CSV=experiments/results/e3_hdfs_fault.csv
LOG=experiments/results/e3_hdfs_fault_$(date +%Y%m%d_%H%M%S).log
RUN_AT=$(date +%Y-%m-%dT%H:%M:%S%z)
mkdir -p experiments/results
[ -f "$CSV" ] || echo "run_at,phase,file,rf,t_since_kill_s,readable,checksum_ok,read_s,live_replicas,missing_blocks,under_replicated,detail" > "$CSV"

log() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$LOG"; }
now() { date +%s.%N; }
since() { awk -v a="$1" -v b="$(now)" 'BEGIN{printf "%.1f", b-a}'; }
hdfs() { $NN hdfs "$@" </dev/null 2>/dev/null; }

# IP -> tên service DataNode
declare -A IP2DN
for s in datanode datanode2 datanode3; do
  ip=$(docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "news-bigdata-$s-1" 2>/dev/null)
  IP2DN[$ip]=$s
done

# fsck một file: "replicas_live missing under" + vị trí từng block
fsck_file() {
  hdfs fsck "$1" -files -blocks -locations > /tmp/e3_fsck.txt
  local missing under live
  missing=$(grep -oE 'Missing blocks:[[:space:]]+[0-9]+' /tmp/e3_fsck.txt | grep -oE '[0-9]+$' | head -1)
  under=$(grep -oE 'Under-replicated blocks:[[:space:]]+[0-9]+' /tmp/e3_fsck.txt | grep -oE '[0-9]+' | head -1)
  live=$(grep -oE 'DatanodeInfoWithStorage\[[0-9.]+' /tmp/e3_fsck.txt | wc -l)
  echo "${live:-0} ${missing:-0} ${under:-0}"
}
placement() {   # số bản sao trên từng DataNode
  hdfs fsck "$1" -files -blocks -locations | grep -oE 'DatanodeInfoWithStorage\[[0-9.]+' | grep -oE '[0-9.]+$' |
    while read -r ip; do echo "${IP2DN[$ip]:-$ip}"; done | sort | uniq -c | awk '{printf "%s=%s ", $2, $1}'
}
read_check() {  # đọc toàn bộ file, so md5 -> "readable checksum_ok giây số_lần_chuyển_replica"
  # Dùng -get ra file rồi mới md5: image apache/hadoop ghi log client ra STDOUT, nên với "-cat | md5sum"
  # các dòng WARN (khi client gặp DataNode chết) lẫn vào dữ liệu và md5 sai dù dữ liệu đúng.
  local t0 out rc sec
  t0=$(now)
  out=$(timeout 240 $NN bash -c "rm -f /tmp/e3_read.bin; hdfs dfs -get $1 /tmp/e3_read.bin >/tmp/e3_get.log 2>&1; \
        echo \$? \$(md5sum /tmp/e3_read.bin 2>/dev/null | cut -d' ' -f1) \$(grep -c 'Failed to connect' /tmp/e3_get.log); \
        rm -f /tmp/e3_read.bin" </dev/null)
  rc=$?
  sec=$(since "$t0")
  read -r get_rc md5 fails <<< "$out"
  [ -z "${fails:-}" ] && fails=$md5 && md5=""     # -get lỗi: không có md5
  if [ $rc -eq 124 ]; then echo "timeout no $sec -"
  elif [ "$get_rc" = 0 ] && [ "$md5" = "$MD5" ]; then echo "yes yes $sec ${fails:-0}"
  elif [ "$get_rc" = 0 ]; then echo "yes no $sec ${fails:-0}"
  else echo "no no $sec ${fails:-0}"; fi
}
record() {      # phase file rf t detail
  local phase=$1 f=$2 rf=$3 t=$4 detail=${5:-}
  read -r readable ok sec fails <<< "$(read_check "$f")"
  read -r live missing under <<< "$(fsck_file "$f")"
  echo "$RUN_AT,$phase,$f,$rf,$t,$readable,$ok,$sec,$live,$missing,$under,$detail; client_failover=$fails" >> "$CSV"
  log "  $phase rf=$rf: đọc=$readable checksum=$ok (${sec}s) client_chuyển_replica=$fails bản_sao_sống=$live thiếu_block=$missing thiếu_bản_sao=$under"
}
live_count() { hdfs dfsadmin -report | grep -oE 'Live datanodes \([0-9]+\)' | grep -oE '[0-9]+'; }

# ------------------------------------------------------------------ 1. chuẩn bị
log "Chuẩn bị: $(live_count) DataNode sống; tạo file ngẫu nhiên ${SIZE_MB} MB"
$NN bash -c "dd if=/dev/urandom of=/tmp/e3.bin bs=1M count=$SIZE_MB status=none" </dev/null
MD5=$($NN bash -c "md5sum /tmp/e3.bin | cut -d' ' -f1" </dev/null)
hdfs dfs -rm -r -f -skipTrash $DIR >/dev/null; hdfs dfs -mkdir -p $DIR
for rf in 1 2 3; do
  t0=$(now)
  hdfs dfs -D dfs.replication=$rf -put -f /tmp/e3.bin $DIR/rf$rf.bin
  w=$(since "$t0")
  log "Ghi rf=$rf: ${w}s ($(awk -v s=$SIZE_MB -v t=$w 'BEGIN{printf "%.0f", s/t}') MB/s); vị trí: $(placement $DIR/rf$rf.bin)"
  echo "$RUN_AT,write,$DIR/rf$rf.bin,$rf,,,,$w,,,,placement: $(placement $DIR/rf$rf.bin)" >> "$CSV"
done

# Nạn nhân: DataNode giữ ít nhất 1 bản sao của file rf=2 (để thử việc client chuyển sang bản sao khác)
# và nhiều block của file rf=1 nhất (để thấy mất dữ liệu khi không nhân bản).
count_on() { echo "$1" | tr ' ' '\n' | awk -F= -v d="$2" '$1==d {print $2}'; }
if [ -z "${VICTIM:-}" ]; then
  P1=$(placement $DIR/rf1.bin); P2=$(placement $DIR/rf2.bin); best=-1
  for dn in datanode datanode2 datanode3; do
    n1=$(count_on "$P1" $dn); n2=$(count_on "$P2" $dn)
    if [ "${n2:-0}" -gt 0 ] && [ "${n1:-0}" -gt "$best" ]; then best=${n1:-0}; VICTIM=$dn; fi
  done
fi
log "Nạn nhân: $VICTIM"
for rf in 1 2 3; do record before $DIR/rf$rf.bin $rf 0; done

# ------------------------------------------------------------------ 2. sự cố
docker kill "news-bigdata-$VICTIM-1" >/dev/null
T_KILL=$(now)
log "docker kill $VICTIM"
for rf in 1 2 3; do record after_kill $DIR/rf$rf.bin $rf "$(since "$T_KILL")" "NameNode chưa biết DataNode chết"; done

# ------------------------------------------------------------------ 3. NameNode phát hiện
while [ "$(live_count)" -ge 3 ]; do sleep 5; done
T_DEAD=$(since "$T_KILL")
log "NameNode đánh dấu $VICTIM chết sau ${T_DEAD}s"
echo "$RUN_AT,dead_detected,,,$T_DEAD,,,,,,,$VICTIM" >> "$CSV"

# ------------------------------------------------------------------ 4. chép bù
deadline=$(( $(date +%s) + 900 ))
while :; do
  read -r live missing under <<< "$(fsck_file $DIR/rf2.bin)"
  [ "$under" = 0 ] && [ "$missing" = 0 ] && break
  [ "$(date +%s)" -gt $deadline ] && { log "rf=2 chưa chép bù xong sau 15 phút"; break; }
  sleep 5
done
T_REREP=$(since "$T_KILL")
log "rf=2 đã đủ 2 bản sao trở lại sau ${T_REREP}s kể từ sự cố"
echo "$RUN_AT,rf2_rereplicated,$DIR/rf2.bin,2,$T_REREP,,,,,,,," >> "$CSV"
sleep 20   # cho rf=3 chép tới mức tối đa có thể (2 node sống)
for rf in 1 2 3; do record after_rereplication $DIR/rf$rf.bin $rf "$(since "$T_KILL")" "2 DataNode sống"; done

# ------------------------------------------------------------------ 5. bật lại
docker start "news-bigdata-$VICTIM-1" >/dev/null
T_START=$(now)
log "docker start $VICTIM"
while [ "$(live_count)" -lt 3 ]; do sleep 3; done
T_BACK=$(since "$T_START")
log "$VICTIM đăng ký lại sau ${T_BACK}s"
deadline=$(( $(date +%s) + 600 ))
while :; do
  ok=1
  for rf in 1 3; do read -r live missing under <<< "$(fsck_file $DIR/rf$rf.bin)"; { [ "$missing" != 0 ] || [ "$under" != 0 ]; } && ok=0; done
  [ $ok = 1 ] && break
  [ "$(date +%s)" -gt $deadline ] && { log "chưa HEALTHY sau 10 phút"; break; }
  sleep 5
done
T_HEALTHY=$(since "$T_START")
log "Cả 3 file đủ bản sao sau ${T_HEALTHY}s kể từ khi bật lại"
echo "$RUN_AT,restarted,,,$T_BACK,,,,,,,healthy_after_s=$T_HEALTHY" >> "$CSV"
sleep 15   # bản sao thừa của rf=2 (giờ có 3) bị NameNode xóa
for rf in 1 2 3; do record after_restart $DIR/rf$rf.bin $rf "$(since "$T_KILL")" "3 DataNode sống"; done
log "Vị trí sau cùng: rf1: $(placement $DIR/rf1.bin)| rf2: $(placement $DIR/rf2.bin)| rf3: $(placement $DIR/rf3.bin)"
$NN rm -f /tmp/e3.bin </dev/null
log "Xong. CSV: $CSV"
