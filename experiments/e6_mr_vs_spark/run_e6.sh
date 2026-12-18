#!/usr/bin/env bash
# E6 - MapReduce và Spark trên cùng phép TF-IDF (đề xuất bản 2, mục 9; bài giảng chương 6, 7).
#
# Cùng đầu vào (features/tokens), cùng định nghĩa tf * ln(N/df), cùng top-20 mỗi bài, cùng tài nguyên
# (4 lõi; YARN NodeManager 2560 MB / Spark executor 2560 MB). Biến thể:
#   MapReduce : chuỗi 4 job Hadoop Streaming, có / không combiner ở job 1
#   Spark     : DataFrame exact có / không cache bảng (doc, term, n); Spark ML HashingTF + IDF
# Đo: thời gian, dữ liệu shuffle, số bản ghi trung gian; kiểm tra MR và Spark ra cùng top-K.
#
#   bash experiments/e6_mr_vs_spark/run_e6.sh            # từ thư mục gốc project (Git Bash); REPS=2 mặc định
#   REPS=1 MR_VARIANTS=no-combiner SPARK_VARIANTS= bash experiments/e6_mr_vs_spark/run_e6.sh   # chạy bù một biến thể
set -u
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/../.."
DC="docker compose -f infra/docker-compose.yml"
REPS=${REPS:-2}
CSV=experiments/results/e6_mr_vs_spark.csv
LOG=experiments/results/e6_mr_vs_spark_$(date +%Y%m%d_%H%M%S).log
RUN_AT=$(date +%Y-%m-%dT%H:%M:%S%z)
PY=.venv/Scripts/python; [ -x "$PY" ] || PY=python3
SUBMIT="timeout 3600 $DC exec -T spark-master /opt/spark/bin/spark-submit"
mkdir -p experiments/results
log() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$LOG"; }

# Ghi một dòng CSV từ JSON "[mr] {...}" hoặc "[tfidf] {...}"
to_csv() {   # engine variant rep json
  "$PY" - "$CSV" "$RUN_AT" "$1" "$2" "$3" "$4" <<'PY'
import csv, json, os, sys
path, run_at, engine, variant, rep, js = sys.argv[1:7]
d = json.loads(js)
c = lambda k: sum(j["counters"].get(k, 0) for j in d.get("jobs", []))
row = {"run_at": run_at, "engine": engine, "variant": variant, "rep": rep,
       "n_docs": d.get("n_docs"), "seconds": d.get("seconds_total"),
       "shuffle_mb": d.get("shuffle_mb", d.get("shuffle_read_mb")),
       "shuffle_write_mb": d.get("shuffle_write_mb"),
       "map_output_records": d.get("map_output_records") or None,
       "combine_input_records": c("Combine input records") or None,
       "combine_output_records": c("Combine output records") or None,
       "reduce_input_records": c("Reduce input records") or None,
       "spilled_records": c("Spilled Records") or None,
       "job_seconds": ";".join("%s=%s" % (j["job"], j["seconds"]) for j in d.get("jobs", [])) or None}
new = not os.path.exists(path)
with open(path, "a", newline="", encoding="utf-8") as f:
    w = csv.DictWriter(f, fieldnames=list(row))
    if new:
        w.writeheader()
    w.writerow(row)
print(row)
PY
}

log "Chuẩn bị: dừng Presto/Hive Metastore (nhường RAM), bật YARN"
$DC stop presto hive-metastore >/dev/null 2>&1
$DC --profile yarn up -d resourcemanager nodemanager 2>&1 | tail -2 | tee -a "$LOG"
for i in $(seq 1 30); do
  n=$($DC exec -T resourcemanager yarn node -list 2>/dev/null </dev/null | grep -c RUNNING)
  [ "${n:-0}" -ge 1 ] && break; sleep 5
done
log "NodeManager RUNNING: ${n:-0}"

log "Xuất tokens -> TSV cho Hadoop Streaming"
$SUBMIT /opt/project/batch/mapreduce/export_tokens.py </dev/null 2>&1 | grep "^\[export\]" | tee -a "$LOG"

for rep in $(seq "${REP_FROM:-1}" "$REPS"); do
  for v in ${MR_VARIANTS-combiner no-combiner}; do
    flag=""; [ "$v" = no-combiner ] && flag="--no-combiner"
    log "MR $v (lần $rep)"
    line=$($DC --profile yarn exec -T resourcemanager bash /opt/project/batch/mapreduce/run_tfidf_mr.sh \
           --out /news/tmp/e6/mr $flag </dev/null 2>>"$LOG" | grep "^\[mr\]" | sed 's/^\[mr\] //')
    [ -n "$line" ] && to_csv mapreduce "$v" "$rep" "$line" | tee -a "$LOG" || log "LỖI MR $v"
  done
  for v in ${SPARK_VARIANTS-exact-cache exact-nocache hashing}; do
    case $v in
      exact-cache) args="--mode exact" ;;
      exact-nocache) args="--mode exact --no-cache" ;;
      hashing) args="--mode hashing" ;;
    esac
    log "Spark $v (lần $rep)"
    line=$($SUBMIT /opt/project/batch/spark/05_tfidf.py $args --no-views --output-root /news/tmp/e6/spark \
           --report "" </dev/null 2>>"$LOG" | grep "^\[tfidf\]" | sed 's/^\[tfidf\] //')
    [ -n "$line" ] && to_csv spark "$v" "$rep" "$line" | tee -a "$LOG" || log "LỖI Spark $v"
  done
done

log "So sánh kết quả MR và Spark (top-10)"
$SUBMIT /opt/project/experiments/e6_mr_vs_spark/compare_topk.py </dev/null 2>>"$LOG" | grep "^\[compare\]" | tee -a "$LOG"

log "Tắt YARN, bật lại Presto/Hive Metastore"
$DC --profile yarn stop resourcemanager nodemanager >/dev/null 2>&1
$DC start hive-metastore presto >/dev/null 2>&1
log "Xong. CSV: $CSV"
