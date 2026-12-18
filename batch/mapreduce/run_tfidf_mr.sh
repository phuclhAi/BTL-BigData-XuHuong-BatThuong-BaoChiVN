#!/usr/bin/env bash
# TF-IDF bằng chuỗi 4 job Hadoop Streaming trên YARN. Chạy TRONG container resourcemanager:
#   docker compose -f infra/docker-compose.yml --profile yarn exec -T resourcemanager \
#       bash /opt/project/batch/mapreduce/run_tfidf_mr.sh [--no-combiner] [--out /news/tmp/e6/mr] [--reduces 4]
# Đầu vào: /news/features/tokens_tsv (export_tokens.py). In một dòng "[mr] {json}" gồm thời gian và counter mỗi job.
set -euo pipefail
IN=/news/features/tokens_tsv
OUT=/news/features/tfidf_mr
COMBINER=1
REDUCES=4
SPLIT_MB=32          # tệp đầu vào ~30-40 MB: chia nhỏ để có >= 4 map chạy song song (4 vcore)
TOP_K=20
while [ $# -gt 0 ]; do
  case "$1" in
    --no-combiner) COMBINER=0 ;;
    --out) OUT="$2"; shift ;;
    --in) IN="$2"; shift ;;
    --reduces) REDUCES="$2"; shift ;;
    --split-mb) SPLIT_MB="$2"; shift ;;
    *) echo "tham số lạ: $1" >&2; exit 2 ;;
  esac
  shift
done
JAR=$(ls /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-*.jar)
PY=/opt/project/batch/mapreduce/tfidf_mr.py
N_DOCS=$(hdfs dfs -cat "$IN/_N_DOCS" 2>/dev/null)
LOG=/tmp/tfidf_mr_logs; rm -rf "$LOG"; mkdir -p "$LOG"
hdfs dfs -rm -r -f -skipTrash "$OUT" >/dev/null 2>&1 || true

run_job() {   # tên  đầu_vào  đầu_ra  số_trường_khóa  mapper  reducer  [tùy chọn thêm...]
  local name=$1 input=$2 output=$3 keys=$4 mapper=$5 reducer=$6; shift 6
  local t0=$(date +%s%N)
  hadoop jar "$JAR" \
    -D mapreduce.job.name="tfidf-$name" \
    -D stream.num.map.output.key.fields="$keys" \
    -D mapreduce.job.reduces="$REDUCES" \
    -D mapreduce.input.fileinputformat.split.maxsize=$((SPLIT_MB * 1024 * 1024)) \
    -D dfs.replication=2 \
    -files "$PY" \
    -input "$input" -output "$output" \
    -mapper "python tfidf_mr.py $mapper" -reducer "python tfidf_mr.py $reducer" "$@" \
    > "$LOG/$name.out" 2> "$LOG/$name.log"
  local t1=$(date +%s%N)
  echo "$name $(( (t1 - t0) / 1000000 ))" >> "$LOG/times"   # ms
}

C=()
[ "$COMBINER" = 1 ] && C=(-combiner "python tfidf_mr.py sum")
run_job 1-count "$IN"      "$OUT/j1" 2 map1 sum ${C[@]+"${C[@]}"}   # bash 4.2 + set -u: mảng rỗng
run_job 2-tf    "$OUT/j1"  "$OUT/j2" 1 map2 reduce2
run_job 3-idf   "$OUT/j2"  "$OUT/j3" 1 map3 reduce3 -cmdenv N_DOCS="$N_DOCS"
run_job 4-topk  "$OUT/j3"  "$OUT/top" 1 map4 reduce4 -cmdenv TOP_K="$TOP_K"

# Tổng hợp counter từ log client (hadoop in counter khi job xong). Image apache/hadoop ghi log client ra STDOUT
# nên đọc cả .out và .log. Đoạn Python dưới chạy bằng Python 2.7: chỉ dùng ký tự ASCII.
python - "$LOG" "$COMBINER" "$N_DOCS" "$OUT" <<'PY'
import json, re, sys, os
log, comb, n, out = sys.argv[1], sys.argv[2] == "1", int(sys.argv[3]), sys.argv[4]
keys = ["Map input records", "Map output records", "Map output bytes", "Map output materialized bytes",
        "Combine input records", "Combine output records", "Reduce shuffle bytes", "Reduce input records",
        "Reduce output records", "Launched map tasks", "Launched reduce tasks", "Spilled Records",
        "HDFS: Number of bytes written", "GC time elapsed (ms)", "CPU time spent (ms)"]
times = dict(l.split() for l in open(os.path.join(log, "times")))
jobs = []
for name in ["1-count", "2-tf", "3-idf", "4-topk"]:
    txt = open(os.path.join(log, name + ".out")).read() + open(os.path.join(log, name + ".log")).read()
    c = {}
    for k in keys:
        m = re.search(r"\s" + re.escape(k) + r"=(\d+)", txt)
        if m:
            c[k] = int(m.group(1))
    jobs.append({"job": name, "seconds": round(int(times[name]) / 1000.0, 1), "counters": c})
tot = lambda k: sum(j["counters"].get(k, 0) for j in jobs)
print("[mr] " + json.dumps({"combiner": comb, "n_docs": n, "output": out,
      "seconds_total": round(sum(j["seconds"] for j in jobs), 1),
      "shuffle_mb": round(tot("Reduce shuffle bytes") / 2.0**20, 1),
      "map_output_records": tot("Map output records"), "jobs": jobs}))
PY
