#!/usr/bin/env bash
# E9 - Hai loại NoSQL trên cùng dữ liệu (đề xuất bản 2, mục 9; bài giảng chương 4.1).
#
# Cùng tập bài (clean + tokens): Cassandra 3 node RF = 3 (2 bảng thiết kế theo truy vấn) và Elasticsearch 1 node
# (index articles-YYYY.MM, 3 shard). Đo: tốc độ ghi từ Spark, dung lượng, độ trễ Q1 theo khóa, Q2 theo khoảng,
# Q3 toàn văn, Q4 tổng hợp (experiments/e9_nosql/e9_queries.py).
#
#   bash experiments/e9_nosql/run_e9.sh        # từ thư mục gốc project (Git Bash)
set -u
export MSYS_NO_PATHCONV=1 PYTHONIOENCODING=utf-8
cd "$(dirname "$0")/../.."
DC="docker compose -f infra/docker-compose.yml"
DCS="$DC --profile serving"
CSV=experiments/results/e9_nosql.csv
LOG=experiments/results/e9_nosql_$(date +%Y%m%d_%H%M%S).log
RUN_AT=$(date +%Y-%m-%dT%H:%M:%S%z)
PY=.venv/Scripts/python; [ -x "$PY" ] || PY=python3
SUBMIT="timeout 3600 $DC exec -T spark-master /opt/spark/bin/spark-submit --conf spark.executor.memory=1536m --driver-memory 768m"
mkdir -p experiments/results
log() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$LOG"; }

csv() {   # system metric value [note]
  "$PY" - "$CSV" "$RUN_AT" "$@" <<'PY'
import csv, os, sys
path, run_at, system, metric, value = sys.argv[1:6]
note = sys.argv[6] if len(sys.argv) > 6 else ""
new = not os.path.exists(path)
with open(path, "a", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    if new:
        w.writerow(["run_at", "system", "metric", "value", "note"])
    w.writerow([run_at, system, metric, value, note])
PY
}

# Máy này chỉ cho VM ~5-6 GB RAM thật (docs/su-co-2026-12-18.md): Spark không chạy cùng lúc với cả Cassandra
# lẫn Elasticsearch. Trình tự: (1) nạp ES khi tắt Cassandra; (2) nạp Cassandra khi tắt ES và Flume
# (Kafka giữ dữ liệu, Flume đọc tiếp theo offset); (3) đo dung lượng và truy vấn khi Spark rảnh.
log "Dừng YARN / Presto / Hive Metastore / Cassandra (nhường RAM), bật Elasticsearch"
$DC --profile yarn stop resourcemanager nodemanager presto hive-metastore >/dev/null 2>&1
$DCS stop cassandra-client cassandra3 cassandra2 cassandra1 >/dev/null 2>&1
$DCS up -d --wait elasticsearch 2>&1 | tail -1
bash serving/elasticsearch/setup.sh >/dev/null && log "Template ES đã tạo"

log "(1) Ghi vào Elasticsearch (09_index_es.py)"
line=$($SUBMIT --packages org.elasticsearch:elasticsearch-spark-30_2.12:8.15.3 /opt/project/batch/spark/09_index_es.py \
       </dev/null 2>>"$LOG" | grep '^\[index_es\]' | sed 's/^\[index_es\] //')
log "ES: $line"
[ -n "$line" ] && csv elasticsearch write_docs_per_s "$(echo "$line" | "$PY" -c 'import json,sys; print(json.load(sys.stdin)["docs_per_second"])')" "1 node, 0 replica, refresh 1s"

log "(2) Tắt Elasticsearch và Flume, bật Cassandra"
$DCS stop elasticsearch flume >/dev/null 2>&1
$DCS up -d cassandra1 cassandra2 cassandra3 cassandra-client 2>&1 | tail -1
for _ in $(seq 1 60); do
  [ "$($DCS exec -T cassandra1 nodetool status 2>/dev/null </dev/null | grep -c '^UN')" = 3 ] && break; sleep 10
done
$DCS exec -T cassandra-client cqlsh cassandra1 -f /opt/serving/schema.cql </dev/null 2>/dev/null
$DCS exec -T cassandra-client cqlsh cassandra1 -f /opt/experiments/e9_nosql/e9_schema.cql </dev/null 2>/dev/null
log "Đẩy batch view sang Cassandra (08_export_cassandra.py, không thuộc phép đo E9)"
$SUBMIT --conf spark.executor.memory=1g --packages com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 \
    /opt/project/batch/spark/08_export_cassandra.py </dev/null 2>>"$LOG" | grep '^\[export_cassandra\]' | tee -a "$LOG" | cut -c1-300
log "Ghi vào Cassandra (load_cassandra.py)"
line=$($SUBMIT --conf spark.executor.memory=1g --packages com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 \
       /opt/project/experiments/e9_nosql/load_cassandra.py </dev/null 2>>"$LOG" | grep '^\[e9_load\]' | sed 's/^\[e9_load\] //')
log "Cassandra: $line"
[ -n "$line" ] && csv cassandra write_docs_per_s "$(echo "$line" | "$PY" -c 'import json,sys; print(json.load(sys.stdin)["articles_by_id"]["rows_per_second"])')" "articles_by_id, RF=3, LOCAL_QUORUM, 4 ghi song song"

log "(3) Bật lại Elasticsearch (Spark rảnh, Flume vẫn tắt)"
$DCS up -d --wait elasticsearch 2>&1 | tail -1

log "Dung lượng"
curl -s -XPOST 'localhost:9200/articles-*/_refresh' >/dev/null; curl -s -XPOST 'localhost:9200/articles-*/_flush' >/dev/null
es_bytes=$(curl -s 'localhost:9200/_cat/indices/articles-*?bytes=b&h=pri.store.size' | awk '{s+=$1} END{print s}')
es_docs=$(curl -s 'localhost:9200/_cat/indices/articles-*?h=docs.count' | awk '{s+=$1} END{print s}')
log "ES: $es_docs tài liệu, $(( es_bytes / 1048576 )) MB (primary)"
csv elasticsearch store_mb_primary $(( es_bytes / 1048576 )) "docs=$es_docs, best_compression"
c_total=0
for n in cassandra1 cassandra2 cassandra3; do
  $DCS exec -T $n nodetool flush news </dev/null >/dev/null 2>&1
  b=$($DCS exec -T $n nodetool tablestats news.articles_by_id news.articles_by_source_day </dev/null 2>/dev/null |
      awk -F: '/Space used \(live\)/{gsub(/ /,"",$2); s+=$2} END{print s+0}')
  c_total=$(( c_total + b ))
done
log "Cassandra: $(( c_total / 1048576 )) MB trên 3 node (RF = 3) -> $(( c_total / 3 / 1048576 )) MB mỗi bản sao"
csv cassandra store_mb_per_replica $(( c_total / 3 / 1048576 )) "2 bảng; tổng 3 node = $(( c_total / 1048576 )) MB"

log "Truy vấn Q1-Q4"
$DCS exec -T cassandra-client python3 /opt/experiments/e9_nosql/e9_queries.py </dev/null 2>>"$LOG" | grep '^\[e9\]' |
  sed 's/^\[e9\] //' | while read -r js; do
    echo "$js" >> "$LOG"
    sys=$(echo "$js" | "$PY" -c 'import json,sys; d=json.load(sys.stdin); print(d["system"])')
    q=$(echo "$js" | "$PY" -c 'import json,sys; d=json.load(sys.stdin); print(d["query"])')
    p50=$(echo "$js" | "$PY" -c 'import json,sys; d=json.load(sys.stdin); print(d["p50_ms"])')
    p95=$(echo "$js" | "$PY" -c 'import json,sys; d=json.load(sys.stdin); print(d["p95_ms"])')
    csv "$sys" "${q}_p50_ms" "$p50"; csv "$sys" "${q}_p95_ms" "$p95"
    echo "  $sys $q p50=$p50 ms p95=$p95 ms" | tee -a "$LOG"
  done
log "Bật lại Flume"
$DC start flume >/dev/null 2>&1
log "Xong. CSV: $CSV"
