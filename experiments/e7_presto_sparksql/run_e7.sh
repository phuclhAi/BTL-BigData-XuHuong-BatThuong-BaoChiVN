#!/usr/bin/env bash
# E7: Presto vs Spark SQL trên cùng bảng Hive; Presto đọc Cassandra vs Hive; truy vấn liên nguồn.
# Chạy tuần tự từng pha để vừa RAM của máy (xem docs/su-co-2026-12-18.md):
#   A. Cassandra tắt; Hive Metastore + Presto bật: đăng ký bảng, chạy queries.sql trên Presto rồi trên Spark SQL
#   B. Cassandra bật: chạy queries_cassandra.sql trên Presto
# Kết quả: experiments/results/e7_presto_sparksql.csv (ghi mới mỗi lần chạy).
#
#   bash experiments/e7_presto_sparksql/run_e7.sh            # từ thư mục gốc repo, Git Bash
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/../.."
COMPOSE="docker compose -f infra/docker-compose.yml"
PY=${PY:-.venv/Scripts/python.exe}
REPS=${REPS:-3}
CSV=experiments/results/e7_presto_sparksql.csv
PHASES=${PHASES:-"A B"}

wait_presto() {
  for _ in $(seq 1 60); do
    if bash scripts/presto.sh --execute "SELECT 1" >/dev/null 2>&1; then return 0; fi
    sleep 5
  done
  echo "Presto không lên"; exit 1
}

if [[ " $PHASES " == *" A "* ]]; then
  echo "=== $(date '+%H:%M:%S') pha A: Presto vs Spark SQL (Hive)"
  $COMPOSE --profile serving stop cassandra-client cassandra3 cassandra2 cassandra1 >/dev/null 2>&1 || true
  $COMPOSE up -d hive-metastore presto
  wait_presto
  bash scripts/presto.sh --file /opt/query/hive/02_sync_partitions.sql >/dev/null
  bash scripts/presto.sh --file /opt/query/hive/03_create_views.sql >/dev/null
  # SHOW TABLES của Presto 0.289 bị timeout với HMS 3.1 (liệt kê view); kiểm tra bằng truy vấn đếm
  bash scripts/presto.sh --execute "SELECT 'bursts', count(*) FROM hive.news.bursts UNION ALL
      SELECT 'term_hourly_all', count(*) FROM hive.news.term_hourly_all" || true
  rm -f "$CSV"
  "$PY" experiments/e7_presto_sparksql/presto_runner.py --reps "$REPS"
  $COMPOSE exec -T spark-master /opt/spark/bin/spark-submit \
      --conf spark.executor.memory=1g --conf spark.cores.max=4 --driver-memory 768m \
      /opt/project/experiments/e7_presto_sparksql/spark_runner.py --reps "$REPS" 2>&1 \
      | grep -E '^\[e7|^\{|lỗi|^->|Error' || true
fi

if [[ " $PHASES " == *" B "* ]]; then
  echo "=== $(date '+%H:%M:%S') pha B: Presto đọc Cassandra"
  $COMPOSE --profile serving up -d --wait cassandra1 cassandra2 cassandra3
  $COMPOSE restart presto >/dev/null            # catalog cassandra kết nối lại khi cụm đã lên
  wait_presto
  "$PY" experiments/e7_presto_sparksql/presto_runner.py --reps "$REPS" \
      --queries experiments/e7_presto_sparksql/queries_cassandra.sql
fi
echo "=== $(date '+%H:%M:%S') xong"
