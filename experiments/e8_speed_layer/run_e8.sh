#!/usr/bin/env bash
# E8: speed layer, watermark x khoảng trigger, phát lại x100 (đề xuất bản 2, mục 9).
#
# Mỗi cấu hình: checkpoint mới -> bật speed layer (startingOffsets latest, topic replay_articles) -> phát lại
# 24 giờ dữ liệu (độ trễ thu thập lấy mẫu từ phân phối RSS thật, xem streaming/tools/make_replay.py) nhanh 100 lần
# -> speed layer tự dừng khi hết dữ liệu (--idle-stop) -> số đo ở runs/<label>.jsonl. Tổng hợp: summarize_e8.py.
#
# Chuẩn bị (một lần):
#   07_burst.py --asof 2026-12-17 --baseline-out term_baseline_asof_20261217 --baseline-only
#   cqlsh -f e8_schema.cql; 08_export_cassandra.py --only term_baseline --baseline-view ... --baseline-table term_baseline_e8
#   make_replay.py --start 2026-12-17T12:00 --end 2026-12-18T12:00
#
# Chạy từ thư mục gốc repo (Git Bash), Flume nên tạm dừng để đủ RAM (Kafka giữ dữ liệu, bật lại Flume đọc tiếp):
#   bash experiments/e8_speed_layer/run_e8.sh                       # mọi cấu hình
#   RUNS="wm2h_t30 wm30m_t30" bash experiments/e8_speed_layer/run_e8.sh
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/../.."

REPLAY=${REPLAY:-data/replay/replay_20261217T1200_20261218T1200.jsonl.gz}
SPEED=${SPEED:-100}
PY=${PY:-.venv/Scripts/python.exe}
COMPOSE="docker compose -f infra/docker-compose.yml"
OUT=experiments/e8_speed_layer/runs
mkdir -p "$OUT"

declare -A WM=( [wm30m_t30]="30 minutes" [wm2h_t30]="2 hours" [wm6h_t30]="6 hours"
                [wm2h_t10]="2 hours" [wm2h_t120]="2 hours" [wm2h_t30_z4]="2 hours" )
declare -A TR=( [wm30m_t30]="30 seconds" [wm2h_t30]="30 seconds" [wm6h_t30]="30 seconds"
                [wm2h_t10]="10 seconds" [wm2h_t120]="120 seconds" [wm2h_t30_z4]="30 seconds" )
declare -A Z=( [wm2h_t30_z4]=4 )                 # ngưỡng z của cảnh báo (mặc định 3)
RUNS=${RUNS:-"wm2h_t30 wm30m_t30 wm6h_t30 wm2h_t10 wm2h_t120 wm2h_t30_z4"}

for label in $RUNS; do
  echo "=== $(date '+%H:%M:%S') $label: watermark ${WM[$label]}, trigger ${TR[$label]}"
  rm -f "$OUT/$label.jsonl" "$OUT/$label.log" "$OUT/$label.done"
  $COMPOSE exec -T namenode hdfs dfs -rm -r -f "/news/checkpoints/e8_$label" >/dev/null 2>&1 || true
  $COMPOSE exec -T spark-master /opt/spark/bin/spark-submit \
      --conf spark.executor.memory=1g --conf spark.cores.max=2 --driver-memory 768m \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 \
      /opt/project/streaming/jobs/speed_layer.py --topic replay_articles --starting-offsets latest \
      --cassandra "${CASS:-cassandra1,cassandra2,cassandra3}" \
      --checkpoint "hdfs://namenode:8020/news/checkpoints/e8_$label" --baseline-table term_baseline_e8 \
      --watermark "${WM[$label]}" --trigger "${TR[$label]}" --speed "$SPEED" --z "${Z[$label]:-3}" \
      --layer "e8-$label" --label "$label" --metrics "/opt/project/$OUT/$label.jsonl" \
      --idle-stop 2 --stop-file "/opt/project/$OUT/$label.done" \
      > "$OUT/$label.log" 2>&1 &
  SPARK_PID=$!
  for _ in $(seq 1 60); do
    grep -q "đang chạy" "$OUT/$label.log" 2>/dev/null && break
    if ! kill -0 $SPARK_PID 2>/dev/null; then echo "speed layer dừng sớm"; tail -20 "$OUT/$label.log"; exit 1; fi
    sleep 5
  done
  sleep 20                                         # micro-batch đầu tiên (offset "latest") đã chạy xong
  PYTHONIOENCODING=utf-8 "$PY" ingestion/kafka_producer/replay_landing.py "$REPLAY" \
      --topic replay_articles --speedup "$SPEED" 2>&1 | tail -1
  touch "$OUT/$label.done"                           # speed layer dừng sau 2 chu kỳ trigger không có dữ liệu
  wait $SPARK_PID || { echo "speed layer lỗi"; tail -20 "$OUT/$label.log"; exit 1; }
  grep -c '"kind": "alert"' "$OUT/$label.jsonl" | sed 's/^/  cảnh báo: /'
done
echo "=== $(date '+%H:%M:%S') xong"
