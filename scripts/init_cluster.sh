#!/usr/bin/env bash
# Khởi tạo cụm sau khi `docker compose -f infra/docker-compose.yml up -d`:
#   - tạo các vùng dữ liệu trên HDFS (đề xuất bản 2, mục 6.2)
#   - tạo topic Kafka (mục 6.1)
# Chạy lại nhiều lần không sao (bỏ qua thứ đã có).
# Máy cá nhân: raw_articles giữ 12 giờ (Flume ghi xuống HDFS ngay); cụm thật: KAFKA_RETENTION_MS=604800000 (7 ngày).
#
#   bash scripts/init_cluster.sh
#   KAFKA_RF=3 HDFS_RF=2 bash scripts/init_cluster.sh     # cụm 3 node
set -euo pipefail
cd "$(dirname "$0")/.."
# Git Bash trên Windows tự đổi "/news/..." thành "C:/Program Files/Git/news/...": tắt việc này.
export MSYS_NO_PATHCONV=1

COMPOSE="docker compose -f infra/docker-compose.yml"
KAFKA_RF="${KAFKA_RF:-1}"
HDFS_RF="${HDFS_RF:-1}"
PARTITIONS="${PARTITIONS:-6}"

echo "== HDFS: tạo vùng dữ liệu"
$COMPOSE exec -T namenode hdfs dfs -mkdir -p \
  /news/landing/articles \
  /news/archive/articles \
  /news/clean/articles \
  /news/features \
  /news/views \
  /news/checkpoints
$COMPOSE exec -T namenode hdfs dfs -setrep -R "$HDFS_RF" /news >/dev/null
$COMPOSE exec -T namenode hdfs dfs -ls /news

echo "== Kafka: tạo topic"
KT="/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092"
# raw_articles: khóa = article_id -> mọi phiên bản của một bài cùng partition, giữ thứ tự
$COMPOSE exec -T kafka $KT --create --if-not-exists --topic raw_articles \
  --partitions "$PARTITIONS" --replication-factor "$KAFKA_RF" \
  --config retention.ms="${KAFKA_RETENTION_MS:-43200000}" \
  --config max.message.bytes=5242880 \
  --config min.insync.replicas="$(( KAFKA_RF > 1 ? 2 : 1 ))"
$COMPOSE exec -T kafka $KT --create --if-not-exists --topic alerts \
  --partitions 1 --replication-factor "$KAFKA_RF" \
  --config retention.ms=2592000000
# replay_articles: dữ liệu phát lại x100 cho speed layer (E8, demo); tách khỏi raw_articles để Flume không ghi
# bản phát lại vào master dataset
$COMPOSE exec -T kafka $KT --create --if-not-exists --topic replay_articles \
  --partitions "$PARTITIONS" --replication-factor "$KAFKA_RF" --config retention.ms=86400000
$COMPOSE exec -T kafka $KT --describe --topic raw_articles
$COMPOSE exec -T kafka $KT --describe --topic alerts
