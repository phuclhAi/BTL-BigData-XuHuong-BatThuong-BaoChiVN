#!/usr/bin/env bash
# Chạy presto-cli trong container. Ví dụ:
#   scripts/presto.sh --execute "SELECT count(*) FROM hive.news.articles"
#   scripts/presto.sh --file /opt/query/presto/01_kiem_tra_du_lieu.sql
# (thư mục query/ được gắn vào /opt/query trong container presto)
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."
exec timeout "${PRESTO_TIMEOUT:-600}" docker compose -f infra/docker-compose.yml exec -T presto \
  presto-cli --server localhost:8080 --catalog hive --schema news --output-format ALIGNED "$@"
