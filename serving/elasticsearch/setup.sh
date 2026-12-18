#!/usr/bin/env bash
# Tạo index template articles-* và bursts (chạy một lần sau khi bật Elasticsearch). Từ thư mục gốc project:
#   bash serving/elasticsearch/setup.sh [http://localhost:9200]
set -euo pipefail
ES=${1:-http://localhost:9200}
cd "$(dirname "$0")"
curl -fsS -X PUT "$ES/_index_template/articles" -H 'Content-Type: application/json' \
     --data-binary @articles-template.json && echo
curl -fsS -X PUT "$ES/_index_template/bursts" -H 'Content-Type: application/json' \
     --data-binary @bursts-template.json && echo
curl -fsS "$ES/_index_template/articles" | head -c 300; echo
