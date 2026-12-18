#!/usr/bin/env bash
# Nhập data view, biểu đồ và dashboard vào Kibana (chạy lại thì ghi đè). Từ thư mục gốc repo:
#   docker compose -f infra/docker-compose.yml --profile serving --profile kibana up -d elasticsearch kibana
#   bash dashboard/kibana/setup.sh [http://localhost:5601]
set -euo pipefail
KB=${1:-http://localhost:5601}
cd "$(dirname "$0")"
python build_saved_objects.py
for _ in $(seq 1 60); do
  curl -fsS "$KB/api/status" 2>/dev/null | grep -q '"level":"available"' && break
  sleep 5
done
curl -fsS -X POST "$KB/api/saved_objects/_import?overwrite=true" -H "kbn-xsrf: true" \
     --form file=@news-dashboard.ndjson | head -c 600; echo
echo "Dashboard: $KB/app/dashboards#/view/dash-news"
