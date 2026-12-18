#!/usr/bin/env bash
# Xuất các bảng tổng hợp ra CSV cho Tableau Public (không kết nối Presto được). Cần Presto + Hive Metastore đang chạy.
#   bash dashboard/tableau/export_extracts.sh            # -> dashboard/tableau/extracts/*.csv
set -euo pipefail
cd "$(dirname "$0")/../.."
OUT=dashboard/tableau/extracts
mkdir -p "$OUT"
q() {  # q <tên file> <SQL>
  bash scripts/presto.sh --output-format CSV_HEADER --execute "$2" > "$OUT/$1.csv"
  echo "$1.csv: $(($(wc -l < "$OUT/$1.csv") - 1)) dòng"
}
q articles_day_source "SELECT published_date, source, category, count(*) AS n_articles, avg(word_count) AS avg_words
  FROM articles WHERE published_date >= DATE '2026-11-15' GROUP BY 1, 2, 3"
q category_hour "SELECT category, hour(published_ts) AS hour_of_day, day_of_week(published_ts) AS weekday, count(*) AS n
  FROM articles WHERE published_date >= DATE '2026-11-15' GROUP BY 1, 2, 3"
q term_daily "SELECT term, CAST(hour AS date) AS day, sum(n_articles) AS n_articles, max(n_sources) AS max_sources
  FROM term_hourly_all WHERE published_month IN ('2026-11', '2026-12') GROUP BY 1, 2 HAVING sum(n_articles) >= 5"
q bursts "SELECT term, start_hour, end_hour, n_hours, n_articles, n_sources, hour_total, baseline, zscore,
  first_source, first_title, event_id, event_terms, event_size, day FROM bursts"
