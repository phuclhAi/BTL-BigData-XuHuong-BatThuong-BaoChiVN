#!/usr/bin/env bash
# E5 - Cassandra và CAP (đề xuất bản 2, mục 9; bài giảng chương 4.2, 4.3).
#
# Keyspace news, RF = 3 trên 3 node. Ghi rồi đọc N khóa ở các mức ONE / QUORUM / ALL, lần lượt khi:
#   all_up   : 3/3 node sống
#   one_down : giết cassandra3 (docker kill)  -> ALL phải lỗi Unavailable; ONE, QUORUM vẫn chạy
#   two_down : giết thêm cassandra2           -> chỉ ONE còn chạy (QUORUM cần 2/3)
#   recovered: bật lại 2 node; đo thời gian về UN và thời gian phát lại hint (hinted handoff),
#              rồi đọc ALL các khóa đã ghi lúc node chết: phải đủ.
#
#   bash experiments/e5_cassandra_cap/run_e5.sh        # từ thư mục gốc project (Git Bash); N=1000 mặc định
set -u
export MSYS_NO_PATHCONV=1 PYTHONIOENCODING=utf-8
cd "$(dirname "$0")/../.."
DC="docker compose -f infra/docker-compose.yml --profile serving"
N=${N:-1000}
CSV=experiments/results/e5_cassandra_cap.csv
LOG=experiments/results/e5_cassandra_cap_$(date +%Y%m%d_%H%M%S).log
RUN_AT=$(date +%Y-%m-%dT%H:%M:%S%z)
PY=.venv/Scripts/python; [ -x "$PY" ] || PY=python3
mkdir -p experiments/results
log() { echo "[$(date +%H:%M:%S)] $*" | tee -a "$LOG"; }
now() { date +%s.%N; }
since() { awk -v a="$1" -v b="$(now)" 'BEGIN{printf "%.1f", b-a}'; }
nodetool() { local node=$1; shift; $DC exec -T "$node" nodetool "$@" </dev/null 2>/dev/null; }
ring() { nodetool cassandra1 status | awk '/^[UD][NLJM] /{printf "%s ", $1}'; }
# listpendinghints: "Host ID  Address  Rack  DC  Status  Total files  Newest  Oldest" -> cột 6 = số file hint
hints() { nodetool "$1" listpendinghints | awk '$1 ~ /^[0-9a-f-]{36}$/ {s+=$6} END{print s+0}'; }

client() {   # phase offset [cl...]
  local phase=$1 off=$2; shift 2
  $DC exec -T cassandra-client python3 /opt/experiments/e5_cassandra_cap/e5_client.py \
      --phase "$phase" --n "$N" --offset "$off" --cl "$@" </dev/null 2>>"$LOG" | grep '^\[e5\]' | sed 's/^\[e5\] //' |
  while read -r js; do
    echo "$js" >> "$LOG"
    "$PY" - "$CSV" "$RUN_AT" "$js" <<'PY'
import csv, json, os, sys
path, run_at, js = sys.argv[1:4]
d = json.loads(js)
row = {"run_at": run_at, "phase": d["phase"], "cl": d["cl"], "op": d["op"], "n": d["n"], "ok": d["ok"],
       "found": d["found"] if d["op"] == "read" else "",
       "errors": ";".join("%s=%d" % kv for kv in sorted(d["errors"].items())), "ops_per_s": d["ops_per_s"],
       "p50_ms": d["p50_ms"], "p95_ms": d["p95_ms"], "p99_ms": d["p99_ms"], "mean_ms": d["mean_ms"],
       "hosts_up_seen": d["hosts_up_seen"]}
new = not os.path.exists(path)
with open(path, "a", newline="", encoding="utf-8") as f:
    w = csv.DictWriter(f, fieldnames=list(row))
    if new:
        w.writeheader()
    w.writerow(row)
print("  %-9s %-6s %-5s ok=%4d/%d  p50=%s ms  p99=%s ms  %s" % (row["phase"], row["cl"], row["op"], row["ok"],
      row["n"], row["p50_ms"], row["p99_ms"], row["errors"] or ""))
PY
  done | tee -a "$LOG"
}

wait_ring() {  # chuỗi trạng thái mong đợi, ví dụ "UN UN DN"
  local want=$1 t0; t0=$(now)
  for _ in $(seq 1 120); do
    [ "$(echo $(ring | tr ' ' '\n' | sort))" = "$(echo $(echo "$want" | tr ' ' '\n' | sort))" ] && { since "$t0"; return; }
    sleep 2
  done
  echo "timeout"
}

log "Bật cụm Cassandra (3 node, lần lượt) + client"
$DC up -d cassandra1 cassandra2 cassandra3 cassandra-client 2>&1 | tail -1
$DC exec -T cassandra-client cqlsh cassandra1 -f /opt/serving/schema.cql </dev/null
$DC exec -T cassandra-client cqlsh cassandra1 -e "TRUNCATE news.e5_kv" </dev/null 2>/dev/null
log "Vòng: $(ring)"

log "Pha all_up"
client all_up 0 ONE QUORUM ALL

log "docker kill cassandra3"
docker kill news-bigdata-cassandra3-1 >/dev/null; T_KILL3=$(now)
log "cassandra1 thấy DN sau $(wait_ring 'UN UN DN') s"
client one_down 100000 ONE QUORUM ALL
sleep 12   # hint ghi ra file sau hints_flush_period (10 s)
log "Hint đang chờ cho cassandra3: cassandra1=$(hints cassandra1) cassandra2=$(hints cassandra2) (số file hint)"

log "docker kill cassandra2"
docker kill news-bigdata-cassandra2-1 >/dev/null
log "cassandra1 thấy DN sau $(wait_ring 'UN DN DN') s"
client two_down 200000 ONE QUORUM ALL

log "Bật lại cassandra2, cassandra3"
T_START=$(now)
docker start news-bigdata-cassandra2-1 news-bigdata-cassandra3-1 >/dev/null
log "Về UN UN UN sau $(wait_ring 'UN UN UN') s"
for _ in $(seq 1 90); do
  h=$(( $(hints cassandra1) + $(hints cassandra2) + $(hints cassandra3) ))
  [ "$h" -eq 0 ] && break; sleep 2
done
log "Hint còn lại: $h, phát lại xong sau $(since "$T_START") s kể từ lúc bật lại"
for n in cassandra1 cassandra2 cassandra3; do
  c=$(docker logs --since "$(( $(date +%s) - ${T_START%.*} + 5 ))s" "news-bigdata-$n-1" 2>&1 | grep -c "Finished hinted handoff")
  log "  $n: phát lại $c file hint"
done

log "Pha recovered: đọc ALL các khóa đã ghi lúc thiếu node"
$DC exec -T cassandra-client python3 /opt/experiments/e5_cassandra_cap/e5_client.py --phase recovered_check \
    --n "$N" --offset 100000 --cl ALL ALL ALL --ops read </dev/null 2>>"$LOG" | grep '^\[e5\]' | tee -a "$LOG" |
  sed 's/^\[e5\] //' | "$PY" -c "import json,sys
cls = iter(['ONE', 'QUORUM', 'ALL'])
for l in sys.stdin:
    d = json.loads(l)
    print('  khóa ghi lúc one_down bằng %-6s -> đọc ALL: thành công %d/%d, có dữ liệu %d %s'
          % (next(cls), d['ok'], d['n'], d['found'], d['errors'] or ''))" | tee -a "$LOG"
client recovered 300000 ONE QUORUM ALL
log "Xong. CSV: $CSV"
