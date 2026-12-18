"""Tổng hợp log của run_e4.sh thành experiments/results/e4_kafka.csv.

    python experiments/e4_kafka/analyze_e4.py

Phần 2 (tắt broker): mất = giá trị producer đã nhận ack thành công nhưng không có trong topic; trùng = giá trị xuất
hiện > 1 lần trong topic. Phần 3 (consumer group): khoảng dừng = từ partitions_revoked tới partitions_assigned kế tiếp
của từng consumer; đọc trùng = tổng số bản ghi các consumer đọc - số offset khác nhau.
"""
from __future__ import annotations

import collections
import sys
import csv
import json
import os
import re
import statistics

HERE = os.path.dirname(os.path.abspath(__file__))
RUNS = os.path.join(HERE, "runs")
OUT = os.path.join(HERE, "..", "results", "e4_kafka.csv")


def jsonl(path):
    out = []
    if not os.path.exists(path):
        return out
    for line in open(path, encoding="utf-8", errors="replace"):
        line = line.strip()
        if line.startswith("{"):
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError:
                pass
    return out


def throughput(rows):
    """Mỗi cấu hình có thể đo nhiều lượt (rep=...): lấy trung vị từng chỉ số."""
    path = os.path.join(RUNS, "throughput.log")
    if not os.path.exists(path):
        return
    pat = re.compile(r"partitions=(\d+) acks=(\w+) \| (\d+) records sent, ([\d.]+) records/sec \(([\d.]+) MB/sec\), "
                     r"([\d.]+) ms avg latency, ([\d.]+) ms max latency, (\d+) ms 50th, (\d+) ms 95th, (\d+) ms 99th")
    runs = collections.defaultdict(list)
    for line in open(path, encoding="utf-8"):
        m = pat.search(line)
        if m:
            runs[(int(m[1]), m[2])].append({"records": int(m[3]), "records_per_s": float(m[4]), "mb_per_s": float(m[5]),
                                            "lat_avg_ms": float(m[6]), "lat_p50_ms": int(m[8]),
                                            "lat_p95_ms": int(m[9]), "lat_p99_ms": int(m[10])})
    for (p, acks), lst in sorted(runs.items()):
        rec = {"part": "1_throughput", "config": f"partitions={p} acks={acks}", "reps": len(lst),
               "records": lst[0]["records"]}
        for k in ("records_per_s", "mb_per_s", "lat_avg_ms", "lat_p50_ms", "lat_p95_ms", "lat_p99_ms"):
            rec[k] = round(statistics.median(x[k] for x in lst), 2)
        rec["mb_per_s_min_max"] = f"{min(x['mb_per_s'] for x in lst)} / {max(x['mb_per_s'] for x in lst)}"
        rows.append(rec)


def durability(rows):
    for mode in ("acks0", "acks1", "acksall_noidem", "acksall_idem"):
        prod = jsonl(os.path.join(RUNS, f"prod_{mode}.log"))
        if not prod:
            continue
        ok = {e["value"] for e in prod if e.get("name") == "producer_send_success"}
        err = sum(1 for e in prod if e.get("name") == "producer_send_error")
        cons_path = os.path.join(RUNS, f"cons_{mode}.txt")
        vals = [l.strip() for l in open(cons_path, encoding="utf-8")] if os.path.exists(cons_path) else []
        cnt = collections.Counter(vals)
        rows.append({"part": "2_broker_kill", "config": mode, "records": 40000, "acked": len(ok), "send_errors": err,
                     "in_topic": len(vals), "lost_acked": len(ok - set(cnt)),
                     "duplicates": sum(c - 1 for c in cnt.values() if c > 1),
                     "unacked_but_written": len(set(cnt) - ok)})


def group(rows):
    produced = sum(1 for e in jsonl(os.path.join(RUNS, "grp_prod.log")) if e.get("name") == "producer_send_success")
    seen = collections.Counter()
    total = 0
    for c in ("c1", "c2", "c3"):
        ev = jsonl(os.path.join(RUNS, f"grp_{c}.log"))
        if not ev:
            continue
        pauses, revoked_at, n = [], None, 0
        assigned = []
        for e in ev:
            if e.get("name") == "partitions_revoked":
                revoked_at = e["timestamp"]
            elif e.get("name") == "partitions_assigned":
                assigned.append(len(e.get("partitions", [])))
                if revoked_at is not None:
                    pauses.append(e["timestamp"] - revoked_at)
                    revoked_at = None
            elif e.get("name") == "records_consumed":
                for p in e.get("partitions", []):
                    for off in range(p["minOffset"], p["maxOffset"] + 1):
                        seen[(p["partition"], off)] += 1
                    n += p["count"]
        total += n
        rows.append({"part": "3_consumer_group", "config": c, "records": n,
                     "assignments": " -> ".join(map(str, assigned)),
                     "rebalance_pause_ms": " / ".join(str(p) for p in pauses)})
    if seen:
        rows.append({"part": "3_consumer_group", "config": "tổng", "records": total, "acked": produced,
                     "in_topic": len(seen), "duplicates": total - len(seen),
                     "lost_acked": max(produced - len(seen), 0)})


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    rows: list[dict] = []
    throughput(rows), durability(rows), group(rows)
    fields = ["part", "config", "reps", "records", "records_per_s", "mb_per_s", "mb_per_s_min_max", "lat_avg_ms", "lat_p50_ms", "lat_p95_ms",
              "lat_p99_ms", "acked", "send_errors", "in_topic", "lost_acked", "duplicates", "unacked_but_written",
              "assignments", "rebalance_pause_ms"]
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader(), w.writerows(rows)
    for r in rows:
        print({k: v for k, v in r.items() if v not in (None, "")})
    print("->", os.path.normpath(OUT))


if __name__ == "__main__":
    main()
