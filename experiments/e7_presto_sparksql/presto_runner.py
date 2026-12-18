"""E7, phía Presto: chạy bộ truy vấn qua REST API (/v1/statement), lấy thời gian và thống kê của coordinator.

Chạy trên máy host (chỉ dùng thư viện chuẩn), Presto ở cổng 8090:

    python experiments/e7_presto_sparksql/presto_runner.py [--queries queries.sql] [--reps 3]

Mỗi truy vấn: 1 lần làm nóng (không tính) + --reps lần đo. Thống kê lấy từ lần đo cuối: số split, số dòng / byte
Presto đọc từ nguồn (processedRows / processedBytes).
"""
from __future__ import annotations

import argparse
import json
import os
import statistics
import sys
import time
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from e7_common import HERE, append_csv, digest, parse_queries  # noqa: E402


def run(server: str, sql: str, catalog: str, schema: str) -> tuple[list, dict, float]:
    headers = {"X-Presto-User": "e7", "X-Presto-Catalog": catalog, "X-Presto-Schema": schema,
               "X-Presto-Time-Zone": "Asia/Ho_Chi_Minh", "Content-Type": "text/plain"}
    t = time.perf_counter()
    req = urllib.request.Request(f"{server}/v1/statement", data=sql.encode("utf-8"), headers=headers, method="POST")
    resp = json.load(urllib.request.urlopen(req, timeout=600))
    rows = []
    while True:
        rows += resp.get("data") or []
        if "error" in resp:
            raise RuntimeError(resp["error"].get("message"))
        nxt = resp.get("nextUri")
        if not nxt:
            break
        resp = json.load(urllib.request.urlopen(urllib.request.Request(nxt, headers=headers), timeout=600))
    return rows, resp.get("stats", {}), time.perf_counter() - t


def main() -> None:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")       # console Windows mặc định cp1252
    ap = argparse.ArgumentParser()
    ap.add_argument("--server", default="http://localhost:8090")
    ap.add_argument("--queries", default=os.path.join(HERE, "queries.sql"))
    ap.add_argument("--catalog", default="hive")
    ap.add_argument("--schema", default="news")
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--only", nargs="*")
    ap.add_argument("--csv", default="e7_presto_sparksql.csv")
    ap.add_argument("--engine", default="presto")
    args = ap.parse_args()

    out = []
    for q in parse_queries(args.queries):
        if args.only and q["id"] not in args.only:
            continue
        times, first = [], None
        try:
            rows, st, first = run(args.server, q["sql"], args.catalog, args.schema)       # làm nóng
            for _ in range(args.reps):
                rows, st, dt = run(args.server, q["sql"], args.catalog, args.schema)
                times.append(dt)
        except Exception as e:  # noqa: BLE001
            print(f"{q['id']} lỗi: {e}", flush=True)
            out.append({"engine": args.engine, "query": q["id"], "group": q["group"], "description": q["desc"],
                        "note": f"lỗi: {str(e)[:150]}"})
            continue
        rec = {"engine": args.engine, "query": q["id"], "group": q["group"], "description": q["desc"],
               "reps": len(times), "seconds_median": round(statistics.median(times), 3),
               "seconds_min": round(min(times), 3), "seconds_first": round(first, 3), "rows": len(rows),
               "digest": digest(rows), "splits": st.get("totalSplits"),
               "mb_read": round((st.get("processedBytes") or 0) / 2**20, 2),
               "processed_rows": st.get("processedRows"),
               "note": f"cpu {st.get('cpuTimeMillis')} ms, peak {round((st.get('peakMemoryBytes') or 0) / 2**20, 1)} MB"}
        out.append(rec)
        print(json.dumps(rec, ensure_ascii=False), flush=True)
    print("->", append_csv(args.csv, out))


if __name__ == "__main__":
    main()
