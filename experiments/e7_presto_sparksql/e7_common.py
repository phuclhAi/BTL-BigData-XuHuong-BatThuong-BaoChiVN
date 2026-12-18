"""Phần dùng chung của E7: đọc bộ truy vấn, chuẩn hóa kết quả để so hai engine, ghi CSV."""
from __future__ import annotations

import csv
import hashlib
import os
import re
from datetime import date, datetime
from decimal import Decimal

HERE = os.path.dirname(os.path.abspath(__file__))
RESULTS = os.path.join(HERE, "..", "results")
FIELDS = ["engine", "query", "group", "description", "reps", "seconds_median", "seconds_min", "seconds_first",
          "rows", "digest", "splits", "files_read", "mb_read", "processed_rows", "note"]


def parse_queries(path: str) -> list[dict]:
    """Tách file .sql theo dòng '-- Qn | nhóm | mô tả'."""
    out, cur = [], None
    for line in open(path, encoding="utf-8"):
        m = re.match(r"--\s*(Q\w+)\s*\|\s*([^|]+)\|\s*(.+)", line)
        if m:
            cur = {"id": m.group(1), "group": m.group(2).strip(), "desc": m.group(3).strip(), "sql": ""}
            out.append(cur)
        elif cur is not None and not line.lstrip().startswith("--"):
            cur["sql"] += line
    for q in out:
        q["sql"] = q["sql"].strip().rstrip(";").strip()
    return [q for q in out if q["sql"]]


def norm(v) -> str:
    """Presto trả timestamp dạng chuỗi, Spark trả datetime; số thực làm tròn 3 chữ số."""
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return str(v).lower()
    if isinstance(v, (float, Decimal)):
        return f"{float(v):.3f}"
    if isinstance(v, datetime):
        return v.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(v, date):
        return v.isoformat()
    s = str(v)
    if re.match(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d+)?$", s):
        return s[:19]
    return s


def digest(rows) -> str:
    h = hashlib.sha1()
    for r in rows:
        h.update(("\x1f".join(norm(v) for v in r) + "\n").encode("utf-8"))
    return h.hexdigest()[:12]


def append_csv(name: str, rows: list[dict]) -> str:
    os.makedirs(RESULTS, exist_ok=True)
    path = os.path.join(RESULTS, name)
    new = not os.path.exists(path)
    with open(path, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS, extrasaction="ignore")
        if new:
            w.writeheader()
        w.writerows(rows)
    return os.path.normpath(path)
