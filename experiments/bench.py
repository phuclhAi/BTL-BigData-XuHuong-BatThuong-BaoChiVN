"""Tiện ích đo dùng chung cho các thực nghiệm: bấm giờ, đọc số liệu scan của Spark, ghi CSV."""

from __future__ import annotations

import csv
import os
import statistics
import time
from typing import Callable


def timed(fn: Callable[[], object], repeat: int = 3) -> tuple[float, object]:
    """Chạy fn `repeat` lần, trả về (trung vị thời gian giây, kết quả lần cuối)."""
    times, res = [], None
    for _ in range(repeat):
        t0 = time.perf_counter()
        res = fn()
        times.append(time.perf_counter() - t0)
    return round(statistics.median(times), 3), res


def _children(node):
    name = node.getClass().getSimpleName()
    if name == "AdaptiveSparkPlanExec":
        return [node.executedPlan()]
    if name.endswith("QueryStageExec"):
        return [node.plan()]
    if name == "ReusedExchangeExec":
        return [node.child()]
    seq = node.children()
    return [seq.apply(i) for i in range(seq.size())]


def scan_metrics(df) -> dict:
    """Sau khi df đã chạy (collect), cộng số liệu của các nút đọc file: số file, số phân vùng, byte đọc."""
    out = {"files_read": 0, "partitions_read": 0, "bytes_read": 0}
    try:
        stack = [df._jdf.queryExecution().executedPlan()]
        while stack:
            node = stack.pop()
            if node.getClass().getSimpleName() == "FileSourceScanExec":
                m = node.metrics()
                for key, col in (("numFiles", "files_read"), ("numPartitions", "partitions_read"),
                                 ("filesSize", "bytes_read")):
                    if m.contains(key):
                        out[col] += int(m.apply(key).value())
            stack.extend(_children(node))
    except Exception as e:  # số liệu phụ, không làm hỏng phép đo chính
        out["error"] = str(e)[:120]
    return out


def append_csv(path: str, rows: list[dict]) -> None:
    if not rows:
        return
    os.makedirs(os.path.dirname(path), exist_ok=True)
    new = not os.path.exists(path)
    if not new:
        with open(path, encoding="utf-8") as f:
            fields = next(csv.reader(f))
    else:
        fields = list(dict.fromkeys(k for r in rows for k in r))
    with open(path, "a", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields, restval="", extrasaction="ignore")
        if new:
            w.writeheader()
        w.writerows(rows)


def print_table(rows: list[dict], cols: list[str]) -> None:
    widths = {c: max(len(c), *(len(str(r.get(c, ""))) for r in rows)) for c in cols}
    print(" | ".join(c.ljust(widths[c]) for c in cols))
    print("-+-".join("-" * widths[c] for c in cols))
    for r in rows:
        print(" | ".join(str(r.get(c, "")).ljust(widths[c]) for c in cols))
