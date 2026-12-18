"""Chạy câu lệnh SQL trên Impala qua cổng HiveServer2 (21050). Image Impala không có impala-shell.

    .venv/Scripts/python scripts/impala_sql.py -f query/impala/01_create_tables.sql
    .venv/Scripts/python scripts/impala_sql.py -e "SELECT count(*) FROM news.articles"
"""
import argparse
import re
import sys
import time

from impala.dbapi import connect

sys.stdout.reconfigure(encoding="utf-8")
ap = argparse.ArgumentParser()
ap.add_argument("-f", "--file")
ap.add_argument("-e", "--execute")
ap.add_argument("--host", default="localhost")
ap.add_argument("--port", type=int, default=21050)
args = ap.parse_args()

sql = open(args.file, encoding="utf-8").read() if args.file else args.execute
sql = re.sub(r"--[^\n]*", "", sql)
stmts = [s.strip() for s in sql.split(";") if s.strip()]
cur = connect(host=args.host, port=args.port, timeout=600).cursor()
for st in stmts:
    t0 = time.perf_counter()
    cur.execute(st)
    rows = cur.fetchall() if cur.description else []
    print(f"-- {' '.join(st.split())[:80]}  ({time.perf_counter() - t0:.2f}s)")
    if cur.description:
        print(" | ".join(d[0] for d in cur.description))
        for r in rows[:50]:
            print(" | ".join(str(x) for x in r))
