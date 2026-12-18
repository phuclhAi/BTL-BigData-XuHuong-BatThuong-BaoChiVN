#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""TF-IDF bằng chuỗi 4 job Hadoop Streaming (bài giảng chương 6). Chạy được với Python 2.7 (image Hadoop)
và Python 3 (kiểm thử cục bộ). Mọi chuỗi xử lý như bytes/str thô: không cần giải mã UTF-8.

Đầu vào (xuất từ features/tokens bằng export_tokens.py): mỗi dòng `article_id \\t tok1 tok2 ...`

  Job 1  map1 / sum (combiner + reducer)   -> term \\t doc \\t n          n = số lần term xuất hiện trong doc
  Job 2  map2 / reduce2   (khóa = doc)     -> term \\t doc \\t tf         tf = n / tổng n của doc
  Job 3  map3 / reduce3   (khóa = term)    -> doc \\t term \\t tfidf \\t df tfidf = tf * ln(N / df), N lấy từ N_DOCS
  Job 4  map4 / reduce4   (khóa = doc)     -> doc \\t rank \\t term \\t tfidf  top-K (TOP_K, mặc định 20)

Định nghĩa giống hệt batch/spark/05_tfidf.py để so sánh kết quả (E6). Xếp hạng: điểm giảm dần, rồi term tăng dần.

    python tfidf_mr.py map1 < input | sort | python tfidf_mr.py sum | ...   (xem run_tfidf_mr.sh)
"""
from __future__ import division, print_function

import math
import os
import sys

FMT = "%.6g"


def lines():
    for line in sys.stdin:
        line = line.rstrip("\n")
        if line:
            yield line.split("\t")


def map1():
    for f in lines():
        if len(f) < 2:
            continue
        doc = f[0]
        for t in f[1].split(" "):
            if t:
                print("%s\t%s\t1" % (t, doc))


def sum_counts():
    """Dùng cho cả combiner và reducer của job 1 (phép cộng có tính kết hợp)."""
    key, total = None, 0
    for t, doc, n in lines():
        k = (t, doc)
        if k != key:
            if key is not None:
                print("%s\t%s\t%d" % (key[0], key[1], total))
            key, total = k, 0
        total += int(n)
    if key is not None:
        print("%s\t%s\t%d" % (key[0], key[1], total))


def map2():
    for t, doc, n in lines():
        print("%s\t%s\t%s" % (doc, t, n))


def _flush_doc(doc, items):
    total = sum(n for _, n in items)
    for t, n in items:
        print("%s\t%s\t%s" % (t, doc, FMT % (n / total)))


def reduce2():
    doc, items = None, []
    for d, t, n in lines():
        if d != doc:
            if doc is not None:
                _flush_doc(doc, items)
            doc, items = d, []
        items.append((t, int(n)))
    if doc is not None:
        _flush_doc(doc, items)


def map3():
    for t, doc, tf in lines():          # khóa đã là term: chỉ chuyển tiếp
        print("%s\t%s\t%s" % (t, doc, tf))


def _flush_term(t, items, n_docs):
    df = len(items)
    idf = math.log(n_docs / df)
    for doc, tf in items:
        print("%s\t%s\t%s\t%d" % (doc, t, FMT % (tf * idf), df))


def reduce3():
    n_docs = float(os.environ["N_DOCS"])
    term, items = None, []
    for t, doc, tf in lines():
        if t != term:
            if term is not None:
                _flush_term(term, items, n_docs)
            term, items = t, []
        items.append((doc, float(tf)))
    if term is not None:
        _flush_term(term, items, n_docs)


def map4():
    for doc, t, score, _df in lines():
        print("%s\t%s\t%s" % (doc, t, score))


def _flush_top(doc, items, k):
    items.sort(key=lambda x: (-x[1], x[0]))
    for i, (t, s) in enumerate(items[:k], 1):
        print("%s\t%d\t%s\t%s" % (doc, i, t, FMT % s))


def reduce4():
    k = int(os.environ.get("TOP_K", "20"))
    doc, items = None, []
    for d, t, s in lines():
        if d != doc:
            if doc is not None:
                _flush_top(doc, items, k)
            doc, items = d, []
        items.append((t, float(s)))
    if doc is not None:
        _flush_top(doc, items, k)


STEPS = {"map1": map1, "sum": sum_counts, "map2": map2, "reduce2": reduce2, "map3": map3,
         "reduce3": reduce3, "map4": map4, "reduce4": reduce4}

if __name__ == "__main__":
    STEPS[sys.argv[1]]()
