"""E9: cùng truy vấn trên Cassandra (column-family) và Elasticsearch (document), cùng tập bài.

Chạy trong container cassandra-client (cùng mạng Docker với cả hai hệ):
    python3 /opt/experiments/e9_nosql/e9_queries.py [--n-key 500] [--n-range 200]

  Q1 theo khóa        : một bài theo article_id
  Q2 theo khoảng      : bài của một báo trong một ngày, sắp theo giờ đăng
  Q3 toàn văn         : bài chứa một từ (đã tách) -- Cassandra không có chỉ mục toàn văn: quét cả bảng phía client
  Q4 tổng hợp         : số bài theo báo x ngày trên toàn bộ dữ liệu
In mỗi (hệ, truy vấn) một dòng "[e9] {json}".
"""
import argparse
import http.client
import json
import random
import time
from datetime import timedelta

from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy
from cassandra.query import SimpleStatement

TERMS = ["bão", "lũ", "giá_vàng", "chứng_khoán", "bóng_đá", "tai_nạn", "xăng", "bất_động_sản", "học_sinh", "ung_thư",
         "động_đất", "cháy", "lừa_đảo", "AI", "tỷ_giá", "sea_games", "giao_thông", "mưa_lớn", "đổ_bộ", "biển_đông"]


def stats(lat):
    xs = sorted(lat)
    p = lambda q: round(xs[min(len(xs) - 1, int(round(q / 100.0 * (len(xs) - 1))))], 2) if xs else None
    return {"n": len(xs), "p50_ms": p(50), "p95_ms": p(95), "p99_ms": p(99),
            "mean_ms": round(sum(xs) / len(xs), 2) if xs else None}


class Es:
    def __init__(self, host="elasticsearch", port=9200):
        self.c = http.client.HTTPConnection(host, port, timeout=60)   # giữ kết nối (keep-alive)

    def req(self, method, path, body=None):
        data = json.dumps(body).encode() if body is not None else None
        self.c.request(method, path, body=data, headers={"Content-Type": "application/json"})
        r = self.c.getresponse()
        return r.status, json.loads(r.read() or b"{}")


def timed(fn, items):
    lat, out = [], []
    for it in items:
        t = time.perf_counter()
        out.append(fn(it))
        lat.append((time.perf_counter() - t) * 1000)
    return lat, out


def emit(system, query, lat, **extra):
    d = {"system": system, "query": query}
    d.update(stats(lat))
    d.update(extra)
    print("[e9] " + json.dumps(d, ensure_ascii=False), flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--n-key", type=int, default=500)
    ap.add_argument("--n-range", type=int, default=200)
    ap.add_argument("--seed", type=int, default=7)
    a = ap.parse_args()
    random.seed(a.seed)

    prof = ExecutionProfile(load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy("dc1")),
                            consistency_level=ConsistencyLevel.ONE, request_timeout=120)
    cl = Cluster(["cassandra1", "cassandra2", "cassandra3"], execution_profiles={EXEC_PROFILE_DEFAULT: prof})
    s = cl.connect("news")
    es = Es()

    # Mẫu khóa: lấy từ Cassandra (thứ tự token = giả ngẫu nhiên), rồi chọn ngẫu nhiên
    rows = list(s.execute(SimpleStatement("SELECT article_id, source, published_ts FROM articles_by_id LIMIT 20000",
                                          fetch_size=5000)))
    vn = lambda ts: ts + timedelta(hours=7)     # driver trả timestamp UTC (naive); ngày / index tính theo giờ VN
    keys = random.sample(rows, min(a.n_key, len(rows)))
    all_pairs = sorted({(r.source, vn(r.published_ts).date()) for r in rows})
    pairs = random.sample(all_pairs, min(a.n_range, len(all_pairs)))

    # Q1
    q1 = s.prepare("SELECT * FROM articles_by_id WHERE article_id = ?")
    lat, out = timed(lambda r: s.execute(q1, (r.article_id,)).one(), keys)
    emit("cassandra", "Q1_key", lat, found=sum(o is not None for o in out))
    lat, out = timed(lambda r: es.req("GET", "/articles-%s/_doc/%s" % (vn(r.published_ts).strftime("%Y.%m"), r.article_id)),
                     keys)
    emit("elasticsearch", "Q1_key", lat, found=sum(o[1].get("found", False) for o in out))

    # Q2
    q2 = s.prepare("SELECT published_ts, article_id, title FROM articles_by_source_day WHERE source = ? AND day = ?")
    lat, out = timed(lambda p: list(s.execute(q2, p)), pairs)
    emit("cassandra", "Q2_range", lat, rows=sum(len(o) for o in out))

    def es_q2(p):
        src, day = p
        body = {"size": 1000, "_source": ["title"], "sort": [{"published_ts": "asc"}],
                "query": {"bool": {"filter": [{"term": {"source": src}},
                                              {"range": {"published_ts": {"gte": "%sT00:00:00+07:00" % day,
                                                                           "lt": "%sT00:00:00+07:00" % (day + timedelta(days=1))}}}]}}}
        return es.req("POST", "/articles-%s/_search" % day.strftime("%Y.%m"), body)
    lat, out = timed(es_q2, pairs)
    emit("elasticsearch", "Q2_range", lat, rows=sum(len(o[1]["hits"]["hits"]) for o in out))

    # Q3
    def es_q3(term):
        body = {"size": 20, "_source": ["title"], "track_total_hits": True,
                "query": {"match": {"tokens": term.lower()}}}
        return es.req("POST", "/articles-*/_search", body)
    lat, out = timed(es_q3, TERMS)
    emit("elasticsearch", "Q3_fulltext", lat, hits={t: o[1]["hits"]["total"]["value"] for t, o in zip(TERMS, out)})
    t = time.perf_counter()
    target, n_scan, n_hit = TERMS[0].lower(), 0, 0
    for r in s.execute(SimpleStatement("SELECT article_id, tokens FROM articles_by_id", fetch_size=2000)):
        n_scan += 1
        if r.tokens and target in r.tokens.split(" "):
            n_hit += 1
    emit("cassandra", "Q3_fulltext_scan", [(time.perf_counter() - t) * 1000], term=target, scanned=n_scan, hits=n_hit,
         note="không có chỉ mục toàn văn: đọc cả bảng về client rồi lọc")

    # Q4
    t = time.perf_counter()
    res = list(s.execute(SimpleStatement("SELECT source, day, count(*) AS n FROM articles_by_source_day "
                                         "GROUP BY source, day", fetch_size=5000)))
    emit("cassandra", "Q4_agg", [(time.perf_counter() - t) * 1000], groups=len(res), total=sum(r.n for r in res))
    body = {"size": 0, "aggs": {"src": {"terms": {"field": "source", "size": 20},
                                        "aggs": {"d": {"date_histogram": {"field": "published_ts",
                                                                          "calendar_interval": "day",
                                                                          "time_zone": "+07:00",
                                                                          "min_doc_count": 1}}}}}}
    lat, out = timed(lambda _: es.req("POST", "/articles-*/_search", body), [0])
    b = out[0][1]["aggregations"]["src"]["buckets"]
    emit("elasticsearch", "Q4_agg", lat, groups=sum(len(x["d"]["buckets"]) for x in b),
         total=sum(x["doc_count"] for x in b))
    cl.shutdown()


if __name__ == "__main__":
    main()
