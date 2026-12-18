"""E5 client: ghi / đọc tuần tự N khóa ở từng mức nhất quán, đo độ trễ và lỗi.

Chạy trong container cassandra-client (Python 3 + cassandra-driver đi kèm cqlsh):
    python3 /opt/experiments/e5_cassandra_cap/e5_client.py --phase all_up --cl ONE QUORUM ALL --n 1000
In mỗi (mức nhất quán, thao tác) một dòng "[e5] {json}".
"""
import argparse
import json
import time

from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy, RetryPolicy

CL = {"ONE": ConsistencyLevel.ONE, "QUORUM": ConsistencyLevel.QUORUM, "ALL": ConsistencyLevel.ALL}


class NoRetry(RetryPolicy):
    """Không thử lại: muốn thấy đúng lỗi mà mức nhất quán gây ra (Unavailable / Timeout)."""

    def on_read_timeout(self, *a, **k):
        return self.RETHROW, None

    def on_write_timeout(self, *a, **k):
        return self.RETHROW, None

    def on_unavailable(self, *a, **k):
        return self.RETHROW, None

    def on_request_error(self, *a, **k):
        return self.RETHROW, None


def pct(xs, p):
    if not xs:
        return None
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, int(round(p / 100.0 * (len(xs) - 1))))], 2)


def run(session, stmt, args_fn, n, cl):
    stmt.consistency_level = CL[cl]
    lat, errors, found = [], {}, 0
    t0 = time.perf_counter()
    for i in range(n):
        t = time.perf_counter()
        try:
            rs = session.execute(stmt, args_fn(i), timeout=5)
            lat.append((time.perf_counter() - t) * 1000)
            found += 1 if rs.one() is not None else 0
        except Exception as e:  # noqa: BLE001
            name = type(e).__name__
            errors[name] = errors.get(name, 0) + 1
    wall = time.perf_counter() - t0
    return {"ok": len(lat), "found": found, "errors": errors, "ops_per_s": round(len(lat) / wall, 1) if wall else None,
            "p50_ms": pct(lat, 50), "p95_ms": pct(lat, 95), "p99_ms": pct(lat, 99),
            "mean_ms": round(sum(lat) / len(lat), 2) if lat else None}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--hosts", default="cassandra1,cassandra2,cassandra3")
    ap.add_argument("--phase", required=True)
    ap.add_argument("--cl", nargs="+", default=["ONE", "QUORUM", "ALL"])
    ap.add_argument("--n", type=int, default=1000)
    ap.add_argument("--offset", type=int, default=0, help="khóa bắt đầu (mỗi pha ghi dải khóa riêng)")
    ap.add_argument("--ops", nargs="+", default=["write", "read"])
    a = ap.parse_args()

    profile = ExecutionProfile(load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy("dc1")),
                               retry_policy=NoRetry(), request_timeout=5)
    cluster = Cluster(a.hosts.split(","), execution_profiles={EXEC_PROFILE_DEFAULT: profile},
                      connect_timeout=5, control_connection_timeout=5)
    s = cluster.connect()
    s.execute("CREATE TABLE IF NOT EXISTS news.e5_kv (k int PRIMARY KEY, v text, phase text, cl text)")
    ins = s.prepare("INSERT INTO news.e5_kv (k, v, phase, cl) VALUES (?, ?, ?, ?)")
    sel = s.prepare("SELECT v FROM news.e5_kv WHERE k = ?")
    up = [h.address for h in cluster.metadata.all_hosts() if h.is_up]
    for j, cl in enumerate(a.cl):
        base = a.offset + j * a.n
        for op in a.ops:
            if op == "write":
                r = run(s, ins, lambda i: (base + i, "v%d" % (base + i), a.phase, cl), a.n, cl)
            else:
                r = run(s, sel, lambda i: (base + i,), a.n, cl)
            r.update({"phase": a.phase, "cl": cl, "op": op, "n": a.n, "key_from": base, "hosts_up_seen": len(up)})
            print("[e5] " + json.dumps(r), flush=True)
    cluster.shutdown()


if __name__ == "__main__":
    main()
