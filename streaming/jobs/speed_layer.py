"""Speed layer: Spark Structured Streaming, đề xuất bản 2 mục 7.2.

    Kafka raw_articles ──► parse JSON (bỏ HTML) ──► watermark trên published_at ──► khử trùng article_id
        ──► tách từ tiêu đề + sapo (cùng hàm với batch, common/tokenize_vi) ──► cửa sổ trượt 1 giờ, bước 15 phút:
            số bài, các báo theo từ khóa (+ từ giả "_total" = tổng số bài của cửa sổ)
        ──► foreachBatch (output mode update):
              z-score so với baseline (bảng Cassandra term_baseline, nạp vào bộ nhớ driver, không đọc HDFS)
              Cassandra term_hourly_rt  (realtime view, cửa sổ bắt đầu ở phút 00 = đúng một giờ, TTL 3 ngày)
              Cassandra trending_rt     (từ đang tăng, z >= 1)
              Cassandra bursts + Kafka alerts   (bùng phát: z >= 3, >= 5 bài, >= 3 báo, từ đặc trưng)

Z-score giống batch (07_burst): z = (x - N*mean_p) / max(N*std_p, sqrt(N*mean_p), 1), N = tổng số bài của cửa sổ,
mean_p / std_p = tỷ lệ bài có từ đó cùng giờ trong ngày của 14 ngày trước. Mỗi từ cảnh báo tối đa một lần trong
--cooldown giờ (thời gian sự kiện).

Đo cho E8 (ghi --metrics, JSON lines):
  * mỗi micro-batch: số bản ghi vào, số dòng bị loại vì trễ hơn watermark, số dòng state, bộ nhớ state, thời gian xử lý;
  * độ trễ đường ống = lúc ghi xong - thời điểm bản ghi mới nhất của dòng đó vào Kafka (giây, đồng hồ thật);
  * với mỗi cảnh báo: độ trễ thu thập (crawled_at - published_at của bài mới nhất, phút) + độ trễ đường ống x --speed
    (khi phát lại nhanh N lần, một giây thật = N giây giả lập).

    spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 \\
        /opt/project/streaming/jobs/speed_layer.py [--topic raw_articles] [--watermark "2 hours"] [--trigger "30 seconds"]
"""
from __future__ import annotations

import argparse
import json
import math
import os
import sys
import threading
import time
from datetime import datetime, timedelta, timezone

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import pandas_udf
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.types import ArrayType, StringType, StructField, StructType

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".."))

VN = timezone(timedelta(hours=7))
TOTAL = "_total"
PACKAGES = ("org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6,"
            "com.datastax.spark:spark-cassandra-connector_2.12:3.5.1")

RAW = StructType([StructField(c, StringType()) for c in
                  ("article_id", "source", "title", "sapo", "published_at", "crawled_at", "crawl_kind")])


@pandas_udf(ArrayType(StringType()))
def tokenize_udf(text: pd.Series) -> pd.Series:
    from common.tokenize_vi import tokenize
    return text.map(lambda t: sorted(set(tokenize(t))) + [TOTAL])


def pct(xs: list[float], p: float):
    if not xs:
        return None
    xs = sorted(xs)
    return round(xs[min(len(xs) - 1, int(p * len(xs)))], 2)


class Metrics:
    """Ghi JSON lines; dùng chung cho listener (thread của Py4J) và foreachBatch."""

    def __init__(self, path: str | None, label: str):
        self.path, self.label, self.lock = path, label, threading.Lock()
        self.last_progress: dict = {}
        self.last_input_wall = 0.0          # lần cuối một micro-batch có bản ghi vào (để dừng khi hết phát lại)
        if path:
            os.makedirs(os.path.dirname(path), exist_ok=True)

    def write(self, kind: str, **kw) -> None:
        if not self.path:
            return
        rec = {"kind": kind, "label": self.label, "wall": round(time.time(), 3), **kw}
        with self.lock, open(self.path, "a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False, default=str) + "\n")


class ProgressListener(StreamingQueryListener):
    def __init__(self, metrics: Metrics):
        self.m = metrics

    def onQueryStarted(self, event):
        self.m.write("started", id=str(event.id))

    def onQueryProgress(self, event):
        p = json.loads(event.progress.json)
        ops = p.get("stateOperators") or []
        rec = {
            "batch": p["batchId"], "input_rows": p.get("numInputRows"),
            "input_rps": round(p.get("inputRowsPerSecond") or 0, 1),
            "processed_rps": round(p.get("processedRowsPerSecond") or 0, 1),
            "trigger_ms": p.get("durationMs", {}).get("triggerExecution"),
            "batch_ms": p.get("durationMs", {}).get("addBatch"),
            "watermark": p.get("eventTime", {}).get("watermark"),
            "max_event_time": p.get("eventTime", {}).get("max"),
            "dropped_by_watermark": [o.get("numRowsDroppedByWatermark", 0) for o in ops],
            "state_rows": [o.get("numRowsTotal", 0) for o in ops],
            "state_mb": round(sum(o.get("memoryUsedBytes", 0) for o in ops) / 2**20, 2),
        }
        self.m.last_progress = rec
        if rec["input_rows"]:
            self.m.last_input_wall = time.time()
        self.m.write("progress", **rec)

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        self.m.write("terminated", exception=event.exception)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default="kafka:19092")
    ap.add_argument("--topic", default="raw_articles")
    ap.add_argument("--starting-offsets", default="latest")
    ap.add_argument("--max-offsets", type=int, default=5000, help="maxOffsetsPerTrigger")
    ap.add_argument("--watermark", default="2 hours")
    ap.add_argument("--window", default="1 hour")
    ap.add_argument("--slide", default="15 minutes")
    ap.add_argument("--trigger", default="30 seconds")
    ap.add_argument("--checkpoint", default="hdfs://namenode:8020/news/checkpoints/speed_layer")
    ap.add_argument("--cassandra", default="cassandra1,cassandra2,cassandra3")
    ap.add_argument("--keyspace", default="news")
    ap.add_argument("--baseline-table", default="term_baseline")
    ap.add_argument("--baseline-refresh-min", type=float, default=60)
    ap.add_argument("--alerts-topic", default="alerts")
    ap.add_argument("--z", type=float, default=3.0)
    ap.add_argument("--min-articles", type=int, default=5)
    ap.add_argument("--min-sources", type=int, default=3)
    ap.add_argument("--min-idf", type=float, default=2.5)
    ap.add_argument("--min-std", type=float, default=1.0)
    ap.add_argument("--trending-z", type=float, default=1.0)
    ap.add_argument("--cooldown", type=float, default=3.0, help="giờ (thời gian sự kiện) giữa hai cảnh báo một từ")
    ap.add_argument("--no-sink", action="store_true", help="không ghi Cassandra / Kafka (chỉ đo)")
    ap.add_argument("--speed", type=float, default=1.0, help="hệ số phát lại, để quy đổi độ trễ sang thời gian giả lập")
    ap.add_argument("--metrics", help="file JSON lines ghi số đo (E8)")
    ap.add_argument("--label", default="live")
    ap.add_argument("--layer", default="speed", help="giá trị cột layer của news.bursts (E8 phát lại: 'replay')")
    ap.add_argument("--run-seconds", type=float, default=0, help="dừng sau N giây (0 = chạy mãi)")
    ap.add_argument("--idle-stop", type=int, default=0,
                    help="dừng khi đã có dữ liệu và N chu kỳ trigger liên tiếp không có bản ghi mới (cuối phát lại). "
                         "Đo theo thời gian: luồng rảnh thì Spark không phát sự kiện tiến độ")
    ap.add_argument("--stop-file", help="với --idle-stop: chỉ dừng khi file này đã tồn tại (bộ phát lại tạo khi xong)")
    args = ap.parse_args()

    spark = (SparkSession.builder.appName(f"speed-layer-{args.label}")
             .config("spark.sql.shuffle.partitions", "4")            # state store: 4 partition, không phải 200
             .config("spark.cassandra.connection.host", args.cassandra)
             .config("spark.cassandra.output.consistency.level", "ONE")   # speed layer luôn ghi được (đề xuất 6.3)
             .config("spark.cassandra.input.consistency.level", "ONE")
             .config("spark.sql.execution.arrow.pyspark.enabled", "true")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    metrics = Metrics(args.metrics, args.label)
    spark.streams.addListener(ProgressListener(metrics))
    metrics.write("config", **{k: v for k, v in vars(args).items()})

    # ---------------- baseline (driver) ----------------
    base = {"t": 0.0, "map": {}, "idf": {}}

    def load_baseline() -> None:
        t = time.perf_counter()
        pdf = (spark.read.format("org.apache.spark.sql.cassandra")
               .options(keyspace=args.keyspace, table=args.baseline_table).load()
               .select("term", "hod", "mean_p", "std_p", "idf").toPandas())
        base["map"] = {(r.term, int(r.hod)): (r.mean_p or 0.0, r.std_p or 0.0) for r in pdf.itertuples()}
        base["idf"] = {r.term: r.idf for r in pdf.itertuples() if r.idf is not None and not math.isnan(r.idf)}
        base["t"] = time.time()
        metrics.write("baseline", rows=len(pdf), terms=len(base["idf"]), seconds=round(time.perf_counter() - t, 2))
        print(f"[speed] baseline {len(pdf)} dòng, {len(base['idf'])} từ", flush=True)

    if not args.no_sink:
        load_baseline()

    # ---------------- luồng ----------------
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", args.bootstrap)
           .option("subscribe", args.topic)
           .option("startingOffsets", args.starting_offsets)
           .option("maxOffsetsPerTrigger", args.max_offsets)
           .option("failOnDataLoss", "false")
           .load())
    arts = (raw.select(F.from_json(F.col("value").cast("string"), RAW).alias("r"), F.col("timestamp").alias("kafka_ts"))
            .select("r.*", "kafka_ts")
            .withColumn("event_time", F.to_timestamp("published_at"))
            .withColumn("crawled_ts", F.to_timestamp("crawled_at"))
            .where(F.col("event_time").isNotNull() & F.col("article_id").isNotNull())
            .withWatermark("event_time", args.watermark)
            .dropDuplicatesWithinWatermark(["article_id"]))            # bản sửa của cùng bài chỉ đếm một lần
    terms = (arts.withColumn("terms", tokenize_udf(F.concat_ws(". ", F.coalesce("title", F.lit("")),
                                                               F.coalesce("sapo", F.lit("")))))
             .select("source", "event_time", "crawled_ts", "kafka_ts", F.explode("terms").alias("term")))
    counts = (terms.groupBy(F.window("event_time", args.window, args.slide).alias("w"), "term")
              .agg(F.count(F.lit(1)).alias("n"), F.collect_set("source").alias("srcs"),
                   F.min_by("source", "event_time").alias("first_src"),
                   F.max("event_time").alias("last_pub"), F.max("crawled_ts").alias("last_crawl"),
                   F.max("kafka_ts").alias("last_ingest")))

    alerted: dict[str, float] = {}       # term -> đầu cửa sổ (epoch) của cảnh báo gần nhất

    def process(df, batch_id: int) -> None:
        t0 = time.time()
        if not args.no_sink and time.time() - base["t"] > args.baseline_refresh_min * 60:
            load_baseline()
        pdf = (df.select(F.col("w.start").cast("long").alias("ws"), F.col("w.end").cast("long").alias("we"), "term",
                         "n", F.size("srcs").alias("ns"), "first_src",
                         F.col("last_pub").cast("double").alias("last_pub"),
                         F.col("last_crawl").cast("double").alias("last_crawl"),
                         F.col("last_ingest").cast("double").alias("last_ingest"))
               .toPandas())
        if pdf.empty:
            metrics.write("batch", batch=batch_id, rows=0)
            return
        tot = pdf[pdf.term == TOTAL].set_index("ws")["n"].to_dict()
        pdf["N"] = pdf.ws.map(tot).fillna(0).astype(int)
        pdf["hod"] = pdf.ws.map(lambda s: datetime.fromtimestamp(s, VN).hour)
        mp, sp, idf = [], [], []
        for t, h in zip(pdf.term, pdf.hod):
            m, s = base["map"].get((t, h), (0.0, 0.0))
            mp.append(m), sp.append(s), idf.append(base["idf"].get(t))
        pdf["mean_p"], pdf["std_p"], pdf["idf"] = mp, sp, idf
        pdf["expected"] = pdf.N * pdf.mean_p
        den = pd.concat([pdf.N * pdf.std_p, pdf.expected.pow(0.5), pd.Series(args.min_std, index=pdf.index)],
                        axis=1).max(axis=1)
        pdf["z"] = (pdf.n - pdf.expected) / den
        eligible = (pdf.term != TOTAL) & (pdf.idf.isna() | (pdf.idf >= args.min_idf))

        cand = pdf[eligible & (pdf.z >= args.z) & (pdf.n >= args.min_articles) & (pdf.ns >= args.min_sources)]
        alerts = []
        for r in cand.sort_values("z", ascending=False).itertuples():
            last = alerted.get(r.term)
            if last is not None and abs(r.ws - last) < args.cooldown * 3600:
                continue
            alerted[r.term] = r.ws
            alerts.append(r)

        now = time.time()
        pipe = (now - pdf.last_ingest).tolist()
        if not args.no_sink:
            write_views(spark, args, pdf, eligible, alerts, now)
        done = time.time()
        pipe_done = [done - x for x in pdf.last_ingest]
        alert_recs = []
        for r in alerts:
            p_wall = done - r.last_ingest
            crawl_min = (r.last_crawl - r.last_pub) / 60 if r.last_crawl and r.last_crawl == r.last_crawl else None
            alert_recs.append({
                "term": r.term, "window_start": datetime.fromtimestamp(r.ws, VN).isoformat(),
                "n": int(r.n), "sources": int(r.ns), "N": int(r.N), "expected": round(r.expected, 2),
                "z": round(r.z, 2), "last_pub": datetime.fromtimestamp(r.last_pub, VN).isoformat(),
                "pipeline_s": round(p_wall, 2),
                "crawl_delay_min": round(crawl_min, 1) if crawl_min is not None else None,
                "delay_sim_min": round((crawl_min or 0) + p_wall * args.speed / 60, 1)})
        metrics.write("batch", batch=batch_id, rows=len(pdf), windows=int(pdf.ws.nunique()),
                      alerts=len(alerts), pipeline_p50_s=pct(pipe_done, 0.5), pipeline_p95_s=pct(pipe_done, 0.95),
                      pipeline_max_s=pct(pipe_done, 1.0), before_write_p50_s=pct(pipe, 0.5),
                      process_s=round(done - t0, 2))
        for a in alert_recs:
            metrics.write("alert", batch=batch_id, **a)
            print(f"[speed] ALERT {a['term']} z={a['z']} n={a['n']} báo={a['sources']} "
                  f"cửa sổ {a['window_start'][:16]}", flush=True)

    q = (counts.writeStream.outputMode("update").foreachBatch(process)
         .option("checkpointLocation", args.checkpoint)
         .trigger(processingTime=args.trigger).start())
    print(f"[speed] đang chạy: topic {args.topic}, watermark {args.watermark}, trigger {args.trigger}", flush=True)

    t_start = time.time()
    num, unit = args.trigger.split()[:2]
    trigger_s = float(num) * (60 if unit.startswith("minute") else 1)
    while q.isActive:
        q.awaitTermination(5)
        if args.run_seconds and time.time() - t_start > args.run_seconds:
            break
        quiet = time.time() - metrics.last_input_wall
        if (args.idle_stop and metrics.last_input_wall and quiet > args.idle_stop * trigger_s + 10
                and (not args.stop_file or os.path.exists(args.stop_file))):
            break
    q.stop()
    metrics.write("stopped", seconds=round(time.time() - t_start, 1))
    spark.stop()


def write_views(spark, args, pdf: pd.DataFrame, eligible, alerts, now: float) -> None:
    """Ghi realtime view + cảnh báo. Thời gian truyền dạng epoch, Spark đổi sang timestamp (không lệch múi giờ)."""
    cass = "org.apache.spark.sql.cassandra"

    def save(df, table):
        df.write.format(cass).mode("append").options(keyspace=args.keyspace, table=table).save()

    ts = lambda c: F.col(c).cast("timestamp")  # noqa: E731
    hourly = pdf[(pdf.ws % 3600 == 0)]
    if not hourly.empty:
        h = spark.createDataFrame(hourly[["term", "ws", "n", "ns"]].assign(now=now))
        save(h.select("term", F.date_format(ts("ws"), "yyyy-MM").alias("month"), ts("ws").alias("hour"),
                      F.col("n").cast("int").alias("n_articles"), F.col("ns").cast("int").alias("n_sources"),
                      ts("now").alias("updated_at")), "term_hourly_rt")
    tr = pdf[eligible & (pdf.z >= args.trending_z) & (pdf.n >= 2)]
    if not tr.empty:
        t = spark.createDataFrame(tr[["term", "ws", "n", "ns", "N", "expected", "z"]]
                                  .rename(columns={"N": "wtot"}).assign(now=now))     # Spark: n và N trùng tên
        save(t.select(F.to_date(ts("ws")).alias("day"), ts("ws").alias("window_start"), "term",
                      F.col("n").cast("int").alias("n_articles"), F.col("ns").cast("int").alias("n_sources"),
                      F.col("wtot").cast("int").alias("window_total"), F.round("expected", 3).alias("baseline"),
                      F.round("z", 2).alias("zscore"), ts("now").alias("updated_at")), "trending_rt")
    if alerts:
        a = spark.createDataFrame(pd.DataFrame([{
            "term": r.term, "ws": r.ws, "n": int(r.n), "ns": int(r.ns), "wtot": int(r.N), "expected": float(r.expected),
            "z": float(r.z), "first_src": r.first_src, "now": now} for r in alerts]))
        rows = a.select(F.to_date(ts("now")).alias("day"), ts("now").alias("detected_at"), "term",
                        F.lit(args.layer).alias("layer"), ts("ws").alias("hour"),
                        F.col("n").cast("int").alias("n_articles"), F.col("ns").cast("int").alias("n_sources"),
                        F.col("wtot").cast("int").alias("hour_total"), F.round("expected", 3).alias("baseline"),
                        F.round("z", 2).alias("zscore"), F.col("first_src").alias("first_source"))
        save(rows, "bursts")
        (rows.select(F.col("term").alias("key"), F.to_json(F.struct(*rows.columns)).alias("value"))
         .write.format("kafka").option("kafka.bootstrap.servers", args.bootstrap)
         .option("topic", args.alerts_topic).save())


if __name__ == "__main__":
    main()
