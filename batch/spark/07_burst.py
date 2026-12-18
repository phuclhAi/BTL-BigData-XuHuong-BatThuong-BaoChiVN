"""Bước 7 batch layer: phát hiện bùng phát bằng z-score (views -> views), đề xuất bản 2 mục 8.

Với mỗi từ khóa t và mỗi giờ h (giờ Việt Nam):

    x(t, h)  = số bài có t trong giờ h (term_hourly_all: tiêu đề + sapo, mỗi bài đếm một lần)
    N(h)     = tổng số bài trong giờ h (mọi báo)
    p(t, h)  = x / N                     tỷ lệ bài nói về t
    baseline = p của cùng khung giờ trong 14 ngày trước: mean_p, std_p (ngày không có t tính là p = 0)
    kỳ vọng  = N(h) * mean_p
    z        = (x - kỳ vọng) / max(N(h) * std_p, sqrt(kỳ vọng), --min-std)
    bùng phát khi z >= 3, x >= 5 bài, >= 3 báo trong giờ đó, và t là từ đặc trưng (idf >= --min-idf)

So với công thức gốc trên số bài tuyệt đối (đề xuất mục 8), có bốn điều chỉnh vì dữ liệu thật:
  * Tỷ lệ thay cho số bài: số báo được crawl tăng dần (tháng 11 có 3-5 báo, từ 01/12 đủ 8 báo), số bài tuyệt đối
    tăng theo nên từ nào cũng "bùng phát". Lần chạy đầu bằng số bài tuyệt đối ra 4.576 đợt.
  * Ngày crawler không chạy (tổng số bài < --cover-ratio x trung vị) không đưa vào baseline, kể cả như p = 0.
    Cần ít nhất --min-days ngày baseline.
  * Mẫu số có sàn Poisson sqrt(kỳ vọng) và --min-std: từ hiếm có std ~ 0, chỉ 1 bài cũng thành z rất lớn.
  * Chỉ xét từ đặc trưng (idf = ln(N / df) >= 2,5, tức có trong <= ~8% số bài, bảng term_df của bước 5): các từ
    chung như "tỉnh", "nước", "hà_nội", "việt_nam" dao động theo giờ nhưng không phải sự kiện. Đây là vai trò của
    TF-IDF trong đề xuất: chọn từ khóa đặc trưng, loại từ phổ biến.

Các giờ bùng phát liên tiếp của cùng một từ (cách nhau <= --merge-gap giờ) gộp thành một đợt. Với mỗi đợt, lấy các bài
có từ đó trong khoảng đợt, sắp theo published_ts: bài đầu là báo đưa tin đầu tiên.

Đầu ra (Parquet):
  /news/views/bursts          một dòng một đợt, phân vùng published_month
  /news/views/burst_articles  bài của từng đợt (khóa Cassandra ((term, day), published_at, article_id))
  /news/views/term_baseline   mean_p / std_p theo (term, giờ trong ngày) của 14 ngày có dữ liệu gần nhất:
                              baseline cho speed layer (đẩy sang Cassandra ở bước 8, speed layer không đọc HDFS)

    spark-submit /opt/project/batch/spark/07_burst.py [--z 3 --min-articles 5 --min-sources 3 --min-idf 2.5]
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".."))
from common.hdfs import Hdfs  # noqa: E402

VN = timezone(timedelta(hours=7))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--hdfs", default="hdfs://namenode:8020")
    ap.add_argument("--views", default="/news/views")
    ap.add_argument("--tokens", default="/news/features/tokens")
    ap.add_argument("--clean", default="/news/clean/articles")
    ap.add_argument("--baseline-days", type=int, default=14)
    ap.add_argument("--min-days", type=int, default=7, help="số ngày baseline tối thiểu (ngày có dữ liệu)")
    ap.add_argument("--cover-ratio", type=float, default=0.3,
                    help="ngày có tổng số bài >= ratio x trung vị mới coi là có dữ liệu")
    ap.add_argument("--z", type=float, default=3.0)
    ap.add_argument("--min-articles", type=int, default=5)
    ap.add_argument("--min-sources", type=int, default=3)
    ap.add_argument("--min-std", type=float, default=1.0)
    ap.add_argument("--min-idf", type=float, default=2.5, help="chỉ xét từ đặc trưng: idf >= ngưỡng (0 = mọi từ)")
    ap.add_argument("--merge-gap", type=int, default=3, help="giờ: hai giờ bùng phát cách nhau <= gap là một đợt")
    ap.add_argument("--event-overlap", type=float, default=0.5,
                    help="hai đợt chung >= tỷ lệ này số bài (của đợt nhỏ hơn) thì cùng một sự kiện")
    ap.add_argument("--asof", help="yyyy-MM-dd: term_baseline chỉ dùng 14 ngày trước ngày này (phát lại ở E8)")
    ap.add_argument("--baseline-out", default="term_baseline", help="tên view (dưới --views) cho baseline speed layer")
    ap.add_argument("--baseline-only", action="store_true", help="chỉ tính lại term_baseline")
    ap.add_argument("--report", default="/opt/project/batch/reports/burst_latest.json")
    args = ap.parse_args()

    spark = SparkSession.builder.appName("07-burst").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    fs = Hdfs(spark, args.hdfs)
    t0 = time.perf_counter()
    B = args.baseline_days

    # --- 1. Ngày có dữ liệu -------------------------------------------------------------------------------------
    tok = spark.read.parquet(args.hdfs + args.tokens).where(F.col("published_ts").isNotNull())
    day_tot = tok.groupBy(F.col("published_date").alias("day")).agg(F.count(F.lit(1)).alias("n")).cache()
    median = day_tot.approxQuantile("n", [0.5], 0.0)[0]
    covered = day_tot.where(F.col("n") >= args.cover_ratio * median).select("day").cache()
    cov_days = sorted(r["day"] for r in covered.collect())
    first_day, last_day = cov_days[0], cov_days[-1]

    # D(d) = số ngày có dữ liệu trong [d - B, d - 1]: mẫu số của mean / std (ngày có dữ liệu mà không có từ = 0 bài)
    cal = spark.createDataFrame([(first_day + timedelta(days=i),) for i in range((last_day - first_day).days + B + 2)],
                                "day date")
    n_base = (cal.alias("c").join(covered.alias("v"),
                                  (F.col("v.day") < F.col("c.day")) & (F.col("v.day") >= F.date_sub("c.day", B)))
              .groupBy("c.day").agg(F.count(F.lit(1)).alias("D")))

    # --- 2. Tỷ lệ p = x / N; baseline qua phép "đẩy tới": mỗi dòng góp vào cùng khung giờ của 14 ngày sau -------
    hour_tot = (tok.groupBy(F.date_trunc("hour", "published_ts").alias("hour"))
                .agg(F.count(F.lit(1)).alias("N")).cache())
    th = (spark.read.parquet(f"{args.hdfs}{args.views}/term_hourly_all")
          .withColumn("day", F.to_date("hour"))
          .join(F.broadcast(covered), "day")                       # chỉ ngày có dữ liệu mới vào baseline
          .join(F.broadcast(hour_tot), "hour")
          .withColumn("p", F.col("n_articles") / F.col("N")))
    base = (th.select("term", "p", F.explode(F.sequence(F.lit(1), F.lit(B))).alias("k"), "hour")
            .select("term", "p", F.expr("timestampadd(DAY, k, hour)").alias("hour"))
            .groupBy("term", "hour")
            .agg(F.sum("p").alias("s1"), F.sum(F.col("p") ** 2).alias("s2")))

    idf = spark.read.parquet(f"{args.hdfs}{args.views}/term_df").where(F.col("idf") >= args.min_idf).select("term", "idf")
    cand = (th.where((F.col("n_articles") >= args.min_articles) & (F.col("n_sources") >= args.min_sources))
            .join(F.broadcast(idf), "term")
            .join(F.broadcast(n_base), "day")
            .where(F.col("D") >= args.min_days)
            .join(base, ["term", "hour"], "left")
            .fillna(0, ["s1", "s2"])
            .withColumn("mean_p", F.col("s1") / F.col("D"))
            .withColumn("std_p", F.sqrt(F.greatest(F.col("s2") / F.col("D") - F.col("mean_p") ** 2, F.lit(0.0))))
            .withColumn("mean", F.col("N") * F.col("mean_p"))
            .withColumn("std", F.col("N") * F.col("std_p"))
            .withColumn("zscore", (F.col("n_articles") - F.col("mean"))
                        / F.greatest("std", F.sqrt("mean"), F.lit(args.min_std))))
    hits = cand.where(F.col("zscore") >= args.z).cache()

    # --- 2b. Baseline hiện tại cho speed layer: 14 ngày có dữ liệu gần nhất, theo giờ trong ngày ---------------
    # Ngày có dữ liệu mà không có từ đó: p = 0 (đã tính trong mẫu số `days`). Giữ mọi từ kèm idf: speed layer tự
    # lọc từ chung (idf thấp); từ không có trong bảng là từ mới (tên người, địa danh mới) -> baseline 0.
    asof = datetime.strptime(args.asof, "%Y-%m-%d").date() if args.asof else last_day + timedelta(days=1)
    recent = [d for d in cov_days if d < asof][-B:]
    idf_all = spark.read.parquet(f"{args.hdfs}{args.views}/term_df").select("term", "idf")
    tb = (th.where(F.col("day").isin(recent))
          .groupBy("term", F.hour("hour").alias("hod"))
          .agg(F.sum("p").alias("s1"), F.sum(F.col("p") ** 2).alias("s2"))
          .withColumn("days", F.lit(len(recent)))
          .withColumn("mean_p", F.col("s1") / F.col("days"))
          .withColumn("std_p", F.sqrt(F.greatest(F.col("s2") / F.col("days") - F.col("mean_p") ** 2, F.lit(0.0))))
          .join(F.broadcast(idf_all), "term", "left")
          .select("term", "hod", F.round("mean_p", 6).alias("mean_p"), F.round("std_p", 6).alias("std_p"), "days",
                  F.round("idf", 3).alias("idf"))
          .withColumn("asof", F.lit(asof)))
    if args.baseline_only:
        path = f"{args.hdfs}{args.views}/{args.baseline_out}"
        tb.coalesce(1).write.mode("overwrite").parquet(path)
        print(f"[burst] baseline asof {asof} ({recent[0]}..{recent[-1]}, {len(recent)} ngày): "
              f"{spark.read.parquet(path).count()} dòng -> {path}")
        spark.stop()
        return

    # --- 3. Gộp giờ liên tiếp thành đợt --------------------------------------------------------------------------
    w = Window.partitionBy("term").orderBy("hour")
    hits_ep = (hits.withColumn("gap_h", (F.col("hour").cast("long") - F.lag("hour").over(w).cast("long")) / 3600)
               .withColumn("new_ep", F.when(F.col("gap_h").isNull() | (F.col("gap_h") > args.merge_gap), 1).otherwise(0))
               .withColumn("ep", F.sum("new_ep").over(w.rowsBetween(Window.unboundedPreceding, 0))))
    wp = Window.partitionBy("term", "ep").orderBy(F.desc("zscore"), "hour")
    episodes = (hits_ep.withColumn("r", F.row_number().over(wp))
                .groupBy("term", "ep")
                .agg(F.min("hour").alias("start_hour"), F.max("hour").alias("end_hour"),
                     F.count(F.lit(1)).alias("n_hours"),
                     F.max(F.struct("zscore", "hour", "n_articles", "n_sources", "N", "mean", "std")).alias("peak"))
                .select("term", "start_hour", "end_hour", "n_hours",
                        F.col("peak.hour").alias("peak_hour"), F.col("peak.n_articles").alias("n_articles"),
                        F.col("peak.n_sources").alias("n_sources"), F.col("peak.N").alias("hour_total"),
                        F.round("peak.mean", 3).alias("baseline"),
                        F.round("peak.std", 3).alias("baseline_std"), F.round("peak.zscore", 2).alias("zscore"))
                .cache())

    # --- 4. Bài của từng đợt; báo đầu tiên ----------------------------------------------------------------------
    clean = spark.read.parquet(args.hdfs + args.clean).select("article_id", "title", "url")
    ep_days = [r["d"] for r in episodes.select(F.to_date("start_hour").alias("d")).distinct().collect()]
    lo = min(ep_days) - timedelta(days=1) if ep_days else first_day
    arts = (tok.where(F.col("published_date") >= F.lit(lo))
            .select("article_id", "source", "published_ts", "published_month",
                    F.explode(F.array_distinct("tokens_ts")).alias("term"))
            .join(F.broadcast(episodes.select("term", "start_hour", "end_hour")), "term")
            .where((F.col("published_ts") >= F.col("start_hour"))
                   & (F.col("published_ts") < F.col("end_hour") + F.expr("INTERVAL 1 HOUR")))
            .join(clean, "article_id")
            .select("term", F.to_date("start_hour").alias("day"), "start_hour",
                    F.col("published_ts").alias("published_at"), "article_id", "source", "title", "url",
                    F.date_format("start_hour", "yyyy-MM").alias("published_month"))
            .cache())
    wf = Window.partitionBy("term", "start_hour").orderBy("published_at", "article_id")
    firsts = (arts.withColumn("r", F.row_number().over(wf)).where("r = 1")
              .select("term", "start_hour", F.col("source").alias("first_source"),
                      F.col("published_at").alias("first_published_at"), F.col("title").alias("first_title")))
    n_arts = arts.groupBy("term", "start_hour").agg(F.count(F.lit(1)).alias("n_articles_total"),
                                                     F.countDistinct("source").alias("n_sources_total"))
    bursts = (episodes.join(firsts, ["term", "start_hour"], "left").join(n_arts, ["term", "start_hour"], "left")
              .withColumn("day", F.to_date("start_hour"))
              .withColumn("detected_at", F.col("start_hour") + F.expr("INTERVAL 1 HOUR"))  # hết giờ đầu tiên
              .withColumn("published_month", F.date_format("start_hour", "yyyy-MM")))

    # --- 4b. Gộp đợt thành sự kiện: một sự kiện làm nhiều từ cùng bùng phát ("bắt", "khởi_tố", tên người...).
    # Hai đợt chung >= --event-overlap số bài của đợt nhỏ hơn thì cùng sự kiện (thành phần liên thông, union-find
    # trên driver: số đợt chỉ vài trăm). event_id = đợt có z cao nhất trong sự kiện.
    a = arts.select("article_id", F.concat_ws("|", "term", F.col("start_hour").cast("string")).alias("k"))
    sizes = {r["k"]: r["n"] for r in a.groupBy("k").agg(F.count(F.lit(1)).alias("n")).collect()}
    pairs = (a.alias("x").join(a.alias("y"), "article_id").where(F.col("x.k") < F.col("y.k"))
             .groupBy("x.k", "y.k").agg(F.count(F.lit(1)).alias("shared")).collect())
    parent = {k: k for k in sizes}

    def find(k):
        while parent[k] != k:
            parent[k] = parent[parent[k]]
            k = parent[k]
        return k

    for k1, k2, shared in pairs:
        if shared >= args.event_overlap * min(sizes[k1], sizes[k2]):
            parent[find(k1)] = find(k2)
    zs = {r["k"]: r["zscore"] for r in bursts.select(
        F.concat_ws("|", "term", F.col("start_hour").cast("string")).alias("k"), "zscore").collect()}
    groups: dict[str, list[str]] = {}
    for k in sizes:
        groups.setdefault(find(k), []).append(k)
    ev_rows = []
    for members in groups.values():
        members.sort(key=lambda k: -zs.get(k, 0))
        label = ", ".join(list(dict.fromkeys(m.split("|")[0] for m in members))[:4])
        ev_rows += [(m, members[0], label, len(members)) for m in members]
    ev = spark.createDataFrame(ev_rows, "k string, event_id string, event_terms string, event_size int")
    bursts = (bursts.withColumn("k", F.concat_ws("|", "term", F.col("start_hour").cast("string")))
              .join(F.broadcast(ev), "k", "left").drop("k"))

    out = {}
    for name, df, part in [("bursts", bursts, "published_month"), ("burst_articles", arts.drop("start_hour"),
                                                                   "published_month"),
                           (args.baseline_out, tb, None)]:
        path = f"{args.hdfs}{args.views}/{name}"
        wr = df.coalesce(1).write.mode("overwrite")
        (wr.partitionBy(part) if part else wr).parquet(path)
        out[name] = {"rows": spark.read.parquet(path).count(),
                     "mb": round(sum(s for _, s in fs.glob(f"{path}/*/*.parquet") + fs.glob(f"{path}/*.parquet"))
                                 / 2**20, 3)}

    b = spark.read.parquet(f"{args.hdfs}{args.views}/bursts")
    top = (b.orderBy(F.desc("zscore")).limit(30)
           .select("term", F.date_format("start_hour", "yyyy-MM-dd HH:mm").alias("start"), "n_hours", "n_articles",
                   "n_sources", "baseline", "zscore", "first_source", "first_title").collect())
    per_day = {str(r["day"]): [r["n"], r["e"]] for r in b.groupBy("day").agg(
        F.count(F.lit(1)).alias("n"), F.countDistinct("event_id").alias("e")).orderBy("day").collect()}
    ba = spark.read.parquet(f"{args.hdfs}{args.views}/burst_articles")
    ev_arts = (b.select("term", "day", "event_id").join(ba, ["term", "day"])
               .groupBy("event_id").agg(F.countDistinct("article_id").alias("ev_articles"),
                                        F.countDistinct("source").alias("ev_sources")))
    top_ev = b.where(
        F.concat_ws("|", "term", F.col("start_hour").cast("string")) == F.col("event_id"))
    top_ev = (top_ev.join(ev_arts, "event_id").orderBy(F.desc("zscore")).limit(40)
              .select(F.date_format("start_hour", "yyyy-MM-dd HH:mm").alias("start"), "event_terms", "event_size",
                      "ev_articles", "ev_sources", "zscore", "first_source", "first_title").collect())
    report = {
        "generated_at": datetime.now(VN).isoformat(timespec="seconds"),
        "params": {k: getattr(args, k) for k in ("baseline_days", "min_days", "cover_ratio", "z", "min_articles",
                                                  "min_sources", "min_std", "min_idf", "merge_gap", "event_overlap")},
        "days_total": day_tot.count(), "days_covered": len(cov_days), "median_articles_per_day": median,
        "days_not_covered": sorted(str(r["day"]) for r in day_tot.where(F.col("n") < args.cover_ratio * median)
                                   .select("day").collect()),
        "candidate_hours": cand.count(), "burst_hours": hits.count(), "bursts": out["bursts"]["rows"],
        "events": b.select("event_id").distinct().count(),
        "outputs": out, "seconds": round(time.perf_counter() - t0, 1),
        "baseline_asof": str(asof), "baseline_days": [str(recent[0]), str(recent[-1]), len(recent)],
        "bursts_events_per_day": per_day,
        "top_events": [r.asDict() for r in top_ev],
        "top_bursts": [{k: (str(v) if isinstance(v, datetime) else v) for k, v in r.asDict().items()} for r in top],
    }
    os.makedirs(os.path.dirname(args.report), exist_ok=True)
    with open(args.report, "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2, default=str)
    print("[burst] " + json.dumps({k: v for k, v in report.items() if k not in ("top_bursts", "top_events", "bursts_events_per_day")},
                                  ensure_ascii=False, default=str))
    spark.stop()


if __name__ == "__main__":
    main()
