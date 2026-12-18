"""Hợp nhất batch view và realtime view (kiến trúc Lambda, bài giảng chương 9; đề xuất mục 7).

    query = merge(batch view, realtime view)

  * batch view    news.term_hourly    (08_export_cassandra, source = '_all'): đúng, đủ, nhưng chỉ tới batch_watermark
  * realtime view news.term_hourly_rt (speed layer, cửa sổ 1 giờ):          gần thời gian thực, TTL 3 ngày
  * batch_watermark: giờ đầu tiên batch view CHƯA phủ. Giờ < watermark lấy từ batch, giờ >= watermark lấy từ realtime.
    Mỗi lần batch chạy xong, watermark tiến lên và phần realtime tương ứng bị bỏ qua (rồi tự hết hạn nhờ TTL):
    lỗi của speed layer (bài trễ hơn watermark bị bỏ, khởi động lại...) không tồn tại lâu hơn một chu kỳ batch.

Chạy trong container cassandra-client (có sẵn driver Python của Cassandra):

    docker compose -f infra/docker-compose.yml --profile serving exec -T cassandra-client \\
        python3 /opt/serving/merge_view.py bão --from 2026-12-17 --to 2026-12-19
    # thử phần ghép trên dữ liệu phát lại E8: giả sử batch mới chạy tới 18:00 17/12
    ... merge_view.py "bắt giữ" --from 2026-12-17T12:00 --to 2026-12-18T12:00 \
        --watermark 2026-12-17T18:00 --compare --hosts cassandra1,cassandra2
"""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone

from cassandra.cluster import Cluster

VN = timezone(timedelta(hours=7))
UTC = timezone.utc


def months_between(a: datetime, b: datetime) -> list[str]:
    out, y, m = [], a.year, a.month
    while (y, m) <= (b.year, b.month):
        out.append(f"{y:04d}-{m:02d}")
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out


def utc(dt_naive: datetime) -> datetime:
    """Driver Python trả timestamp dạng naive theo UTC."""
    return dt_naive.replace(tzinfo=UTC)


def merged_series(session, term: str, start: datetime, end: datetime,
                  wm_override: datetime | None = None) -> tuple[list[dict], datetime | None]:
    row = session.execute("SELECT watermark FROM news.batch_watermark WHERE view_name = 'term_hourly'").one()
    wm = utc(row.watermark) if row and row.watermark else None
    if wm_override is not None:
        wm = wm_override
    split = min(max(wm, start), end) if wm else start
    out: dict[datetime, dict] = {}
    for month in months_between(start.astimezone(VN), (end - timedelta(seconds=1)).astimezone(VN)):
        if split > start:
            # Một partition (term, month) <= 744 giờ x 11 báo: ALLOW FILTERING trên source chỉ lọc trong partition đó.
            for r in session.execute(
                    "SELECT hour, n_articles, n_sources FROM news.term_hourly WHERE term = %s AND month = %s "
                    "AND hour >= %s AND hour < %s AND source = '_all' ALLOW FILTERING",
                    (term, month, start, split)):
                out[utc(r.hour)] = {"n_articles": r.n_articles, "n_sources": r.n_sources, "layer": "batch"}
        if split < end:
            for r in session.execute(
                    "SELECT hour, n_articles, n_sources FROM news.term_hourly_rt WHERE term = %s AND month = %s "
                    "AND hour >= %s AND hour < %s", (term, month, split, end)):
                out[utc(r.hour)] = {"n_articles": r.n_articles, "n_sources": r.n_sources, "layer": "realtime"}
    return [{"hour": h.astimezone(VN), **v} for h, v in sorted(out.items())], wm


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("term")
    ap.add_argument("--from", dest="start", required=True, help="yyyy-MM-dd[THH:mm], giờ Việt Nam")
    ap.add_argument("--to", dest="end", required=True)
    ap.add_argument("--hosts", default="cassandra1,cassandra2,cassandra3")
    ap.add_argument("--watermark", help="giả lập batch_watermark (giờ VN) để thử phần ghép; mặc định đọc từ bảng")
    ap.add_argument("--compare", action="store_true",
                    help="in thêm số bài của batch view ở các giờ lấy từ realtime (đối chiếu độ chính xác)")
    args = ap.parse_args()
    start = datetime.fromisoformat(args.start).replace(tzinfo=VN)
    end = datetime.fromisoformat(args.end).replace(tzinfo=VN)
    wm_o = datetime.fromisoformat(args.watermark).replace(tzinfo=VN) if args.watermark else None

    cluster = Cluster(args.hosts.split(","))
    session = cluster.connect()
    rows, wm = merged_series(session, args.term, start, end, wm_o)
    ref = {}
    if args.compare:
        ref = {r["hour"]: r["n_articles"] for r in merged_series(session, args.term, start, end, end)[0]}
    print(f"batch_watermark = {wm.astimezone(VN):%Y-%m-%d %H:%M} (giờ VN)" if wm else "chưa có batch_watermark")
    for r in rows:
        extra = ""
        if args.compare and r["layer"] == "realtime":
            extra = f"   batch: {ref.get(r['hour'], 0):4d} bài"
        print(f"{r['hour']:%Y-%m-%d %H:%M}  {r['n_articles']:4d} bài  {r['n_sources']:2d} báo  [{r['layer']}]{extra}")
    n_b = sum(r["layer"] == "batch" for r in rows)
    print(f"{len(rows)} giờ có bài: {n_b} từ batch view, {len(rows) - n_b} từ realtime view")
    cluster.shutdown()


if __name__ == "__main__":
    main()
