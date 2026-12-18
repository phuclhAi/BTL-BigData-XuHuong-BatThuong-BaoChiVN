"""Tổng hợp E8 từ runs/<label>.jsonl và so cảnh báo của speed layer với bùng phát của batch layer.

Chạy trong container cassandra-client (đọc news.bursts layer = 'batch'):

    docker compose -f infra/docker-compose.yml --profile serving exec -T cassandra-client \\
        python3 /opt/experiments/e8_speed_layer/summarize_e8.py

Chỉ số mỗi cấu hình:
  * late_pct: % bài (bản ghi Kafka) bị loại vì trễ hơn watermark (numRowsDroppedByWatermark của bước khử trùng);
  * state: số dòng state lớn nhất của phép đếm theo cửa sổ, MB bộ nhớ state;
  * trigger_ms: thời gian một micro-batch; pipeline_s: bản ghi vào Kafka -> số đếm ghi xong vào Cassandra (giây thật);
  * delay_min: với mỗi đợt của batch layer mà speed layer bắt được, từ giờ bắt đầu đợt tới cảnh báo sớm nhất, theo
    thời gian giả lập (phát lại nhanh 100 lần: độ trễ đường ống bị nhân 100, một trigger 30 giây = 50 phút giả lập);
    delay_live_min: cùng phép đo, độ trễ đường ống tính theo giây thật (ước lượng khi chạy trực tiếp, x1);
  * recall: % đợt bùng phát của batch layer (cùng khoảng 24 giờ) mà speed layer cũng cảnh báo (cùng từ, cửa sổ
    chạm khoảng [giờ đầu - 1 giờ, giờ cuối + 1 giờ]); event_recall: tính theo sự kiện (event_id);
    agree: % cảnh báo của speed layer trùng một đợt của batch layer.
"""
from __future__ import annotations

import csv
import glob
import json
import os
from datetime import datetime, timedelta, timezone

from cassandra.cluster import Cluster

HERE = os.path.dirname(os.path.abspath(__file__))
VN = timezone(timedelta(hours=7))
START = datetime(2026, 12, 17, 12, tzinfo=VN)
END = datetime(2026, 12, 18, 12, tzinfo=VN)
ORDER = ["wm30m_t30", "wm2h_t30", "wm6h_t30", "wm2h_t10", "wm2h_t120", "wm2h_t30_z4"]


def pct(xs, p):
    xs = sorted(x for x in xs if x is not None)
    return round(xs[min(len(xs) - 1, int(p * len(xs)))], 2) if xs else None


def batch_bursts():
    s = Cluster(["cassandra1", "cassandra2", "cassandra3"]).connect()
    out = []
    for day in ("2026-12-17", "2026-12-18"):
        for r in s.execute("SELECT term, layer, hour, n_hours, event_id FROM news.bursts WHERE day = %s", (day,)):
            if r.layer != "batch":
                continue
            h = r.hour.replace(tzinfo=timezone.utc)
            if START <= h < END:
                out.append({"term": r.term, "start": h, "end": h + timedelta(hours=(r.n_hours or 1)),
                            "event": r.event_id})
    return out


def sweep(files: dict, bb: list, label: str = "wm2h_t30") -> None:
    """Thử ngưỡng cảnh báo chặt hơn trên cùng các cảnh báo của một lần chạy (lọc lại, không chạy lại luồng)."""
    if label not in files:
        return
    alerts = [json.loads(l) for l in open(files[label], encoding="utf-8") if '"kind": "alert"' in l]
    events = {b["event"] for b in bb}
    rows = []
    for z in (3, 4, 5, 6):
        for n_min in (5, 6, 8):
            sel = [a for a in alerts if a["z"] >= z and a["n"] >= n_min]
            hit_b, hit_e, agree = set(), set(), 0
            for a in sel:
                ws = datetime.fromisoformat(a["window_start"])
                hit = [i for i, b in enumerate(bb) if a["term"] == b["term"]
                       and b["start"] - timedelta(hours=1) <= ws < b["end"] + timedelta(hours=1)]
                hit_b.update(hit), hit_e.update(bb[i]["event"] for i in hit)
                agree += bool(hit)
            rows.append({"run": label, "z_min": z, "articles_min": n_min, "alerts": len(sel),
                         "recall_pct": round(100 * len(hit_b) / len(bb), 1) if bb else None,
                         "event_recall_pct": round(100 * len(hit_e) / len(events), 1) if events else None,
                         "agree_pct": round(100 * agree / len(sel), 1) if sel else None})
    out = os.path.join(HERE, "..", "results", "e8_thresholds.csv")
    with open(out, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader(), w.writerows(rows)
    for r in rows:
        print("ngưỡng", json.dumps(r, ensure_ascii=False))


def main() -> None:
    bb = batch_bursts()
    events = {b["event"] for b in bb}
    rows = []
    files = {os.path.basename(f)[:-6]: f for f in glob.glob(os.path.join(HERE, "runs", "*.jsonl"))}
    for label in [x for x in ORDER if x in files] + sorted(set(files) - set(ORDER)):
        recs = [json.loads(l) for l in open(files[label], encoding="utf-8") if l.strip()]
        cfg = next((r for r in recs if r["kind"] == "config"), {})
        prog = [r for r in recs if r["kind"] == "progress"]
        bat = [r for r in recs if r["kind"] == "batch" and r.get("rows")]
        alerts = [r for r in recs if r["kind"] == "alert"]
        inp = sum(p["input_rows"] or 0 for p in prog)
        # stateOperators: [0] = đếm theo cửa sổ, [1] = khử trùng article_id (nhận bản ghi Kafka trước khi tách từ)
        drop_dedup = sum((p["dropped_by_watermark"] + [0, 0])[1] for p in prog)
        drop_agg = sum((p["dropped_by_watermark"] + [0, 0])[0] for p in prog)
        busy = [p for p in prog if p["input_rows"]]
        # Khoảng lặng dài nhất giữa hai số đo trong lúc còn dữ liệu vào: > 2 phút nghĩa là máy bị ngủ / treo giữa chừng
        walls = [r["wall"] for r in recs if busy and busy[0]["wall"] <= r["wall"] <= busy[-1]["wall"]]
        max_gap = max((b - a for a, b in zip(walls, walls[1:])), default=0)

        # Lúc cảnh báo: theo thời gian giả lập = lúc bản ghi mới nhất của cửa sổ "đến" (crawled_at giả lập) + độ trễ
        # đường ống x hệ số phát lại; tương đương chạy trực tiếp (x1) = độ trễ đường ống không bị nhân.
        speed = float(cfg.get("speed") or 1)
        t_sim, t_live = [], []
        for a in alerts:
            arrive = datetime.fromisoformat(a["last_pub"]) + timedelta(minutes=a["crawl_delay_min"] or 0)
            t_sim.append(arrive + timedelta(seconds=a["pipeline_s"] * speed))
            t_live.append(arrive + timedelta(seconds=a["pipeline_s"]))
        matched, ev_hit = {}, set()
        agree = 0
        for j, a in enumerate(alerts):
            ws = datetime.fromisoformat(a["window_start"])
            hit = False
            for i, b in enumerate(bb):
                if a["term"] == b["term"] and b["start"] - timedelta(hours=1) <= ws < b["end"] + timedelta(hours=1):
                    m = matched.setdefault(i, [t_sim[j], t_live[j]])
                    m[0], m[1] = min(m[0], t_sim[j]), min(m[1], t_live[j])
                    ev_hit.add(b["event"])
                    hit = True
            agree += hit
        # Độ trễ phát hiện của một đợt = cảnh báo sớm nhất khớp đợt đó - giờ bắt đầu đợt (theo batch layer), phút
        d_sim = [(m[0] - bb[i]["start"]).total_seconds() / 60 for i, m in matched.items()]
        d_live = [(m[1] - bb[i]["start"]).total_seconds() / 60 for i, m in matched.items()]
        rows.append({
            "label": label, "watermark": cfg.get("watermark"), "trigger": cfg.get("trigger"), "z": cfg.get("z"),
            "input_records": inp, "late_dropped": drop_dedup,
            "late_pct": round(100 * drop_dedup / inp, 1) if inp else None,
            "agg_rows_dropped": drop_agg,
            "state_rows_max": max(((p["state_rows"] + [0])[0] for p in prog), default=0),
            "state_mb_max": max((p["state_mb"] for p in prog), default=0),
            "batches": len(busy),
            "trigger_ms_p50": pct([p["trigger_ms"] for p in busy], 0.5),
            "trigger_ms_p95": pct([p["trigger_ms"] for p in busy], 0.95),
            "pipeline_s_p50": pct([b["pipeline_p50_s"] for b in bat], 0.5),
            "pipeline_s_p95": pct([b["pipeline_p95_s"] for b in bat], 0.95),
            "alerts": len(alerts),
            "delay_min_p50": pct(d_sim, 0.5), "delay_min_p95": pct(d_sim, 0.95),
            "delay_live_min_p50": pct(d_live, 0.5), "delay_live_min_p95": pct(d_live, 0.95),
            "batch_bursts": len(bb), "recall_pct": round(100 * len(matched) / len(bb), 1) if bb else None,
            "batch_events": len(events),
            "event_recall_pct": round(100 * len(ev_hit) / len(events), 1) if events else None,
            "agree_pct": round(100 * agree / len(alerts), 1) if alerts else None,
            "max_gap_s": round(max_gap, 1),
        })
    sweep(files, bb)
    out = os.path.join(HERE, "..", "results", "e8_speed_layer.csv")
    with open(out, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader(), w.writerows(rows)
    for r in rows:
        print(json.dumps(r, ensure_ascii=False))
    print(f"-> {os.path.normpath(out)}")


if __name__ == "__main__":
    main()
