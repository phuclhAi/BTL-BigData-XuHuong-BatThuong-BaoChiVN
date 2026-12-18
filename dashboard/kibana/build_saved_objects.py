"""Sinh saved objects của Kibana (data view, biểu đồ Vega-Lite, tìm kiếm đã lưu, dashboard) -> news-dashboard.ndjson.

Biểu đồ viết bằng Vega-Lite, truy vấn thẳng Elasticsearch: câu truy vấn kiểm tra được bằng --test (gửi tới ES với
khoảng thời gian cố định thay cho bộ lọc thời gian của dashboard) mà không cần mở trình duyệt.

    python dashboard/kibana/build_saved_objects.py                       # ghi news-dashboard.ndjson
    python dashboard/kibana/build_saved_objects.py --test http://localhost:9200
    bash dashboard/kibana/setup.sh                                       # nhập vào Kibana
"""
from __future__ import annotations

import argparse
import copy
import json
import os
import sys
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
TZ = "Asia/Ho_Chi_Minh"
HOD = {"hod": {"type": "long", "script": {
    "source": f"emit(doc['published_ts'].value.withZoneSameInstant(ZoneId.of('{TZ}')).getHour())"}}}


def vl(title: str, url: dict, fmt: str, rest: dict) -> dict:
    return {"$schema": "https://vega.github.io/schema/vega-lite/v5.json", "title": title,
            "data": {"url": url, "format": {"property": fmt}}, **rest}


CHARTS = {
    "vis-articles-day-source": vl(
        "Số bài theo ngày và báo",
        {"index": "articles-*", "%context%": True, "%timefield%": "published_ts",
         "body": {"size": 0, "aggs": {"d": {"date_histogram": {"field": "published_ts", "calendar_interval": "day",
                                                               "time_zone": TZ},
                                            "aggs": {"s": {"terms": {"field": "source", "size": 12}}}}}}},
        "aggregations.d.buckets",
        {"transform": [{"flatten": ["s.buckets"], "as": ["b"]},
                       {"calculate": "datum.b.key", "as": "source"}, {"calculate": "datum.b.doc_count", "as": "n"}],
         "mark": "bar",
         "encoding": {"x": {"field": "key", "type": "temporal", "timeUnit": "yearmonthdate", "title": "Ngày đăng"},
                      "y": {"field": "n", "type": "quantitative", "title": "Số bài"},
                      "color": {"field": "source", "type": "nominal", "title": "Báo"},
                      "tooltip": [{"field": "source"}, {"field": "n", "title": "bài"}]}}),
    "vis-category-hour": vl(
        "Chuyên mục × giờ đăng trong ngày",
        {"index": "articles-*", "%context%": True, "%timefield%": "published_ts",
         "body": {"size": 0, "runtime_mappings": HOD,
                  "aggs": {"c": {"terms": {"field": "category", "size": 12},
                                 "aggs": {"h": {"terms": {"field": "hod", "size": 24}}}}}}},
        "aggregations.c.buckets",
        {"transform": [{"flatten": ["h.buckets"], "as": ["b"]}, {"calculate": "datum.key", "as": "category"},
                       {"calculate": "datum.b.key", "as": "hour"}, {"calculate": "datum.b.doc_count", "as": "n"}],
         "mark": "rect",
         "encoding": {"x": {"field": "hour", "type": "ordinal", "title": "Giờ trong ngày"},
                      "y": {"field": "category", "type": "nominal", "title": "Chuyên mục"},
                      "color": {"field": "n", "type": "quantitative", "title": "Số bài"},
                      "tooltip": [{"field": "category"}, {"field": "hour"}, {"field": "n"}]}}),
    "vis-top-events": vl(
        "Sự kiện bùng phát mạnh nhất (≥ 2 từ cùng bùng phát)",
        {"index": "bursts",
         "body": {"size": 0,
                  "query": {"bool": {"must": [{"range": {"start_hour": {"%timefilter%": True}}},
                                              {"range": {"event_size": {"gte": 2}}}]}},
                  "aggs": {"e": {"terms": {"field": "event_id", "size": 20, "order": {"z": "desc"}},
                                 "aggs": {"z": {"max": {"field": "zscore"}},
                                          "top": {"top_hits": {"size": 1, "sort": [{"zscore": "desc"}],
                                                               "_source": ["event_terms", "first_title",
                                                                           "first_source", "start_hour",
                                                                           "n_articles_total"]}}}}}}},
        "aggregations.e.buckets",
        {"transform": [{"calculate": "datum.top.hits.hits[0]._source", "as": "s"},
                       {"calculate": "datum.s.event_terms", "as": "terms"},
                       {"calculate": "datum.s.first_title", "as": "title"},
                       {"calculate": "datum.s.first_source", "as": "first_source"},
                       {"calculate": "datum.s.start_hour", "as": "start"},
                       {"calculate": "datum.z.value", "as": "zscore"}],
         "mark": "bar",
         "encoding": {"y": {"field": "terms", "type": "nominal", "sort": "-x", "title": None},
                      "x": {"field": "zscore", "type": "quantitative", "title": "z-score cao nhất"},
                      "color": {"field": "first_source", "type": "nominal", "title": "Báo đưa tin đầu"},
                      "tooltip": [{"field": "title", "title": "Bài đầu tiên"}, {"field": "start", "title": "Bắt đầu"},
                                  {"field": "zscore", "format": ".1f"}]}}),
    "vis-bursts-day": vl(
        "Số sự kiện bùng phát mỗi ngày",
        {"index": "bursts",
         "body": {"size": 0, "query": {"range": {"start_hour": {"%timefilter%": True}}},
                  "aggs": {"d": {"date_histogram": {"field": "start_hour", "calendar_interval": "day",
                                                    "time_zone": TZ},
                                 "aggs": {"ev": {"cardinality": {"field": "event_id"}},
                                          "ev2": {"filter": {"range": {"event_size": {"gte": 2}}},
                                                  "aggs": {"n": {"cardinality": {"field": "event_id"}}}}}}}}},
        "aggregations.d.buckets",
        {"transform": [{"calculate": "datum.ev.value", "as": "Mọi sự kiện"},
                       {"calculate": "datum.ev2.n.value", "as": "≥ 2 từ"},
                       {"fold": ["Mọi sự kiện", "≥ 2 từ"], "as": ["loại", "n"]}],
         "mark": {"type": "line", "point": True},
         "encoding": {"x": {"field": "key", "type": "temporal", "timeUnit": "yearmonthdate", "title": "Ngày"},
                      "y": {"field": "n", "type": "quantitative", "title": "Số sự kiện"},
                      "color": {"field": "loại", "type": "nominal", "title": None}}}),
}


def saved_objects() -> list[dict]:
    objs = [
        {"type": "index-pattern", "id": "dv-articles", "attributes": {
            "title": "articles-*", "name": "Bài viết", "timeFieldName": "published_ts",
            "runtimeFieldMap": json.dumps({"hod": {"type": "long", "script": HOD["hod"]["script"]}})}},
        {"type": "index-pattern", "id": "dv-bursts", "attributes": {
            "title": "bursts", "name": "Bùng phát (batch)", "timeFieldName": "start_hour"}},
    ]
    panels, refs = [], []
    for i, (vid, spec) in enumerate(CHARTS.items()):
        objs.append({"type": "visualization", "id": vid, "references": [], "attributes": {
            "title": spec["title"], "description": "", "uiStateJSON": "{}", "version": 1,
            "visState": json.dumps({"title": spec["title"], "type": "vega", "aggs": [],
                                    "params": {"spec": json.dumps(spec, ensure_ascii=False, indent=2)}},
                                   ensure_ascii=False),
            "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps(
                {"query": {"query": "", "language": "kuery"}, "filter": []})}}})
        panels.append({"type": "visualization", "panelIndex": str(i), "panelRefName": f"panel_{i}",
                       "gridData": {"x": (i % 2) * 24, "y": (i // 2) * 15, "w": 24, "h": 15, "i": str(i)},
                       "embeddableConfig": {}})
        refs.append({"type": "visualization", "id": vid, "name": f"panel_{i}"})
    objs.append({"type": "search", "id": "search-articles", "attributes": {
        "title": "Bài viết (gõ từ khóa, ví dụ tokens : bão)", "columns": ["title", "source", "category"],
        "sort": [["published_ts", "desc"]], "description": "",
        "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps(
            {"query": {"query": "", "language": "kuery"}, "filter": [],
             "indexRefName": "kibanaSavedObjectMeta.searchSourceJSON.index"})}},
        "references": [{"type": "index-pattern", "id": "dv-articles",
                        "name": "kibanaSavedObjectMeta.searchSourceJSON.index"}]})
    i = len(CHARTS)
    panels.append({"type": "search", "panelIndex": str(i), "panelRefName": f"panel_{i}",
                   "gridData": {"x": 0, "y": 30, "w": 48, "h": 15, "i": str(i)}, "embeddableConfig": {}})
    refs.append({"type": "search", "id": "search-articles", "name": f"panel_{i}"})
    objs.append({"type": "dashboard", "id": "dash-news", "references": refs, "attributes": {
        "title": "Xu hướng và bùng phát trên báo chí Việt Nam", "description": "Batch view: articles-*, bursts",
        "panelsJSON": json.dumps(panels), "optionsJSON": json.dumps({"useMargins": True, "hidePanelTitles": False}),
        "timeRestore": True, "timeFrom": "2026-11-15T00:00:00+07:00", "timeTo": "2026-12-19T00:00:00+07:00",
        "refreshInterval": {"pause": True, "value": 0}, "version": 1,
        "kibanaSavedObjectMeta": {"searchSourceJSON": json.dumps({"query": {"query": "", "language": "kuery"},
                                                                  "filter": []})}}})
    return objs


def test(es: str) -> None:
    """Gửi từng truy vấn tới ES, thay %context% / %timefilter% bằng khoảng 15/11-19/12."""
    rng = {"gte": "2026-11-15T00:00:00+07:00", "lt": "2026-12-19T00:00:00+07:00"}

    def fix(o):
        if isinstance(o, dict):
            if o.get("%timefilter%"):
                return dict(rng)
            return {k: fix(v) for k, v in o.items()}
        if isinstance(o, list):
            return [fix(v) for v in o]
        return o

    for vid, spec in CHARTS.items():
        url = copy.deepcopy(spec["data"]["url"])
        body = fix(url["body"])
        if url.get("%context%"):
            body["query"] = {"range": {url["%timefield%"]: rng}}
        req = urllib.request.Request(f"{es}/{url['index']}/_search", data=json.dumps(body).encode(),
                                     headers={"Content-Type": "application/json"})
        res = json.load(urllib.request.urlopen(req))
        node = res
        for k in spec["data"]["format"]["property"].split("."):
            node = node[k]
        print(f"{vid}: {len(node)} nhóm, ví dụ {json.dumps(node[0], ensure_ascii=False)[:160] if node else '-'}")


def main() -> None:
    sys.stdout.reconfigure(encoding="utf-8")         # console Windows mặc định cp1252
    ap = argparse.ArgumentParser()
    ap.add_argument("--test", metavar="ES_URL")
    args = ap.parse_args()
    if args.test:
        test(args.test)
        return
    out = os.path.join(HERE, "news-dashboard.ndjson")
    with open(out, "w", encoding="utf-8") as f:
        for o in saved_objects():
            f.write(json.dumps(o, ensure_ascii=False) + "\n")
    print(f"-> {out} ({len(CHARTS)} biểu đồ + 1 tìm kiếm + dashboard)")


if __name__ == "__main__":
    main()
