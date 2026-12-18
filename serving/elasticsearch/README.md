# Elasticsearch: kho bài viết, tìm toàn văn

- Index theo tháng `articles-YYYY.MM` (template [articles-template.json](articles-template.json)): truy vấn theo
  khoảng thời gian chỉ chạm vài index; index tháng cũ có thể đóng (`_close`) hoặc thu gọn (`_forcemerge`).
- 3 shard mỗi index. **Replica = 0 ở máy phát triển**: cụm chỉ có 1 node, mà ES không đặt replica cùng node với
  primary, nên đặt 1 replica thì cụm luôn ở trạng thái `yellow`. Khi có ≥ 2 node thì đặt `number_of_replicas: 1`.
- `_id = article_id`: index lại thì ghi đè (idempotent).
- Trường `tokens` là các từ đã tách (pyvi, "đổ_bộ") và phân tích bằng `whitespace`, nên truy vấn `tokens:đổ_bộ` khớp
  đúng từ ghép. `title`/`sapo`/`content` dùng analyzer `standard` + `asciifolding` giữ bản gốc, nên tìm "bao" (không
  dấu) cũng ra "bão".
- `refresh_interval: 1s`: bài mới tìm được sau tối đa 1 giây (nhất quán cuối cùng, chương 4.2).

```bash
docker compose -f infra/docker-compose.yml --profile serving up -d elasticsearch
bash serving/elasticsearch/setup.sh                       # tạo template
docker compose -f infra/docker-compose.yml exec -T spark-master /opt/spark/bin/spark-submit \
    --packages org.elasticsearch:elasticsearch-spark-30_2.12:8.15.3 /opt/project/batch/spark/09_index_es.py
curl -s 'localhost:9200/_cat/indices/articles-*?v'
curl -s 'localhost:9200/articles-*/_search?q=tokens:đổ_bộ&size=3&_source=title,source,published_ts'
```
