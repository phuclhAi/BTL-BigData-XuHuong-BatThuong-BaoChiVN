"""Đọc master dataset (archive + landing) với cùng một schema, bất kể file nằm ở định dạng nào.

- landing: JSON Lines gzip do Flume ghi (`*.jsonl.gz`), file đang ghi (`_*.tmp`) bị bỏ qua;
- archive: Parquet zstd sau compaction (`*.parquet`); các file JSON cũ (trước khi chuyển định dạng, xem E1)
  vẫn đọc được cho tới khi được gộp lại.
"""

from __future__ import annotations

from functools import reduce

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType

from common.hdfs import Hdfs
from common.schema import ARTICLE_SCHEMA


def schema(with_html: bool) -> StructType:
    return ARTICLE_SCHEMA if with_html else StructType([f for f in ARTICLE_SCHEMA.fields if f.name != "html"])


def read_files(spark: SparkSession, paths: list[str], with_html: bool = False) -> DataFrame | None:
    """Đọc danh sách file hỗn hợp JSON gzip / Parquet về cùng schema."""
    sch = schema(with_html)
    parts = []
    js = [p for p in paths if p.endswith((".jsonl.gz", ".json.gz", ".gz"))]
    pq = [p for p in paths if p.endswith(".parquet")]
    if js:
        parts.append(spark.read.schema(sch).json(js))
    if pq:
        parts.append(spark.read.schema(sch).parquet(*pq).select(*sch.names))
    if not parts:
        return None
    return reduce(lambda a, b: a.unionByName(b), parts)


def master_paths(fs: Hdfs, hdfs: str, archive: str = "/news/archive/articles",
                 landing: str = "/news/landing/articles", include_landing: bool = True) -> list[str]:
    paths = [p for p, _ in fs.glob(f"{hdfs}{archive}/dt=*/*")]
    if include_landing:
        paths += [p for p, _ in fs.glob(f"{hdfs}{landing}/dt=*/hour=*/*")]
    return paths
