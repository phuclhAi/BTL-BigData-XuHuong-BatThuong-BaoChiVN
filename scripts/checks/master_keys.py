"""Kiểm tra không mất dữ liệu khi gộp / đổi định dạng master dataset.

    snapshot: lưu tập khóa (article_id, version_no) hiện có ra HDFS
    verify  : đếm khóa trong snapshot không còn trong master hiện tại (phải bằng 0)
"""
import sys
sys.path.insert(0, "/opt/project")
from pyspark.sql import SparkSession
from common.hdfs import Hdfs
from common.master import master_paths, read_files

mode = sys.argv[1]
H = "hdfs://namenode:8020"
SNAP = H + "/news/checks/master_keys_snapshot"
s = SparkSession.builder.appName("master-keys-" + mode).getOrCreate(); s.sparkContext.setLogLevel("ERROR")
keys = read_files(s, master_paths(Hdfs(s, H), H)).select("article_id", "version_no")
if mode == "snapshot":
    keys.distinct().write.mode("overwrite").parquet(SNAP)
    print("CHECK snapshot rows", keys.count(), "distinct", s.read.parquet(SNAP).count())
else:
    snap = s.read.parquet(SNAP)
    missing = snap.join(keys.distinct(), ["article_id", "version_no"], "left_anti").count()
    print("CHECK now rows", keys.count(), "snapshot keys", snap.count(), "MISSING", missing)
