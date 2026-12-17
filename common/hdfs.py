"""Thao tác HDFS từ PySpark qua Hadoop FileSystem API (JVM), không cần thư viện Python ngoài."""

from __future__ import annotations

from pyspark.sql import SparkSession


class Hdfs:
    def __init__(self, spark: SparkSession, uri: str):
        jvm = spark.sparkContext._jvm
        self._jvm = jvm
        conf = spark.sparkContext._jsc.hadoopConfiguration()
        self.fs = jvm.org.apache.hadoop.fs.FileSystem.get(jvm.java.net.URI(uri), conf)

    def path(self, p: str):
        return self._jvm.org.apache.hadoop.fs.Path(p)

    def glob(self, pattern: str) -> list[tuple[str, int]]:
        """(đường dẫn, kích thước) của các file khớp mẫu, bỏ file ẩn / đang ghi ("_", ".")."""
        st = self.fs.globStatus(self.path(pattern))
        out = []
        for s in st or []:
            name = s.getPath().getName()
            if s.isFile() and not name.startswith(("_", ".")):
                out.append((s.getPath().toString(), s.getLen()))
        return out

    def list_dirs(self, parent: str) -> list[str]:
        if not self.fs.exists(self.path(parent)):
            return []
        return [s.getPath().getName() for s in self.fs.listStatus(self.path(parent)) if s.isDirectory()]

    def exists(self, p: str) -> bool:
        return self.fs.exists(self.path(p))

    def mkdirs(self, p: str) -> None:
        self.fs.mkdirs(self.path(p))

    def rename(self, src: str, dst: str) -> bool:
        return self.fs.rename(self.path(src), self.path(dst))

    def delete(self, p: str, recursive: bool = False) -> bool:
        return self.fs.delete(self.path(p), recursive)

    def count_files(self, root: str) -> tuple[int, int]:
        """(số file, tổng byte) dưới một thư mục."""
        cs = self.fs.getContentSummary(self.path(root))
        return cs.getFileCount(), cs.getLength()
