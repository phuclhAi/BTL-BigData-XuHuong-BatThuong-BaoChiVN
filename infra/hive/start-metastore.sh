#!/bin/bash
# Entrypoint của image chạy schematool -initSchema mỗi lần khởi động (lần 2 sẽ lỗi vì schema đã có).
# Ở đây chỉ khởi tạo khi chưa có schema.
set -e
export HIVE_CONF_DIR=/opt/hive/conf HADOOP_CONF_DIR=/opt/hive/conf
export HADOOP_CLIENT_OPTS="-Xmx512m -Duser.timezone=Asia/Ho_Chi_Minh"
if [ ! -d /opt/hive/data/metastore_db ]; then
  /opt/hive/bin/schematool -dbType derby -initSchema
fi
exec /opt/hive/bin/hive --skiphadoopversion --skiphbasecp --service metastore
