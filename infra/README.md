# Hạ tầng

Cụm 3 node chạy bằng Docker Compose (mục 11.1 của đề xuất bản 2):

| Node | Dịch vụ |
|---|---|
| node 1 | NameNode, Kafka broker, Spark master, Hive Metastore, Presto coordinator |
| node 2 | DataNode, Kafka broker, Spark worker, Cassandra |
| node 3 | DataNode, Kafka broker, Spark worker, Cassandra, Superset |

Cấu hình riêng đặt trong thư mục con (`hadoop/`, `kafka/`, `spark/`, `cassandra/`, `presto/`).
