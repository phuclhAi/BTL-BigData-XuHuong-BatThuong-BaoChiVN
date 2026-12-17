# Hạ tầng

Cụm 3 node chạy bằng Docker Compose (mục 11.1 của đề xuất bản 2):

| Node | Dịch vụ |
|---|---|
| node 1 | NameNode, Kafka broker, Flume, Spark master, Hive Metastore, Presto coordinator, Cassandra |
| node 2 | DataNode, Kafka broker, Spark worker, Cassandra, Impala |
| node 3 | DataNode, Kafka broker, Spark worker, Cassandra, Elasticsearch, Kibana |

Cấu hình riêng đặt trong thư mục con (`hadoop/`, `kafka/`, `flume/`, `spark/`, `cassandra/`, `elasticsearch/`, `presto/`, `impala/`).
