# Hạ tầng

Cụm 3 node chạy bằng Docker Compose (theo đề xuất, mục 8.1):

| Node | Dịch vụ |
|---|---|
| node 1 | NameNode, ResourceManager, Kafka, Flume |
| node 2 | DataNode, Spark, Hive, Impala |
| node 3 | DataNode, Elasticsearch, Kibana |

Mỗi node một file compose hoặc dùng chung một file với profile. Cấu hình riêng đặt trong thư mục con (`hadoop/`, `spark/`, `kafka/`, ...).
