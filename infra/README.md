# Hạ tầng

`docker-compose.yml` dựng cụm chạy trên một máy:

- Zookeeper/KRaft + Kafka
- HDFS: NameNode + DataNode
- Spark: master + worker
- NoSQL cho serving layer

Cấu hình riêng từng thành phần đặt trong thư mục con (`hadoop/`, `spark/`, `kafka/`).
