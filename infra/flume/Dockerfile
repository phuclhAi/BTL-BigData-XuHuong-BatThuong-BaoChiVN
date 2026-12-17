# Flume 1.11 trên nền image Hadoop chính thức: có sẵn Java, thư viện và cấu hình HDFS client
# (cùng hadoop.env với cụm), nên HDFS Sink ghi thẳng vào NameNode.
FROM apache/hadoop:3.4.1

ARG FLUME_VERSION=1.11.0
USER root
# dlcdn nhanh hơn archive.apache.org nhiều; archive chỉ dùng khi mirror không còn bản này
RUN F=apache-flume-${FLUME_VERSION}-bin.tar.gz \
 && (curl -fSL --retry 3 -o /tmp/$F "https://dlcdn.apache.org/flume/${FLUME_VERSION}/$F" \
     || curl -fSL --retry 3 -o /tmp/$F "https://archive.apache.org/dist/flume/${FLUME_VERSION}/$F") \
 && tar -xzf /tmp/$F -C /opt && rm /tmp/$F \
 && mv /opt/apache-flume-${FLUME_VERSION}-bin /opt/flume \
 # Guava cũ của Flume xung đột với Guava của Hadoop 3.4 (NoSuchMethodError khi tạo Configuration)
 && rm -f /opt/flume/lib/guava-*.jar \
 && mkdir -p /flume/checkpoint /flume/data \
 # flume-ng tìm Hadoop bằng `which` (image không có) để nạp thư viện HDFS + Guava 27 của Hadoop
 && printf '#!/bin/sh\ncommand -v "$@"\n' > /usr/local/bin/which && chmod +x /usr/local/bin/which

ENV FLUME_HOME=/opt/flume
ENV PATH=/opt/flume/bin:$PATH
COPY flume.conf /opt/flume/conf/flume.conf
