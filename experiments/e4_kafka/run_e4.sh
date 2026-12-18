#!/usr/bin/env bash
# E4: Kafka (đề xuất bản 2, mục 9). Chạy trên cụm 3 broker RIÊNG (profile e4), không đụng Kafka chính của crawler.
#   1. Thông lượng ghi: số partition 1 / 3 / 6 x acks 0 / 1 / all  (kafka-producer-perf-test)
#   2. Tắt cứng một broker (SIGKILL) khi đang ghi: đếm bản ghi mất / trùng theo acks và idempotence
#      (kafka-verifiable-producer ghi số thứ tự, đọc lại toàn bộ topic để đối chiếu)
#   3. Consumer group: thêm consumer 2, 3 rồi giết consumer 1; thời gian phân chia lại partition, bản ghi đọc trùng
#      (kafka-verifiable-consumer in sự kiện partitions_revoked / partitions_assigned / records_consumed)
# Log ở experiments/e4_kafka/runs/, tổng hợp: python experiments/e4_kafka/analyze_e4.py
#
#   bash experiments/e4_kafka/run_e4.sh            # từ thư mục gốc repo, Git Bash; PARTS="1 2 3"
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/../.."
COMPOSE="docker compose -f infra/docker-compose.yml --profile e4"
BS=kafka-e4-1:9092,kafka-e4-2:9092,kafka-e4-3:9092
K="$COMPOSE exec -T kafka-e4-1 /opt/kafka/bin"
RUNS=experiments/e4_kafka/runs
PARTS=${PARTS:-"1 2 3"}
mkdir -p "$RUNS"

create() {   # create <topic> <partitions>
  $K/kafka-topics.sh --bootstrap-server $BS --delete --if-exists --topic "$1" >/dev/null 2>&1 || true
  sleep 1
  $K/kafka-topics.sh --bootstrap-server $BS --create --topic "$1" --partitions "$2" --replication-factor 3 \
      --config min.insync.replicas=2 >/dev/null
}
wait_isr() {  # chờ không còn partition thiếu bản sao (broker vừa bật lại đã bắt kịp)
  for _ in $(seq 1 60); do
    [ -z "$($K/kafka-topics.sh --bootstrap-server $BS --describe --under-replicated-partitions 2>/dev/null)" ] && return 0
    sleep 2
  done
  echo "ISR chưa đủ sau 120 s"
}

echo "=== $(date '+%H:%M:%S') bật cụm E4"
$COMPOSE up -d kafka-e4-1 kafka-e4-2 kafka-e4-3
for _ in $(seq 1 60); do
  n=$($K/kafka-broker-api-versions.sh --bootstrap-server $BS 2>/dev/null | grep -c "^kafka-e4" || true)
  [ "$n" = "3" ] && break
  sleep 3
done
echo "broker sẵn sàng: $n"

if [[ " $PARTS " == *" 1 "* ]]; then
  echo "=== $(date '+%H:%M:%S') phần 1: thông lượng"
  : > "$RUNS/throughput.log"
  for r in $(seq 1 "${REPS:-3}"); do         # lặp cả lưới; lượt 1 chịu JVM còn lạnh -> lấy trung vị các lượt
    for p in 1 3 6; do
      create "tp$p" "$p"
      for acks in 0 1 all; do
        line=$($K/kafka-producer-perf-test.sh --topic "tp$p" --num-records 20000 --record-size 10240 --throughput -1 \
            --producer-props bootstrap.servers=$BS acks=$acks linger.ms=10 batch.size=262144 2>/dev/null | tail -1)
        echo "rep=$r partitions=$p acks=$acks | $line" | tee -a "$RUNS/throughput.log"
      done
    done
  done
fi

if [[ " $PARTS " == *" 2 "* ]]; then
  echo "=== $(date '+%H:%M:%S') phần 2: tắt cứng broker khi đang ghi"
  for mode in acks0 acks1 acksall_noidem acksall_idem; do
    case $mode in
      acks0) A=0; CFG="" ;;
      acks1) A=1; CFG="" ;;
      acksall_noidem) A=-1; CFG="--producer.config /opt/e4/idem_off.properties" ;;
      acksall_idem) A=-1; CFG="--producer.config /opt/e4/idem_on.properties" ;;
    esac
    create "dur_$mode" 6
    $COMPOSE exec -T -d kafka-e4-1 bash -c "/opt/kafka/bin/kafka-verifiable-producer.sh --bootstrap-server $BS \
        --topic dur_$mode --max-messages 40000 --throughput 4000 --acks $A $CFG > /opt/e4/runs/prod_$mode.log 2>&1"
    sleep 4
    victim=$($K/kafka-topics.sh --bootstrap-server $BS --describe --topic "dur_$mode" \
             | awk '/Leader:/ {for(i=1;i<=NF;i++) if($i=="Leader:") print $(i+1)}' | grep -v '^1$' | head -1)
    victim=${victim:-2}
    echo "$mode: SIGKILL kafka-e4-$victim lúc $(date '+%H:%M:%S')"
    docker kill --signal KILL "news-bigdata-kafka-e4-$victim-1" >/dev/null
    for _ in $(seq 1 40); do                 # chờ producer xong (40.000 bản ghi / 4.000 mỗi giây + thời gian bầu leader)
      grep -q '"name":"tool_data"\|shutdown_complete' "$RUNS/prod_$mode.log" 2>/dev/null && break
      sleep 2
    done
    docker start "news-bigdata-kafka-e4-$victim-1" >/dev/null
    wait_isr
    $K/kafka-console-consumer.sh --bootstrap-server $BS --topic "dur_$mode" --from-beginning \
        --timeout-ms 15000 2>/dev/null > "$RUNS/cons_$mode.txt" || true
    echo "  $(grep -c producer_send_success "$RUNS/prod_$mode.log") ack thành công, $(wc -l < "$RUNS/cons_$mode.txt") bản ghi trong topic"
  done
fi

if [[ " $PARTS " == *" 3 "* ]]; then
  echo "=== $(date '+%H:%M:%S') phần 3: consumer group"
  create grp 6
  rm -f "$RUNS"/grp_c*.log "$RUNS"/grp_c*.pid
  $COMPOSE exec -T -d kafka-e4-1 bash -c "/opt/kafka/bin/kafka-verifiable-producer.sh --bootstrap-server $BS \
      --topic grp --max-messages 60000 --throughput 1500 --acks -1 > /opt/e4/runs/grp_prod.log 2>&1"
  start_c() {
    $COMPOSE exec -T -d kafka-e4-1 bash -c "echo \$\$ > /opt/e4/runs/grp_$1.pid; exec /opt/kafka/bin/kafka-verifiable-consumer.sh \
        --bootstrap-server $BS --topic grp --group-id g1 --reset-policy earliest --verbose > /opt/e4/runs/grp_$1.log 2>&1"
    echo "  $(date '+%H:%M:%S') bật $1"
  }
  start_c c1; sleep 12
  start_c c2; sleep 12
  start_c c3; sleep 12
  echo "  $(date '+%H:%M:%S') SIGKILL c1 (không kịp commit offset)"
  $COMPOSE exec -T kafka-e4-1 bash -c 'kill -9 $(cat /opt/e4/runs/grp_c1.pid)'
  sleep 60                                   # session.timeout.ms (45 s mặc định) hết -> nhóm phân chia lại
  $K/kafka-consumer-groups.sh --bootstrap-server $BS --describe --group g1 2>/dev/null | tee "$RUNS/grp_describe.txt"
  $COMPOSE exec -T kafka-e4-1 bash -c 'for f in /opt/e4/runs/grp_c2.pid /opt/e4/runs/grp_c3.pid; do kill $(cat $f); done' || true
  sleep 3
fi

echo "=== $(date '+%H:%M:%S') tắt cụm E4"
$COMPOSE stop kafka-e4-1 kafka-e4-2 kafka-e4-3 >/dev/null
$COMPOSE rm -f kafka-e4-1 kafka-e4-2 kafka-e4-3 >/dev/null
