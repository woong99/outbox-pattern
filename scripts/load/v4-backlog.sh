#!/usr/bin/env bash
# v4(outbox + CDC/Debezium)에 v2/v3 와 같은 부하를 넣어 outbox 가 밀리는지 측정한다.
#
# v4 에는 status 컬럼이 없으므로 발행량은 Kafka 에서 잰다.
# - created   : outbox_event_v4 에 쌓인 행 수 (테스트 시작 이후)
# - published : order.created 토픽 end offset 증가량 (테스트 중 이 토픽에 쓰는 건 v4 커넥터뿐)
# - pending   : created - published
# - lag(s)    : 아직 발행되지 않은 가장 오래된 행((published+1)번째 행)의 나이. CDC 는 binlog 순서로 발행하므로 id 순서로 근사
# 주의: kafka-get-offsets.sh 는 JVM 기동 때문에 1회 약 1초 걸린다. 그 사이 생성된 행이 pending 에 더해져
#       RATE x (0.5~1초) 정도가 측정 오차로 끼어든다 (200 req/s 에서 약 100~200건, lag 0.5~1초).
#       실제 발행 지연은 마지막의 메시지별 집계로 본다.
# 부하 종료 후 pending 이 0 이 될 때까지 측정하고, 마지막에 메시지별 지연(레코드 timestamp - 이벤트 createdAt)과 중복을 집계한다.
#
# 사용법: RATE=200 DURATION=60s ./scripts/load/v4-backlog.sh | tee docs/repro/v4-backlog.log
set -uo pipefail
cd "$(dirname "$0")"

RATE=${RATE:-200}
DURATION=${DURATION:-60s}
SAMPLE_SEC=${SAMPLE_SEC:-5}
MAX_DRAIN_SEC=${MAX_DRAIN_SEC:-900}
TOPIC=order.created

db() { docker exec -e MYSQL_PWD=outbox outbox-mysql mysql -uoutbox outbox -N -B -e "$1"; }
end_offset() {
  docker exec outbox-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic "$TOPIC" \
    | awk -F: '{ s += $3 } END { print s }'
}

base_id=$(db "SELECT COALESCE(MAX(id), 0) FROM outbox_event_v4")
base_offset=$(end_offset)

echo "# RATE=${RATE}/s DURATION=${DURATION} publisher=Debezium MySQL connector (binlog), tasks.max=1"
echo "# start $(date '+%F %T'), outbox_event_v4 id > $base_id, $TOPIC offset >= $base_offset"

k6_out=$(mktemp)
docker run --rm -i --network host -e RATE="$RATE" -e DURATION="$DURATION" \
  grafana/k6:2.3.0 run --quiet - < v4-orders.js > "$k6_out" 2>&1 &
k6_pid=$!

printf '\n%-8s %7s %8s %9s %8s %10s %10s\n' time elapsed created published pending 'pub/s' 'lag(s)'
start=$(date +%s); prev_pub=0; prev_t=$start; load_done=0; load_end=0
while :; do
  sleep "$SAMPLE_SEC"
  now=$(date +%s)
  published=$(( $(end_offset) - base_offset ))   # offset 을 먼저 재야 published 가 created 를 넘지 않는다
  created=$(db "SELECT COUNT(*) FROM outbox_event_v4 WHERE id > $base_id")
  pending=$(( created - published )); [ $pending -lt 0 ] && pending=0
  if [ $pending -gt 0 ]; then
    lag=$(db "SELECT ROUND(TIMESTAMPDIFF(MICROSECOND, created_at, NOW(6)) / 1e6, 1) FROM outbox_event_v4 WHERE id > $base_id ORDER BY id LIMIT 1 OFFSET $published")
  else
    lag=0
  fi
  rate=$(awk -v d="$((published - prev_pub))" -v t="$((now - prev_t))" 'BEGIN { printf "%.1f", (t > 0 ? d / t : 0) }')
  phase=""
  if [ $load_done -eq 0 ] && ! kill -0 $k6_pid 2>/dev/null; then load_done=1; load_end=$now; phase="  <- 부하 종료"; fi
  printf '%-8s %6ss %8s %9s %8s %10s %10s%s\n' "$(date +%T)" "$((now - start))" "$created" "$published" "$pending" "$rate" "$lag" "$phase"
  prev_pub=$published; prev_t=$now
  if [ $load_done -eq 1 ] && [ "$pending" -eq 0 ]; then break; fi
  if [ $load_done -eq 1 ] && [ $((now - load_end)) -gt "$MAX_DRAIN_SEC" ]; then echo "# drain timeout"; break; fi
done

wait $k6_pid 2>/dev/null
echo
echo "# k6 summary"
grep -E 'http_reqs|http_req_duration|http_req_failed|checks|iterations\.' "$k6_out" | sed 's/^ */  /'
rm -f "$k6_out"

total=$(( $(date +%s) - start ))
echo
echo "# 부하 ${DURATION} 동안 생성 ${created}건, 부하 종료 후 backlog 소진까지 $(( prev_t - load_end ))s (총 ${total}s)"

echo
echo "# 메시지별 발행 지연 (레코드 timestamp - 이벤트 createdAt, ms) / 중복"
echo "#   레코드 timestamp = Connect 가 binlog 이벤트로 레코드를 만든 시각 (브로커 기록 시각이 아님)"
docker exec outbox-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic "$TOPIC" --partition 0 --offset "$base_offset" --max-messages "$published" \
  --property print.key=true --property print.timestamp=true --property key.separator=' | ' \
  --timeout-ms 20000 2>/dev/null \
  | awk -F' [|] ' '
    {
      sub(/^CreateTime:/, "", $1)
      match($3, /"createdAt":"([0-9]+)-([0-9]+)-([0-9]+)T([0-9]+):([0-9]+):([0-9]+)\.([0-9]{3})/, m)
      created_ms = mktime(m[1] " " m[2] " " m[3] " " m[4] " " m[5] " " m[6]) * 1000 + m[7]
      lag[++n] = $1 - created_ms; sum += lag[n]
      seen[$2]++
    }
    END {
      asort(lag)
      for (k in seen) if (seen[k] > 1) dup++
      printf "  messages=%d avg=%.1fms p50=%dms p95=%dms p99=%dms max=%dms duplicate_keys=%d\n",
        n, sum / n, lag[int(n * 0.50)], lag[int(n * 0.95)], lag[int(n * 0.99)], lag[n], dup + 0
    }'
