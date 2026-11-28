#!/usr/bin/env bash
# 시나리오: DB 커밋은 성공했는데 Kafka 발행은 실패한다 (dual write 문제)
#
# 1) 정상 주문 1건 -> DB, Kafka 둘 다 반영되는 것 확인 (프로듀서 메타데이터도 캐시됨)
# 2) Kafka 브로커 중지
# 3) 주문 생성 -> API는 201, DB에는 커밋됨
# 4) 프로듀서 delivery.timeout.ms(기본 120초) 경과 -> 앱 로그에 발행 실패
# 5) Kafka 재기동 -> 해당 주문의 이벤트는 토픽에 끝내 없음
#
# 사용법: ./scripts/repro/commit-then-kafka-fail.sh | tee docs/repro/commit-then-kafka-fail.log
set -uo pipefail

API=http://localhost:8080/orders
TOPIC=order.created

ts()   { date '+%H:%M:%S'; }
step() { printf '\n[%s] ===== %s =====\n' "$(ts)" "$*"; }
info() { printf '[%s] %s\n' "$(ts)" "$*"; }

db() {
  docker exec -e MYSQL_PWD=outbox outbox-mysql mysql -uoutbox outbox -t -e "$1"
}

end_offset() {
  docker exec outbox-kafka /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server localhost:9092 --topic "$TOPIC" | awk -F: '{print $3}'
}

# 토픽 전체에서 key == orderId 인 메시지 출력
events_for() {
  docker exec outbox-kafka /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server localhost:9092 --topic "$TOPIC" --from-beginning \
    --property print.key=true --property key.separator=' | ' \
    --timeout-ms 5000 2>/dev/null | awk -F' [|] ' -v k="$1" '$1 == k'
}

create_order() {
  curl -s -w '\nHTTP %{http_code} (%{time_total}s)' -XPOST "$API" \
    -H 'content-type: application/json' -d "{\"productId\":$1,\"quantity\":1}"
}

wait_kafka_healthy() {
  for _ in $(seq 1 60); do
    [ "$(docker inspect -f '{{.State.Health.Status}}' outbox-kafka)" = healthy ] && return 0
    sleep 2
  done
  return 1
}

# ---------------------------------------------------------------------------
step "1. 정상 상태: 주문 1건 생성"
resp=$(create_order 100); echo "$resp"
ok_id=$(echo "$resp" | head -1 | sed -E 's/.*"orderId":([0-9]+).*/\1/')
sleep 1
info "DB:"
db "SELECT * FROM orders WHERE id = $ok_id"
info "Kafka (key=$ok_id):"
events_for "$ok_id"

step "2. Kafka 브로커 중지"
docker stop outbox-kafka >/dev/null && info "outbox-kafka stopped"

step "3. 브로커가 내려간 상태에서 주문 생성"
resp=$(create_order 200); echo "$resp"
fail_id=$(echo "$resp" | head -1 | sed -E 's/.*"orderId":([0-9]+).*/\1/')
info "-> API 는 성공(201) 응답, orderId=$fail_id"
info "DB (커밋됨):"
db "SELECT * FROM orders WHERE id = $fail_id"

step "4. 프로듀서 delivery.timeout.ms(120s) 경과 대기 -> 앱 로그 확인"
since=$(date -u '+%Y-%m-%dT%H:%M:%SZ')
for _ in $(seq 1 36); do
  docker logs --since "$since" outbox-app 2>&1 | grep -q 'Exception thrown when sending' && break
  sleep 5
done
info "앱 로그:"
docker logs --since "$since" outbox-app 2>&1 | grep -E -A1 'Exception thrown when sending|TimeoutException' | grep -v '^\s*at ' | head -10

step "5. Kafka 재기동 후 토픽 확인"
docker start outbox-kafka >/dev/null
wait_kafka_healthy && info "outbox-kafka healthy"
sleep 5   # 앱 프로듀서 재연결 여유
info "토픽 end offset: $(end_offset)"
info "Kafka (key=$fail_id):"
found=$(events_for "$fail_id")
if [ -z "$found" ]; then info "(없음) -> orderId=$fail_id 의 이벤트는 유실됨"; else echo "$found"; fi

step "결과"
db "SELECT id, product_id, created_at FROM orders WHERE id IN ($ok_id, $fail_id)"
info "orderId=$ok_id : DB O / Kafka O"
info "orderId=$fail_id : DB O / Kafka $([ -z "$found" ] && echo X || echo O)"
