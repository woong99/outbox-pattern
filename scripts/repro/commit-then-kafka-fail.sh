#!/usr/bin/env bash
# 시나리오 (v1: POST /v1/orders): DB 커밋은 성공했는데 Kafka 발행은 실패한다 (dual write 문제)
#
# 1) 정상 주문 1건 -> DB, Kafka 둘 다 반영되는 것 확인 (프로듀서 메타데이터도 캐시됨)
# 2) Kafka 를 네트워크에서 분리 (네트워크 단절: 패킷이 브로커에 도달하지 않음)
# 3) 주문 생성 -> API는 201, DB에는 커밋됨
# 4) 프로듀서 delivery.timeout.ms(기본 120초) 경과 -> 앱 로그에 발행 실패
# 5) 네트워크 복구 -> 해당 주문의 이벤트는 토픽에 끝내 없음
#
# 브로커 장애를 docker stop / pause 가 아니라 네트워크 분리로 만드는 이유:
#   - stop: 연결이 즉시 끊겨 프로듀서가 rebootstrap 하며 메타데이터를 비운다. 그 뒤 send() 가
#           max.block.ms(60초) 블로킹 후 예외 -> 롤백 -> 500 이 되어 타이밍에 따라 결과가 달라진다.
#   - pause: 요청이 브로커 소켓 버퍼까지는 들어가서, 재개 시 처리된다 (프로듀서는 실패로 알지만 실제로는 발행됨).
#   - network disconnect: 연결은 끊긴 줄 모르고(메타데이터 유지 -> send() 즉시 반환), 패킷은 도달하지 않는다.
#
# 사용법: ./scripts/repro/commit-then-kafka-fail.sh | tee docs/repro/commit-then-kafka-fail.log
set -uo pipefail

API=http://localhost:8080/v1/orders
TOPIC=order.created
NETWORK=outbox-pattern_default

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

reconnect_kafka() {
  docker network connect --alias kafka "$NETWORK" outbox-kafka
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

step "2. Kafka 네트워크 분리"
docker network disconnect "$NETWORK" outbox-kafka && info "outbox-kafka disconnected from $NETWORK"

step "3. 브로커가 응답하지 않는 상태에서 주문 생성"
resp=$(create_order 200); echo "$resp"
if ! echo "$resp" | grep -q 'HTTP 201'; then
  info "201 이 아님 -> 시나리오 중단"; reconnect_kafka; exit 1
fi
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

step "5. 네트워크 복구 후 토픽 확인"
reconnect_kafka && info "outbox-kafka reconnected" 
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
