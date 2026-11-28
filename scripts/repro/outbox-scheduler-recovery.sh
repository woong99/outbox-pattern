#!/usr/bin/env bash
# 시나리오 (v2: POST /v2/orders, outbox + 스케줄러 릴레이): 브로커가 죽어 있을 때 주문이 생겨도 이벤트가 유실되지 않는다
#
# commit-then-kafka-fail.sh 와 같은 상황을 outbox 적용 후 다시 실행한다.
# 1) Kafka 네트워크 분리 (v1 재현과 같은 장애)
# 2) 주문 생성 -> API 201, orders + outbox_event(PENDING) 가 같은 트랜잭션으로 커밋
# 3) 브로커가 죽어 있는 동안 릴레이는 실패 -> PENDING 유지, 매 주기 재시도
# 4) 네트워크 복구 -> 릴레이가 발행 -> PUBLISHED, 토픽에 이벤트 도착
#
# 사용법: ./scripts/repro/outbox-scheduler-recovery.sh | tee docs/repro/outbox-scheduler-recovery.log
set -uo pipefail

API=http://localhost:8080/v2/orders
TOPIC=order.created
NETWORK=outbox-pattern_default
DOWN_SECONDS=${DOWN_SECONDS:-20}

ts()   { date '+%H:%M:%S'; }
step() { printf '\n[%s] ===== %s =====\n' "$(ts)" "$*"; }
info() { printf '[%s] %s\n' "$(ts)" "$*"; }

db() {
  docker exec -e MYSQL_PWD=outbox outbox-mysql mysql -uoutbox outbox -t -e "$1"
}

outbox_of() {
  db "SELECT id, aggregate_id, status, created_at, published_at FROM outbox_event WHERE aggregate_type = 'ORDER' AND aggregate_id = '$1'"
}

# 토픽 전체에서 key == orderId 인 메시지 출력
events_for() {
  docker exec outbox-kafka /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server localhost:9092 --topic "$TOPIC" --from-beginning \
    --property print.key=true --property key.separator=' | ' \
    --timeout-ms 5000 2>/dev/null | awk -F' [|] ' -v k="$1" '$1 == k'
}

wait_kafka_healthy() {
  for _ in $(seq 1 60); do
    [ "$(docker inspect -f '{{.State.Health.Status}}' outbox-kafka)" = healthy ] && return 0
    sleep 2
  done
  return 1
}

# ---------------------------------------------------------------------------
step "1. Kafka 네트워크 분리"
docker network disconnect "$NETWORK" outbox-kafka && info "outbox-kafka disconnected from $NETWORK"

step "2. 브로커에 닿지 않는 상태에서 주문 생성"
since=$(date -u '+%Y-%m-%dT%H:%M:%SZ')
resp=$(curl -s -w '\nHTTP %{http_code} (%{time_total}s)' -XPOST "$API" \
  -H 'content-type: application/json' -d '{"productId":300,"quantity":1}')
echo "$resp"
id=$(echo "$resp" | head -1 | sed -E 's/.*"orderId":([0-9]+).*/\1/')
info "DB orders:"
db "SELECT * FROM orders WHERE id = $id"
info "DB outbox_event (같은 트랜잭션으로 커밋):"
outbox_of "$id"

step "3. 브로커 다운 유지 ${DOWN_SECONDS}s -> 릴레이 재시도 로그"
sleep "$DOWN_SECONDS"
docker logs --since "$since" outbox-app 2>&1 | grep 'outbox relay failed' | sed -E 's/^.*(outbox relay failed)/\1/' | head -5
info "재시도 횟수: $(docker logs --since "$since" outbox-app 2>&1 | grep -c 'outbox relay failed')"
info "outbox_event (아직 PENDING):"
outbox_of "$id"

step "4. 네트워크 복구"
docker network connect --alias kafka "$NETWORK" outbox-kafka && info "outbox-kafka reconnected"
wait_kafka_healthy && info "outbox-kafka healthy"
for _ in $(seq 1 30); do
  docker logs --since "$since" outbox-app 2>&1 | grep -q "outbox published: .*key=$id\$" && break
  sleep 2
done
docker logs --since "$since" outbox-app 2>&1 | grep "outbox published: .*key=$id\$" | sed -E 's/^.*(outbox published)/\1/'
info "outbox_event:"
outbox_of "$id"
info "Kafka (key=$id):"
found=$(events_for "$id")
if [ -z "$found" ]; then info "(없음)"; else echo "$found"; fi

step "결과"
info "orderId=$id : DB O / Kafka $([ -z "$found" ] && echo X || echo "O ($(echo "$found" | wc -l)건)")"
