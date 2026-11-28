#!/usr/bin/env bash
# 시나리오 (v3: POST /v3/orders, outbox + AFTER_COMMIT 즉시 발행 + 폴백 스케줄러)
#
# 0) 정상 상태: 즉시 발행으로 바로 PUBLISHED (published_by=IMMEDIATE)
# 1) Kafka 네트워크 분리 (v1/v2 재현과 같은 장애)
# 2) 주문 생성 -> API 201, orders + outbox_event_v3(PENDING) 커밋
# 3) 즉시 발행 실패 -> PENDING 유지, grace(5s) 이후 폴백도 실패하며 재시도
# 4) 네트워크 복구 -> 폴백이 발행 -> PUBLISHED (published_by=FALLBACK), 토픽에 이벤트 도착
#
# 사용법: ./scripts/repro/v3-immediate-fallback-recovery.sh | tee docs/repro/v3-immediate-fallback-recovery.log
set -uo pipefail

API=http://localhost:8080/v3/orders
TOPIC=order.created
NETWORK=outbox-pattern_default
DOWN_SECONDS=${DOWN_SECONDS:-20}

ts()   { date '+%H:%M:%S'; }
step() { printf '\n[%s] ===== %s =====\n' "$(ts)" "$*"; }
info() { printf '[%s] %s\n' "$(ts)" "$*"; }

db() { docker exec -e MYSQL_PWD=outbox outbox-mysql mysql -uoutbox outbox -t -e "$1"; }

outbox_of() {
  db "SELECT id, aggregate_id, status, published_by, created_at, published_at,
             ROUND(TIMESTAMPDIFF(MICROSECOND, created_at, published_at) / 1000, 1) AS lag_ms
      FROM outbox_event_v3 WHERE aggregate_id = '$1'"
}

events_for() {
  docker exec outbox-kafka /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server localhost:9092 --topic "$TOPIC" --from-beginning \
    --property print.key=true --property key.separator=' | ' \
    --timeout-ms 8000 2>/dev/null | awk -F' [|] ' -v k="$1" '$1 == k'
}

create_order() {
  curl -s -w '\nHTTP %{http_code} (%{time_total}s)' -XPOST "$API" \
    -H 'content-type: application/json' -d "{\"productId\":$1,\"quantity\":1}"
}
order_id() { echo "$1" | head -1 | sed -E 's/.*"orderId":([0-9]+).*/\1/'; }
app_log() { docker logs --since "$since" outbox-app 2>&1 | grep -E "$1" | sed -E 's/^.*(outbox v3)/\1/'; }

# ---------------------------------------------------------------------------
step "0. 정상 상태: 주문 생성 -> 즉시 발행"
resp=$(create_order 400); echo "$resp"; ok_id=$(order_id "$resp")
sleep 1
outbox_of "$ok_id"

step "1. Kafka 네트워크 분리"
docker network disconnect "$NETWORK" outbox-kafka && info "outbox-kafka disconnected from $NETWORK"

step "2. 브로커에 닿지 않는 상태에서 주문 생성"
since=$(date -u '+%Y-%m-%dT%H:%M:%SZ')
resp=$(create_order 500); echo "$resp"; id=$(order_id "$resp")
info "DB orders:"
db "SELECT * FROM orders WHERE id = $id"
info "outbox_event_v3 (같은 트랜잭션으로 커밋):"
outbox_of "$id"

step "3. 분리 상태 ${DOWN_SECONDS}s 유지 -> 즉시 발행 실패, 폴백 재시도"
sleep "$DOWN_SECONDS"
app_log "outbox v3 immediate publish failed" | head -3
app_log "outbox v3 fallback failed" | head -3
info "폴백 재시도 횟수: $(app_log 'outbox v3 fallback failed' | wc -l)"
info "outbox_event_v3 (아직 PENDING):"
outbox_of "$id"

step "4. 네트워크 복구"
docker network connect --alias kafka "$NETWORK" outbox-kafka && info "outbox-kafka reconnected"
for _ in $(seq 1 30); do
  app_log "published by fallback: .*key=$id\$" | grep -q . && break
  sleep 2
done
app_log "published by fallback: .*key=$id\$"
info "outbox_event_v3:"
outbox_of "$id"
info "Kafka (key=$id):"
found=$(events_for "$id")
if [ -z "$found" ]; then info "(없음)"; else echo "$found"; fi

step "결과"
info "orderId=$ok_id : 정상 -> IMMEDIATE"
info "orderId=$id : 장애 -> DB O / Kafka $([ -z "$found" ] && echo X || echo "O ($(echo "$found" | wc -l)건)")"
