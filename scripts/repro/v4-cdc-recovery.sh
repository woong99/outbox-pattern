#!/usr/bin/env bash
# 시나리오 (v4: POST /v4/orders, outbox + CDC(Debezium))
#
# A. Kafka 네트워크 분리 (v1~v3 재현과 같은 장애)
#    주문 생성 -> API 201, outbox_event_v4 INSERT 커밋 -> 커넥터는 Kafka 에 못 씀
#    -> 네트워크 복구 후 커넥터가 binlog 위치부터 이어서 발행
# B. Kafka Connect(커넥터) 자체 중지 (CDC 에서 새로 생긴 장애 지점)
#    주문 생성 -> API 201 (앱은 Connect 와 무관) -> Connect 재기동 후 저장된 binlog offset 부터 이어서 발행
#
# 사용법: ./scripts/repro/v4-cdc-recovery.sh | tee docs/repro/v4-cdc-recovery.log
set -uo pipefail

API=http://localhost:8080/v4/orders
TOPIC=order.created
NETWORK=outbox-pattern_default
DOWN_SECONDS=${DOWN_SECONDS:-20}

ts()   { date '+%H:%M:%S'; }
step() { printf '\n[%s] ===== %s =====\n' "$(ts)" "$*"; }
info() { printf '[%s] %s\n' "$(ts)" "$*"; }

db() { docker exec -e MYSQL_PWD=outbox outbox-mysql mysql -uoutbox outbox -t -e "$1"; }
outbox_of() { db "SELECT id, aggregate_id, type, created_at FROM outbox_event_v4 WHERE aggregate_id = '$1'"; }

# key == orderId 인 메시지를 "레코드 timestamp | key | value" 로 출력
# (레코드 timestamp = Connect 가 레코드를 만든 시각. 브로커에 실제로 기록된 시각이 아니다)
events_for() {
  docker exec outbox-kafka /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server localhost:9092 --topic "$TOPIC" --from-beginning \
    --property print.key=true --property print.timestamp=true --property key.separator=' | ' \
    --timeout-ms 8000 2>/dev/null \
    | awk -F' [|] ' -v k="$1" '$2 == k { sub(/^CreateTime:/, "", $1); printf "%s.%03d | %s | %s\n", strftime("%H:%M:%S", int($1 / 1000)), $1 % 1000, $2, $3 }'
}

create_order() {
  curl -s -w '\nHTTP %{http_code} (%{time_total}s)' -XPOST "$API" \
    -H 'content-type: application/json' -d "{\"productId\":$1,\"quantity\":1}"
}
order_id() { echo "$1" | head -1 | sed -E 's/.*"orderId":([0-9]+).*/\1/'; }
connector_state() { curl -s localhost:8083/connectors/outbox-v4/status | sed -E 's/.*"tasks":\[\{"id":0,"state":"([A-Z]+)".*/task=\1/'; }

wait_found() {
  for _ in $(seq 1 30); do
    found=$(events_for "$1"); [ -n "$found" ] && return 0; sleep 2
  done
  return 1
}

# ---------------------------------------------------------------------------
step "0. 정상 상태"
info "connector: $(connector_state)"
resp=$(create_order 600); echo "$resp"; ok_id=$(order_id "$resp")
outbox_of "$ok_id"
wait_found "$ok_id"; info "Kafka (레코드 timestamp | key | value):"; echo "$found"

# ---------------------------------------------------------------------------
step "A-1. Kafka 네트워크 분리"
docker network disconnect "$NETWORK" outbox-kafka && info "outbox-kafka disconnected from $NETWORK"

step "A-2. 브로커에 닿지 않는 상태에서 주문 생성"
resp=$(create_order 700); echo "$resp"; a_id=$(order_id "$resp")
info "outbox_event_v4 (커밋됨):"
outbox_of "$a_id"

step "A-3. 분리 상태 ${DOWN_SECONDS}s 유지"
sleep "$DOWN_SECONDS"
info "connector: $(connector_state)"

step "A-4. 네트워크 복구"
docker network connect --alias kafka "$NETWORK" outbox-kafka && info "outbox-kafka reconnected"
if wait_found "$a_id"; then info "Kafka (레코드 timestamp | key | value):"; echo "$found"; else info "(없음)"; fi
a_found=$found
info "connector: $(connector_state)"

# ---------------------------------------------------------------------------
step "B-1. Kafka Connect 중지"
docker stop outbox-connect >/dev/null && info "outbox-connect stopped"

step "B-2. Connect 가 없는 상태에서 주문 생성 (3건)"
b_ids=()
for p in 801 802 803; do
  resp=$(create_order $p); echo "$resp" | tr '\n' ' '; echo; b_ids+=("$(order_id "$resp")")
done
info "outbox_event_v4 (커밋됨):"
db "SELECT id, aggregate_id, type, created_at FROM outbox_event_v4 WHERE aggregate_id IN ($(IFS=,; echo "${b_ids[*]}"))"

step "B-3. ${DOWN_SECONDS}s 대기 -> 토픽에 아직 없음"
sleep "$DOWN_SECONDS"
info "Kafka (key=${b_ids[0]}): $(events_for "${b_ids[0]}" | wc -l)건"

step "B-4. Connect 재기동"
docker start outbox-connect >/dev/null && info "outbox-connect started"
for _ in $(seq 1 60); do [ "$(connector_state)" = "task=RUNNING" ] && break; sleep 2; done
info "connector: $(connector_state)"
b_total=0
for id in "${b_ids[@]}"; do
  if wait_found "$id"; then echo "$found"; b_total=$((b_total + $(echo "$found" | wc -l))); else info "key=$id (없음)"; fi
done

# ---------------------------------------------------------------------------
step "결과"
info "orderId=$ok_id : 정상 -> Kafka O"
info "orderId=$a_id : Kafka 네트워크 분리 -> Kafka $([ -z "$a_found" ] && echo X || echo "O ($(echo "$a_found" | wc -l)건)")"
info "orderId=${b_ids[*]} : Connect 중지 -> Kafka ${b_total}건 / 기대 ${#b_ids[@]}건"
