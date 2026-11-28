#!/usr/bin/env bash
# v3(outbox + AFTER_COMMIT 즉시 발행 + 폴백)에 v2 와 같은 부하를 넣어 outbox 가 밀리는지 측정한다.
#
# - k6 로 POST /v3/orders 에 RATE req/s 를 DURATION 동안 전송
# - SAMPLE_SEC 마다 outbox_event_v3 를 조회: 누적 생성 / 누적 발행 / PENDING / 구간 발행률 / 발행 지연(가장 오래된 PENDING 의 나이)
# - 부하 종료 후 PENDING 이 0 이 될 때까지 계속 측정
#
# 사용법: RATE=200 DURATION=60s ./scripts/load/v3-backlog.sh | tee docs/repro/v3-backlog.log
set -uo pipefail
cd "$(dirname "$0")"

RATE=${RATE:-200}
DURATION=${DURATION:-60s}
SAMPLE_SEC=${SAMPLE_SEC:-5}
MAX_DRAIN_SEC=${MAX_DRAIN_SEC:-900}

db() { docker exec -e MYSQL_PWD=outbox outbox-mysql mysql -uoutbox outbox -N -B -e "$1"; }

base_id=$(db "SELECT COALESCE(MAX(id), 0) FROM outbox_event_v3")
stats() {
  db "SELECT COUNT(*),
             COALESCE(SUM(status = 'PUBLISHED'), 0),
             COALESCE(SUM(status = 'PENDING'), 0),
             COALESCE(ROUND(TIMESTAMPDIFF(MICROSECOND, MIN(CASE WHEN status = 'PENDING' THEN created_at END), NOW(6)) / 1e6, 1), 0)
      FROM outbox_event_v3 WHERE id > $base_id"
}

echo "# RATE=${RATE}/s DURATION=${DURATION} immediate=AFTER_COMMIT async (8 threads), fallback=fixedDelay 1000ms grace 5s"
echo "# start $(date '+%F %T'), outbox_event_v3 id > $base_id"

k6_out=$(mktemp)
docker run --rm -i --network host -e RATE="$RATE" -e DURATION="$DURATION" \
  grafana/k6:2.3.0 run --quiet - < v3-orders.js > "$k6_out" 2>&1 &
k6_pid=$!

printf '\n%-8s %7s %8s %9s %8s %10s %10s\n' time elapsed created published pending 'pub/s' 'lag(s)'
start=$(date +%s); prev_pub=0; prev_t=$start; load_done=0; load_end=0
while :; do
  sleep "$SAMPLE_SEC"
  now=$(date +%s)
  read -r created published pending lag <<<"$(stats)"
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
echo "# 발행 경로별 건수 / 생성->발행 지연(ms)"
docker exec -e MYSQL_PWD=outbox outbox-mysql mysql -uoutbox outbox -t -e "
  SELECT published_by, COUNT(*) AS cnt,
         ROUND(AVG(TIMESTAMPDIFF(MICROSECOND, created_at, published_at)) / 1000, 1) AS avg_ms,
         ROUND(MAX(TIMESTAMPDIFF(MICROSECOND, created_at, published_at)) / 1000, 1) AS max_ms
  FROM outbox_event_v3 WHERE id > $base_id GROUP BY published_by"
