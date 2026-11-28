#!/usr/bin/env bash
# v4 CDC 커넥터 등록 (멱등). docker compose up 이후, 앱이 outbox_event_v4 테이블을 만든 뒤 실행한다.
#
# 1) MySQL 에 Debezium 용 계정 생성 (binlog 읽기 권한)
# 2) Kafka Connect REST API 로 커넥터 설정을 PUT (없으면 생성, 있으면 갱신)
set -euo pipefail
cd "$(dirname "$0")"

CONNECT=${CONNECT:-http://localhost:8083}

docker exec -i -e MYSQL_PWD=root outbox-mysql mysql -uroot <<'SQL'
CREATE USER IF NOT EXISTS 'debezium'@'%' IDENTIFIED BY 'debezium';
GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'debezium'@'%';
FLUSH PRIVILEGES;
SQL
echo "debezium user ready"

for _ in $(seq 1 60); do curl -sf "$CONNECT/connectors" >/dev/null && break; sleep 2; done

curl -sf -X PUT -H 'Content-Type: application/json' \
  --data @outbox-v4-connector.json "$CONNECT/connectors/outbox-v4/config" >/dev/null
echo "connector outbox-v4 registered"

sleep 5
curl -s "$CONNECT/connectors/outbox-v4/status"; echo
