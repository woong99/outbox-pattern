# Outbox Pattern 실습 노트

주문 생성 시 DB 저장과 Kafka 이벤트 발행을 함께 해야 하는 상황에서, 방식별로 버전을 나눠 구현하고 문제를 재현·비교한다.

| 버전 | 엔드포인트 | 방식 |
|---|---|---|
| v1 | `POST /v1/orders` | DB 저장 + Kafka 직접 발행 (dual write) |
| v2 | `POST /v2/orders` | Transactional Outbox + 스케줄러 폴링 릴레이 |

## 실행 환경

- Spring Boot 4.2 / Kotlin / Java 25
- MySQL 8.4, Kafka 4.1 (KRaft 단일 노드), `docker-compose.yml`로 실행
- 토픽: `order.created` (파티션 1)

```bash
docker compose up -d --build
curl -XPOST localhost:8080/v1/orders -H 'content-type: application/json' -d '{"productId":1,"quantity":1}'
```

---

## v1. DB 저장 + Kafka 직접 발행

### 구현

`order/v1/OrderV1Service.kt`

```kotlin
@Transactional
fun create(productId: Long, quantity: Int): Order {
    // 1. 주문 저장 (DB)
    val order = orderRepository.save(Order(productId = productId, quantity = quantity))

    // 2. 다음 프로세스(배송/출고)를 위한 이벤트 발행 (Kafka)
    val event = OrderCreatedEvent(order.id, order.productId, order.quantity, order.createdAt)
    kafkaTemplate.send(ORDER_CREATED_TOPIC, order.id.toString(), jsonMapper.writeValueAsString(event))

    return order
}
```

겉보기엔 한 트랜잭션 안이지만 `@Transactional`은 **DB 트랜잭션만** 관리한다. Kafka 발행은 그 바깥에서 따로 일어나서, 두 저장소에 따로 쓰는 dual write가 된다. 두 쓰기를 원자적으로 묶을 방법이 없다.

### 문제점

#### 1. DB와 Kafka가 서로 어긋남

| 시나리오 | 결과 |
|---|---|
| A. Kafka 발행 성공 → DB 커밋 실패 (커밋 시 데드락, 커넥션 끊김, 발행 이후 로직의 예외 등) | 없는 주문의 이벤트가 나감 |
| B. DB 커밋 성공 → Kafka 발행 실패 | 주문은 있는데 이벤트가 없어 후속 처리(배송)가 시작되지 않음 |
| C. DB 커밋 직후 앱 크래시 | 프로듀서 버퍼에만 있던 메시지가 프로세스와 함께 사라짐 → B와 같은 결과 |

B가 특히 위험한 이유는 **아무도 모르기** 때문이다. `send()`는 비동기로 `CompletableFuture`를 돌려주는데 코드가 그 결과를 버린다. 그래서 발행이 실패해도 API는 201을 응답하고 DB는 커밋된다.

#### 2. 컨슈머가 커밋 전에 이벤트를 받음 (경쟁 상태)

`IDENTITY` 전략이라 `save()` 시점에 INSERT가 나가고 id가 생긴다. 하지만 커밋은 메서드가 끝난 뒤다. 그 사이 이벤트가 먼저 도착하면 컨슈머가 `orderId`로 조회해도 주문이 보이지 않는다.

#### 3. Kafka 장애가 DB 장애로 번짐

프로듀서에 토픽 메타데이터가 없을 때 브로커에 연결할 수 없으면, `send()`가 `max.block.ms`(기본 60초) 동안 블로킹된다. 그동안 DB 트랜잭션과 커넥션을 계속 잡고 있어서, 요청이 몰리면 커넥션 풀(HikariCP 기본 10개)이 바닥나고 Kafka와 무관한 API까지 멈춘다.

#### 4. 중복

- API: 클라이언트가 재시도하면 주문이 중복 생성된다. 멱등성 키가 없다.
- 컨슈머: 이벤트 전달은 at-least-once가 전제라 같은 이벤트가 여러 번 올 수 있다. 컨슈머가 멱등하게 처리해야 한다.

#### 5. 기타

- 입력 검증 없음: `quantity`가 0이나 음수여도 저장된다.
- `createdAt` 정밀도 불일치: 이벤트에는 나노초(`17:08:00.674817043`), DB에는 마이크로초(`17:08:00.674817`)로 들어간다. 오프셋 없는 `LocalDateTime`이라 다른 타임존에서 읽으면 해석이 모호하다.

### 재현: 커밋 후 Kafka 발행 실패 (시나리오 B)

- 스크립트: `scripts/repro/commit-then-kafka-fail.sh`
- 실행 로그: `docs/repro/commit-then-kafka-fail.log`

```bash
./scripts/repro/commit-then-kafka-fail.sh | tee docs/repro/commit-then-kafka-fail.log
```

#### 순서

1. 정상 상태에서 주문 1건을 생성한다. DB와 Kafka에 모두 반영되고, 프로듀서가 토픽 메타데이터를 캐시한다.
2. Kafka 컨테이너를 네트워크에서 분리한다 (`docker network disconnect`).
3. 주문을 생성한다. API는 201을 응답하고 DB에 커밋된다.
4. `delivery.timeout.ms`(기본 120초)가 지나면 프로듀서가 메시지를 버리고 에러 로그를 남긴다.
5. 네트워크를 복구한 뒤 토픽을 처음부터 읽는다. 해당 주문의 이벤트는 없다.

#### 결과

| orderId | Kafka 상태 | API | DB | Kafka |
|---|---|---|---|---|
| 15 | 정상 | 201 | O | O |
| 16 | 네트워크 분리 | **201** (0.005초) | **O (커밋)** | **X (유실)** |

17:31:44에 주문을 생성했고, 정확히 120초 뒤인 17:33:44에 앱 로그가 처음으로 실패를 알렸다. 이때는 이미 응답도 커밋도 끝난 뒤라 되돌릴 방법이 없다.

```
ERROR ... LoggingProducerListener : Exception thrown when sending a message with key='16' ...
org.apache.kafka.common.errors.TimeoutException: Expiring 1 record(s) for order.created-0:120001 ms has passed since batch creation.
```

#### 장애를 네트워크 분리로 만든 이유

같은 시나리오를 브로커를 죽이는 방식만 바꿔서 실행해 보니 결과가 달랐다. 이 차이 자체가 v1의 또 다른 문제를 보여 준다.

| 장애 방식 | 관찰된 v1 결과 | 해석 |
|---|---|---|
| `docker stop` | 1차: 201 → 커밋 → 120초 후 유실 / 2차: **60초 블로킹 → 500 → 롤백** | 연결이 즉시 끊기면 프로듀서가 rebootstrap하면서 메타데이터를 비운다. 이후 `send()`는 메타데이터를 기다리며 블로킹된다 (문제 3). `send()`와 연결 끊김 감지 중 어느 쪽이 먼저냐에 따라 결과가 갈린다 |
| `docker pause` | 프로듀서는 `Expiring ... no server response`로 **실패를 기록했지만, 메시지는 토픽에 도착** | 요청이 브로커 소켓 버퍼까지는 들어갔다가 재개 후 처리됐다. 앱은 실패로 알지만 실제로는 발행된 상태다 |
| `docker network disconnect` | 항상 201 → 커밋 → 120초 후 유실 | 연결이 끊긴 걸 바로 모르니 메타데이터가 유지되어 `send()`가 즉시 반환되고, 패킷은 브로커에 도달하지 않는다 |

> stop과 pause 결과는 실행 중에 관찰한 것이고, 로그 파일은 network disconnect 실행 결과로 덮어썼다.

### 정리

- v1은 DB 커밋과 Kafka 발행의 결과가 서로 다를 수 있고, 어긋나도 응답과 커밋이 끝난 뒤에야 로그로만 드러난다.
- 같은 장애라도 타이밍에 따라 결과가 달랐다: 유실, 60초 행 후 롤백, 실패로 기록됐는데 실제로는 발행.
- 근본 원인은 "주문 저장"과 "이벤트 발행 기록"이 하나의 원자적 단위가 아니라는 점이다. 이것을 해결하는 게 v2(Transactional Outbox)다.

---

## v2. Transactional Outbox + 스케줄러 폴링 릴레이

### 아이디어

Kafka에 바로 보내지 않고, **"보내야 할 이벤트"를 주문과 같은 DB 트랜잭션에 기록**한다. 실제 발행은 별도 릴레이가 나중에 처리한다.

```
[요청 트랜잭션]   orders INSERT + outbox_event(PENDING) INSERT  →  한 번에 COMMIT
                          ↓
[OutboxRelay, 1초마다]  PENDING 조회 → Kafka 발행 → 성공 시 PUBLISHED
                        실패 시 PENDING 유지 → 다음 주기에 재시도
```

두 저장소에 따로 쓰던 v1의 dual write가 **DB 한 곳에만 쓰는 것**으로 바뀐다. 주문과 이벤트 기록이 함께 커밋되거나 함께 롤백된다.

### 구현

`order/v2/OrderV2Service.kt`: Kafka 대신 outbox 테이블에 저장한다.

```kotlin
@Transactional
fun create(productId: Long, quantity: Int): Order {
    val order = orderRepository.save(Order(productId = productId, quantity = quantity))

    val event = OrderCreatedEvent(order.id, order.productId, order.quantity, order.createdAt)
    outboxEventRepository.save(
        OutboxEvent(
            aggregateType = "ORDER",
            aggregateId = order.id.toString(),
            topic = ORDER_CREATED_TOPIC,
            payload = jsonMapper.writeValueAsString(event),
        ),
    )
    return order
}
```

`outbox/OutboxEvent.kt`: `outbox_event` 테이블

| 컬럼 | 설명 |
|---|---|
| `id` | PK (AUTO_INCREMENT). 발행 순서 기준 |
| `aggregate_type`, `aggregate_id` | `ORDER`, 주문 id. `aggregate_id`를 Kafka key로 써서 같은 주문의 이벤트는 같은 파티션으로 간다 |
| `topic`, `payload` | 발행할 토픽, JSON 본문 |
| `status` | `PENDING` / `PUBLISHED` |
| `created_at`, `published_at` | 생성 시각, 발행 시각 |

인덱스: `(status, id)`. 릴레이가 PENDING을 id 순서로 조회할 때 쓴다.

`outbox/OutboxRelay.kt`: 폴링 퍼블리셔

```kotlin
@Scheduled(fixedDelayString = "\${outbox.relay.fixed-delay-ms:1000}")
fun relay() {
    val events = outboxEventRepository.findTop100ByStatusOrderByIdAsc(OutboxStatus.PENDING)

    for (event in events) {
        try {
            kafkaTemplate.send(event.topic, event.aggregateId, event.payload).get()  // ack까지 동기 확인
        } catch (e: Exception) {
            log.warn("outbox relay failed, retry next tick: ...")
            return                                    // 순서 유지를 위해 여기서 멈추고 다음 주기에 재시도
        }
        event.markPublished()
        outboxEventRepository.save(event)
    }
}
```

- **ack를 확인한 뒤에만 PUBLISHED로 바꾼다.** v1처럼 Future를 버리지 않는다.
- **실패하면 그 자리에서 멈춘다.** 뒤 이벤트가 앞 이벤트를 추월하지 않게 하기 위해서다.
- **릴레이는 전용 KafkaTemplate을 쓴다.** `max.block.ms`, `request.timeout.ms`는 5초, `delivery.timeout.ms`는 10초다.
  - 기본값이면 장애 시 이벤트 한 건에 최대 2분씩 묶인다.
  - 그 사이 버퍼에 남은 메시지가 늦게 전달되면 재시도한 메시지와 중복된다.
  - v1이 쓰는 전역 설정은 건드리지 않았다.

### 재현: v1과 같은 장애에서 복구됨

- 스크립트: `scripts/repro/outbox-scheduler-recovery.sh`
- 실행 로그: `docs/repro/outbox-scheduler-recovery.log`

v1 재현과 같은 방식으로 장애를 냈다 (Kafka 네트워크 분리).

| 시각 | 상황 | orders | outbox_event | Kafka |
|---|---|---|---|---|
| 17:34:07 | 네트워크 분리 후 주문 생성 → 201 | 18번 O | `PENDING` | X |
| ~17:34:27 | 분리 상태 20초 유지. 릴레이 3회 실패 (`Send failed`) | O | `PENDING` | X |
| 17:34:27 | 네트워크 복구 | O | `PENDING` | X |
| 17:34:35 | 릴레이가 다음 주기에 발행 | O | **`PUBLISHED`** | **O (1건)** |

v1에서는 같은 장애로 이벤트가 유실됐다. v2에서는 DB에 남아 있던 PENDING 덕분에 장애가 풀리자 발행됐고 중복도 없었다. 커밋 직후 앱이 죽어도(v1의 시나리오 C) 보낼 목록이 메모리가 아니라 DB에 있으므로, 재시작하면 릴레이가 PENDING부터 다시 처리한다.

### v1 대비 바뀐 성질

| | v1 | v2 |
|---|---|---|
| DB와 이벤트 기록의 일관성 | 깨질 수 있음 | 항상 같이 커밋/롤백 |
| Kafka 장애 시 | 유실, 60초 블로킹, 판단 불일치 | PENDING으로 남았다가 복구 후 발행 |
| 요청 경로가 Kafka에 의존 | 의존함 (장애가 API로 번짐) | 의존하지 않음 (DB만 씀) |
| 발행 시점 | 즉시 | **결국에는 발행** (eventual consistency. 정상 시 최대 폴링 주기만큼 지연) |
| 전달 보장 | 없음 (유실 가능) | **at-least-once** (중복 가능) |

"유실될 수 있음"을 "늦거나 중복될 수 있음"으로 바꾼다. 중복은 컨슈머를 멱등하게 만들어 해결할 수 있지만, 유실은 사후에 되찾을 방법이 없다.

### 단점

#### 1. 처리량 한계: 트래픽이 많으면 계속 밀린다

릴레이 한 대가 처리할 수 있는 양에 상한이 있다. 들어오는 이벤트가 그보다 많으면 PENDING이 끝없이 쌓이고 발행 지연이 계속 늘어난다.

- 스크립트: `scripts/load/v2-backlog.sh` (k6 `constant-arrival-rate`로 부하를 걸면서 5초마다 outbox 상태 측정)
- 실행 로그: `docs/repro/v2-backlog.log`

```bash
RATE=200 DURATION=60s ./scripts/load/v2-backlog.sh | tee docs/repro/v2-backlog.log
```

**결과: `POST /v2/orders`에 200 req/s × 60초 = 12,000건**

| 경과 | 생성 | 발행 | PENDING | 발행 지연 (가장 오래된 PENDING의 나이) |
|---|---|---|---|---|
| 10초 | 2,001 | 538 | 1,463 | 7.3초 |
| 30초 | 6,050 | 1,766 | 4,284 | 21.4초 |
| **60초 (부하 종료)** | 12,000 | 3,637 | **8,363** | 42.4초 |
| 120초 | 12,000 | 7,260 | 4,740 | 85.0초 |
| 197초 | 12,000 | 11,864 | 136 | **137.9초** |
| 203초 | 12,000 | 12,000 | 0 | 전부 발행 |

- **API는 멀쩡했다.** 12,000건 모두 201이었고 평균 1.48ms, p99 2.8ms다. 응답 시간만 봐서는 이벤트가 밀리는 걸 알 수 없으므로, outbox 적체량과 발행 지연을 따로 모니터링해야 한다.
- **릴레이 처리량은 부하와 상관없이 초당 약 60건으로 고정**됐다. 초당 200건이 들어오고 60건이 빠지니, PENDING이 초당 약 140건씩 선형으로 늘었다.
- **부하가 끝난 뒤에도 지연은 계속 늘었다.** 먼저 들어온 이벤트부터 처리하는 구조라 남은 이벤트의 대기 시간이 계속 쌓인다. 마지막 이벤트는 주문 후 약 138초 뒤에 발행됐고, backlog를 다 비우는 데 부하 종료 후 142초가 걸렸다.
- 비교: 20 req/s에서는 PENDING이 거의 쌓이지 않았고 지연도 1초 이내였다. 처리량 한계를 넘는 순간부터 무너진다.

**초당 약 60건에서 막히는 이유**

```
한 주기 = 100건 처리(약 0.6초) + 고정 대기 1초 ≈ 1.6초  →  100 / 1.6 ≈ 62건/s
```

| 병목 | 원인 | 개선 방향 |
|---|---|---|
| 고정 대기 | `fixedDelay`: 밀려 있어도 100건마다 1초를 쉰다 | 배치가 꽉 차서 나오면 쉬지 않고 다음 배치를 처리 (backlog를 다 비울 때까지) |
| 한 건씩 동기 전송 | `send().get()`: 건마다 Kafka 응답을 기다려 프로듀서 배치 전송이 안 된다 | 배치 전체를 비동기로 보낸 뒤 Future를 한꺼번에 대기 |
| 한 건씩 UPDATE | 100건이면 UPDATE 100번 | `UPDATE ... WHERE id IN (...)` 한 번으로 묶기 |
| 단일 스레드, 단일 인스턴스 | 수평 확장이 안 된다 | 아래 2번 참고 |

#### 2. 인스턴스를 늘리면 중복 발행

릴레이를 여러 인스턴스에서 돌리면 같은 PENDING 행을 동시에 읽어 같은 이벤트를 여러 번 보낸다. 처리량을 늘리려고 인스턴스를 추가하면 바로 이 문제가 생긴다. `SELECT ... FOR UPDATE SKIP LOCKED`로 행을 나눠 갖거나, ShedLock 같은 분산 락으로 한 인스턴스만 돌게 해야 한다. 다만 SKIP LOCKED로 나눠 가지면 인스턴스 간 발행 순서가 섞이므로, 순서가 필요하면 `aggregate_id` 해시 등으로 담당 구간을 나눠야 한다.

#### 3. at-least-once: 중복은 피할 수 없다

- Kafka 발행은 성공했는데 PUBLISHED로 바꾸기 전에 앱이 죽으면, 다음 주기에 다시 발행된다.
- 실제로는 브로커에 도착했는데 타임아웃으로 실패라고 판단하면 재시도분이 중복된다. v1 재현에서 본 `docker pause` 케이스가 이렇다.
- Kafka의 idempotent producer는 한 프로듀서 세션 안의 재시도만 막는다. 앱 재시작 후 같은 행을 다시 보내는 건 막지 못한다.
- 컨슈머 쪽 리밸런싱으로도 재처리가 생기므로, 결국 **컨슈머를 멱등하게 만드는 것이 전제**다. 이를 위해 이벤트마다 고유 `eventId`를 실어 보내는 게 좋다. 현재 payload에는 없다.

#### 4. 한 건 실패가 전체를 막음 (head-of-line blocking)

순서를 지키려고 실패 지점에서 멈추기 때문에, 계속 실패하는 이벤트가 하나 있으면(예: 메시지 크기 초과) 그 뒤 이벤트 전체가 영원히 발행되지 않는다. 재시도 횟수를 제한하고 `FAILED`로 빼거나, 순서를 aggregate 단위로만 보장하도록 바꿔야 한다.

#### 5. outbox 테이블이 계속 커짐

PUBLISHED 행이 지워지지 않고 쌓여서 테이블과 인덱스가 커진다. 발행 후 바로 삭제하거나 주기적으로 정리(보관 기간이 지난 PUBLISHED 삭제 등)해야 한다.

#### 6. 폴링 자체의 비용

- 이벤트가 없어도 주기마다 조회가 나가고, 이벤트마다 INSERT + UPDATE가 같은 운영 DB에 추가된다.
- 폴링 주기를 줄이면 지연은 줄지만 DB 부하가 늘어나는 줄다리기가 있다.
- 트래픽이 매우 크면 테이블을 폴링하지 않고 binlog를 읽는 CDC(Debezium) 방식을 쓴다.

### 정리

- v2는 주문과 이벤트 기록을 한 트랜잭션에 묶어 **유실을 없앴다**. Kafka 장애가 API로 번지지도 않는다.
- 대가로 **발행은 즉시가 아니라 결국에는 일어나고, 중복될 수 있다**(at-least-once).
- 스케줄러 폴링 방식은 구현이 단순한 대신 **처리량 상한이 낮다.** 이번 측정에서는 초당 약 60건이었고, 이를 넘는 트래픽에서는 발행 지연이 계속 늘었다. 확장하려면 배치/비동기 개선, 다중 인스턴스 처리(SKIP LOCKED), 또는 CDC가 필요하다.
