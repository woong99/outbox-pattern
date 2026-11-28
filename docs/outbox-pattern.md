# Outbox Pattern 실습 노트

주문 생성 시 DB 저장과 Kafka 이벤트 발행을 함께 해야 하는 상황에서, 방식별로 버전을 나눠 구현하고 문제를 재현·비교한다.

| 버전 | 엔드포인트 | 방식 |
|---|---|---|
| v1 | `POST /v1/orders` | DB 저장 + Kafka 직접 발행 (dual write) |
| v2 | `POST /v2/orders` | Transactional Outbox + 스케줄러 폴링 릴레이 |
| v3 | `POST /v3/orders` | Transactional Outbox + 커밋 직후 즉시 발행(AFTER_COMMIT) + 실패분 폴백 스케줄러 |
| v4 | `POST /v4/orders` | Transactional Outbox + CDC (Debezium이 MySQL binlog를 읽어 발행) |

## 한눈에 보는 비교

같은 장애(Kafka 네트워크 분리)와 같은 부하(`POST /vN/orders`에 200 req/s × 60초 = 12,000건)를 각 버전에 걸어 본 결과다. 자세한 내용은 버전별 섹션에 있다.

| | v1 직접 발행 | v2 폴링 | v3 즉시 발행 + 폴백 | v4 CDC |
|---|---|---|---|---|
| **브로커 장애 시** | **유실** (201 응답, 커밋 후 120초 뒤 메시지 폐기) | 복구 후 발행 | 복구 후 폴백이 발행 | 복구 후 발행 (**중복 2건** 재현) |
| **DB와 이벤트의 일관성** | 깨질 수 있음 | 항상 같이 커밋 | 항상 같이 커밋 | 항상 같이 커밋 |
| **Kafka 장애가 API로 번짐** | 번짐 (최대 60초 블로킹) | 안 번짐 | 안 번짐 | 안 번짐 |
| **부하 시 적체** | - | **8,363건까지 쌓임, 소진에 142초** | 최대 2건 | 없음 |
| **발행 지연** | 즉시 (실패는 모름) | 정상 시 최대 1초, 부하 시 최대 137.9초 | 평균 4.5ms / 최대 13.1ms | 평균 1.2ms / 최대 9ms (측정 기준 다름) |
| **처리량을 정하는 것** | - | 릴레이 1대의 폴링 속도 (초당 약 60건) | 즉시 발행 스레드 수 (장애 복구 시에는 폴백 속도) | 커넥터 작업 1개의 binlog 읽기 속도 |
| **발행 순서** | - | id 순서 | **보장 안 됨** | binlog(커밋) 순서 |
| **전달 보장** | 없음 (유실 가능) | at-least-once | at-least-once (중복 더 잦음) | at-least-once |
| **앱 코드** | 가장 단순 (하지만 틀림) | outbox + 릴레이 | outbox + 즉시 발행 + 폴백 | **outbox INSERT만** |
| **추가 인프라** | 없음 | 없음 | 없음 | Kafka Connect + Debezium |
| **새로 생기는 장애 지점** | - | 릴레이 | 즉시 발행 스레드풀, 폴백 | **Connect가 죽으면 발행 전체 정지** (앱은 정상 응답) |

### 핵심 정리

- **v1 → v2**: outbox는 "이벤트 유실"을 "늦거나 중복될 수 있음"으로 바꾼다. 유실은 사후에 되찾을 수 없지만, 지연과 중복은 다룰 수 있다.
- **중복은 어떤 방식이든 생긴다.** v4 CDC에서도 실제로 재현됐다. 발행하는 일과 "어디까지 보냈는지" 기록하는 일이 원자적이지 않기 때문이다. **컨슈머 멱등성은 전제다.**
- **v2 → v3**: 처리량과 지연을 얻는 대신 발행 순서를 잃는다. 장애에서 복구하는 속도는 여전히 폴링이 정한다.
- **v3 → v4**: 순서, 처리량, 단순한 앱 코드를 모두 얻는 대신, 인프라와 운영 부담(Connect, binlog 설정, 커넥터 모니터링)을 진다.

### 언제 무엇을 고르나

| 상황 | 추천 |
|---|---|
| 트래픽이 적고 단순함이 최우선 | v2 (폴링) |
| 트래픽이 보통이고 순서가 중요하지 않으며, 인프라를 늘리고 싶지 않음 | **v3** (즉시 발행 + 폴백) |
| aggregate 단위 순서가 필요하지만 CDC 인프라는 부담 | v2 개선판 (배치·비동기 전송, aggregate 단위로 순서 유지) |
| 대규모 트래픽, 순서 필요, 또는 Kafka Connect를 이미 운영 중 | **v4** (CDC) |
| 어떤 경우든 | v1은 쓰지 않는다. 컨슈머는 멱등하게 만든다 |

---

## 실행 환경

- Spring Boot 4.2 / Kotlin / Java 25
- MySQL 8.4, Kafka 4.1 (KRaft 단일 노드), `docker-compose.yml`로 실행
- (v4) Kafka Connect + Debezium 3.6.3 (`quay.io/debezium/connect:3.6.3.Final`)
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

---

## v3. Outbox + 커밋 직후 즉시 발행 + 폴백 스케줄러

### 아이디어

v2의 outbox 저장은 그대로 두고, 발행 경로를 둘로 나눈다.

- **평소**: 커밋 직후 바로 보낸다. 폴링 주기를 기다리지 않는다.
- **즉시 발행이 실패했을 때만**: v2처럼 스케줄러가 PENDING을 주워서 보낸다.

```
[요청 트랜잭션]  orders INSERT + outbox_event_v3(PENDING) INSERT + 스프링 이벤트 발행 → COMMIT
                         ↓ AFTER_COMMIT
[즉시 발행, 전용 스레드 8개]  Kafka 발행 → 성공 시 PUBLISHED (published_by = IMMEDIATE)
                             실패 / 큐 포화 / 앱 크래시 → PENDING 그대로
                         ↓
[폴백 스케줄러, 1초마다]  생성 후 5초 지난 PENDING → 발행 → PUBLISHED (published_by = FALLBACK)
```

이벤트 기록이 주문과 같은 트랜잭션에 있다는 점은 v2와 같다. 그래서 유실이 없다는 성질은 그대로 유지되고, 바뀌는 건 발행 시점이다.

### 구현

v1, v2 코드는 건드리지 않고 `order/v3`, `outbox/v3`에만 추가했다. 테이블도 `outbox_event_v3`로 분리했다. 같은 테이블을 쓰면 v2 릴레이가 v3 행까지 1초마다 집어 가서 즉시 발행과 경쟁하기 때문이다.

`order/v3/OrderV3Service.kt`

```kotlin
@Transactional
fun create(productId: Long, quantity: Int): Order {
    val order = orderRepository.save(Order(productId = productId, quantity = quantity))

    val event = OrderCreatedEvent(order.id, order.productId, order.quantity, order.createdAt)
    val outbox = outboxEventV3Repository.save(OutboxEventV3(/* v2와 동일 */))

    // 커밋되면 즉시 발행하도록 알림 -> OutboxV3ImmediatePublisher (AFTER_COMMIT)
    eventPublisher.publishEvent(OutboxV3SavedEvent(outbox.id, outbox.topic, outbox.aggregateId, outbox.payload))
    return order
}
```

`outbox/v3/OutboxV3ImmediatePublisher.kt`: 즉시 발행

```kotlin
@TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
fun onCommitted(event: OutboxV3SavedEvent) {
    try {
        executor.execute { publish(event) }          // 요청 스레드를 붙잡지 않도록 전용 스레드풀로
    } catch (e: RejectedExecutionException) {
        log.warn("... queue full, leave to fallback")  // 던지면 이미 커밋된 요청이 500이 된다
    }
}

private fun publish(event: OutboxV3SavedEvent) {
    try {
        outboxV3KafkaSender.sendAndWait(event.topic, event.key, event.payload)
    } catch (e: Exception) {
        log.warn("... immediate publish failed, leave to fallback")
        return
    }
    if (outboxEventV3Repository.markPublished(event.outboxId, PublishedBy.IMMEDIATE) == 0) {
        log.warn("... already published by fallback (duplicate send)")
    }
}
```

- **`AFTER_COMMIT`**: 트랜잭션이 실제로 커밋됐을 때만 실행된다. 롤백되면 보내지 않으므로, v1의 "없는 주문 이벤트"(시나리오 A)가 생기지 않는다.
- **비동기 처리**: AFTER_COMMIT 리스너는 기본적으로 요청 스레드에서 동기로 돈다. 그대로 보내면 Kafka 장애가 다시 API 응답 지연으로 번지므로(v1의 문제 3), 전용 스레드풀(8개, 큐 10,000)로 넘긴다.
- **리스너에서 예외를 던지지 않는다**: 이미 커밋된 뒤라 예외가 나면 저장은 됐는데 응답만 500이 된다. 실패는 전부 삼키고 폴백에 맡긴다.
- **스레드풀은 빈으로 등록하지 않는다**: `Executor` 빈을 추가하면 Spring Boot 기본 `applicationTaskExecutor` 자동 구성이 물러날 수 있어서, 컴포넌트 안에서만 쓴다.

`outbox/v3/OutboxV3FallbackRelay.kt`: 폴백 스케줄러

```kotlin
@Scheduled(fixedDelayString = "\${outbox.v3.fallback.fixed-delay-ms:1000}")
fun relay() {
    val threshold = LocalDateTime.now().minusNanos(graceMs * 1_000_000)   // grace-ms = 5000
    val events = outboxEventV3Repository.findTop100ByStatusAndCreatedAtBeforeOrderByIdAsc(PENDING, threshold)
    for (event in events) {
        try { outboxV3KafkaSender.sendAndWait(...) } catch (e: Exception) { return }   // 다음 주기에 재시도
        outboxEventV3Repository.markPublished(event.id, PublishedBy.FALLBACK)
    }
}
```

- **5초 유예(grace)**: 즉시 발행이 아직 처리 중인 행을 폴백이 동시에 집어 중복으로 보내는 일을 줄인다.
- **`markPublished`**: `WHERE status = 'PENDING'` 조건으로만 업데이트한다. 두 경로가 같은 행을 둘 다 보냈다면 나중에 온 쪽은 0건이 갱신되고 "duplicate send" 로그를 남긴다. `published_by` 컬럼으로 어느 경로가 발행했는지 남는다.

설정 (`application.yaml`)

```yaml
outbox:
  v3:
    immediate:
      threads: 8
      queue-capacity: 10000
    fallback:
      fixed-delay-ms: 1000
      grace-ms: 5000
```

### 재현: 장애 시 폴백으로 복구

- 스크립트: `scripts/repro/v3-immediate-fallback-recovery.sh`
- 실행 로그: `docs/repro/v3-immediate-fallback-recovery.log`

v1, v2와 같은 장애(Kafka 네트워크 분리)를 냈다.

| 시각 | 상황 | outbox_event_v3 | Kafka |
|---|---|---|---|
| 17:53:27 | 정상 상태에서 주문 (12225) | `PUBLISHED / IMMEDIATE`, 생성부터 발행까지 **8.5ms** | O |
| 17:53:28 | 네트워크 분리 후 주문 (12226) → 201 | `PENDING` | X |
| ~17:53:48 | 분리 20초 유지. 즉시 발행 실패 1회, 폴백 실패 2회 | `PENDING` | X |
| 17:53:49 | 네트워크 복구 | `PENDING` | X |
| 17:53:52 | 폴백이 발행 | **`PUBLISHED / FALLBACK`** (지연 23.8초) | **O (1건)** |

즉시 발행이 실패해도 행이 PENDING으로 남아 있어서, 장애가 풀리자 폴백이 보냈다. 중복은 없었다.

### 부하 테스트: v2와 같은 조건

- 스크립트: `scripts/load/v3-backlog.sh` (v2 스크립트와 같은 측정에 발행 경로별 집계 추가)
- 실행 로그: `docs/repro/v3-backlog.log`

```bash
RATE=200 DURATION=60s ./scripts/load/v3-backlog.sh | tee docs/repro/v3-backlog.log
```

**결과: `POST /v3/orders`에 200 req/s × 60초 = 12,000건**

| 경과 | 생성 | 발행 | PENDING | 발행 지연 |
|---|---|---|---|---|
| 10초 | 2,003 | 2,001 | 2 | 0초 |
| 30초 | 6,048 | 6,047 | 1 | 0초 |
| 60초 (부하 종료) | 12,000 | 12,000 | 0 | 0초 |

| 발행 경로 | 건수 | 평균 지연 | 최대 지연 |
|---|---|---|---|
| IMMEDIATE | 12,000 | 4.5ms | 13.1ms |
| FALLBACK | 0 | - | - |

**v2와 비교**

| | v2 (폴링만) | v3 (즉시 발행 + 폴백) |
|---|---|---|
| 발행 처리량 | 초당 약 60건 (고정) | **초당 약 200건** (유입량과 같음) |
| PENDING 최대 | 8,363 | **2** |
| 최대 발행 지연 | 137.9초 | **13.1ms** |
| 부하 종료 후 소진 시간 | 142초 | **0초** |
| API 응답 (평균 / p99) | 1.48ms / 2.8ms | 1.55ms / 3.42ms |

v2는 단일 스레드가 폴링 주기마다 몰아서 처리했다. v3는 커밋마다 바로 8개 스레드로 나눠 보내니 유입 속도를 그대로 따라간다. API 응답 시간에는 거의 영향이 없었다.

### v2 대비 바뀐 성질

| | v2 | v3 |
|---|---|---|
| 유실 | 없음 | 없음 (같은 outbox 구조) |
| 정상 시 발행 지연 | 최대 폴링 주기 (1초) | 수 ms |
| 처리량 | 릴레이 한 대의 폴링 속도에 묶임 | 즉시 발행 스레드풀 크기만큼 병렬 |
| 발행 순서 | id 순서 유지 (실패하면 멈춤) | **보장 안 됨** |
| 중복 가능성 | 발행 후 상태 저장 전에 크래시하는 경우 등 | 그 경우 + **즉시 발행과 폴백이 겹치는 경우** |

### 단점

#### 1. 장애가 길어지면 결국 폴링의 한계로 돌아간다 (추정, 미측정)

부하 중에 Kafka가 죽으면 이렇게 될 것으로 본다.

- 즉시 발행 스레드가 건마다 최대 10초(`delivery.timeout.ms`)씩 묶인다.
- 스레드 8개로는 금방 감당이 안 돼 큐가 차고, 대부분 폴백으로 넘어간다.
- 폴백은 v2와 같은 구조(1초 대기, 100건, 한 건씩 동기)라서 복구 후 쌓인 걸 초당 약 60건으로만 비운다.

즉 평상시 성능은 즉시 발행이, **장애 복구 속도는 폴백이** 정한다. 폴백도 v2 단점 1번의 개선(쉬지 않고 비우기, 배치 비동기 전송, 일괄 UPDATE)이 필요하다. 이 시나리오(부하 중 장애 후 복구)는 아직 측정하지 않았다.

#### 2. 중복이 v2보다 잦다

- 즉시 발행이 5초(grace) 넘게 걸리면, 폴백도 같은 행을 PENDING으로 보고 보낸다.
- 즉시 발행 경로의 "발행 성공 → `markPublished` 전 크래시"도 v2처럼 남는다.
- `markPublished`의 `WHERE status = 'PENDING'` 조건은 DB 기록만 하나로 맞춰 줄 뿐, **Kafka에 두 번 나간 것은 막지 못한다**. 컨슈머 멱등성이 v2보다 더 중요하다.

#### 3. 발행 순서가 보장되지 않는다

순서가 깨지는 건 **커밋 이후 발행 단계**에서다. 커밋 전 요청 순서와는 상관없다.

- 서로 다른 주문 A와 B는 원래 둘 사이에 지켜야 할 순서가 없다. 요청이 먼저 들어온 쪽이 늦게 커밋돼도 문제가 아니다.
- 순서가 중요한 건 **같은 aggregate 안의 이벤트**다 (같은 주문의 생성 → 취소). 이건 DB가 순서를 정해 준다.
  - 취소는 주문 행이 커밋돼 있어야 처리할 수 있다.
  - 같은 행을 수정하면 행 잠금 때문에 차례대로 실행된다.

  그래서 커밋 순서는 분명하다.
- 문제는 그 커밋 순서가 **발행할 때 유지되느냐**다.

```
커밋 순서:   [생성] 커밋 ──→ [취소] 커밋
                 ↓               ↓
스레드풀:     thread-3        thread-5        ← 서로 다른 스레드가 병렬로 send()
                 ↓ (GC나 스케줄링으로 잠깐 지연)
Kafka 도착:   [취소] ──→ [생성]               ← 뒤집힘
```

1. **스레드풀 경쟁**: Kafka는 같은 파티션 안에서 `send()`가 호출된 순서를 지킨다. 그런데 8개 스레드가 각자 `send()`를 부르니, 먼저 커밋된 이벤트의 스레드가 늦게 실행되면 순서가 뒤집힌다.
2. **폴백으로 우회되는 경우**: 더 크게 깨진다. "생성" 즉시 발행이 실패하면 PENDING으로 남아 최소 5초(grace) 뒤 폴백으로 나간다. 그 사이 "취소"는 즉시 발행으로 먼저 나가서, 컨슈머는 생성되지도 않은 주문의 취소를 받게 된다.

v2는 릴레이 하나가 id 순서로 한 건씩 동기로 보내고, 실패하면 멈추므로 추월이 없다. v2에도 작은 틈은 있다. id는 INSERT 시점에 받고 커밋은 나중이라, 11번이 10번보다 먼저 커밋되면 11을 먼저 보낼 수 있다. 하지만 같은 aggregate의 이벤트는 앞 이벤트가 커밋된 뒤에야 만들어지므로 실제로 문제가 되는 경우는 거의 없다.

즉 v3의 순서 문제는 **처리량을 얻으려고 직렬 발행을 버린 대가**다. 지금은 주문당 `OrderCreated` 하나라 문제가 안 된다. 순서를 지키려면 아래 방법이 있지만, 어느 쪽이든 v3의 단순함이 상당히 깎인다.

- 같은 aggregate는 항상 같은 스레드로 보낸다 (`aggregateId` 해시로 스레드 선택). 다만 폴백 우회는 여전히 남는다.
- 같은 aggregate의 앞 이벤트가 PENDING이면 뒤 이벤트를 보내지 않는다.
- 이벤트에 aggregate별 시퀀스나 버전을 실어 보내고, 컨슈머가 정렬하거나 오래된 것을 무시한다.

#### 4. 메모리 큐의 작업은 앱이 죽으면 사라진다

즉시 발행 대기 큐(최대 10,000건)는 메모리에 있다. 앱이 죽으면 큐에 있던 작업은 사라지지만, 행은 DB에 PENDING으로 남으므로 유실은 아니다. 재시작 후 grace가 지나면 폴백이 보낸다. 다만 그만큼 지연이 생기고, 그 양이 많으면 1번처럼 폴백 속도에 묶인다.

#### 5. v2의 다른 단점은 그대로

- 폴백을 여러 인스턴스에서 돌리면 중복 발행된다 (v2 단점 2).
- 한 건이 계속 실패하면 폴백 전체가 막힌다 (v2 단점 4).
- outbox 테이블이 계속 커진다 (v2 단점 5).
- 즉시 발행도 결국 같은 DB에 UPDATE를 한 번씩 더 한다.

### 언제 쓰나

장애가 드문 평상시에는 즉시 발행이 거의 전부를 처리하고(수 ms), 폴링은 가끔 생기는 실패분만 줍는 안전망이 된다.

- **인스턴스 확장**: 즉시 발행 쪽은 각 인스턴스가 자기가 커밋한 건만 보내서 인스턴스를 늘려도 그대로 확장된다. 폴백만 다중 인스턴스 대비(SKIP LOCKED, ShedLock)가 필요하다.
- **조건**: 순서가 중요하지 않아야 한다. 같은 aggregate에 이벤트가 여러 개 생기고 컨슈머가 그 순서에 의존하면 맞지 않는다.

| 상황 | 추천 |
|---|---|
| 트래픽 보통, 순서 무관, 인프라 최소화 | **v3** (즉시 발행 + 폴백) |
| 트래픽 보통, aggregate 단위 순서 필요 | 폴링 (v2 개선판, aggregate 단위 순서 유지) |
| 대규모 트래픽, 순서 필요, 또는 Kafka Connect/Debezium을 이미 운영 중 | CDC |

CDC는 binlog 순서 그대로 발행해서 순서와 처리량 면에서 가장 유리하다. 대신 Kafka Connect, Debezium, binlog 보존 관리 같은 운영 요소가 늘어난다. 그래서 트래픽이 크지 않고 순서 요구도 없다면 오버엔지니어링이 되기 쉽다. CDC도 커넥터가 재시작하면 마지막 기록 위치부터 다시 읽으므로 at-least-once이고, 커넥터가 밀리면 이벤트 전체가 지연된다.

### 정리

- v3는 outbox의 "유실 없음"을 유지하면서 **평상시 발행 지연을 1초에서 수 ms로, 처리량을 초당 약 60건에서 유입량 수준으로** 끌어올렸다. 같은 부하에서 v2는 8,363건이 밀렸고 v3는 최대 2건이었다.
- 대가로 **순서 보장을 잃고 중복 가능성이 커졌다.** 장애 복구 속도는 여전히 폴백(폴링)의 처리량에 묶인다.
- 평상시에는 즉시 발행이 대부분을 처리하고, 폴링은 안전망으로만 쓰는 구조다.

---

## v4. Outbox + CDC (Debezium)

### 아이디어

앱은 outbox 테이블에 **INSERT만** 한다. 발행은 앱 밖의 Debezium이 MySQL **binlog**(DB가 커밋한 변경을 순서대로 남기는 로그)를 따라 읽으며 처리한다.

```
[요청 트랜잭션]  orders INSERT + outbox_event_v4 INSERT → COMMIT  (앱이 하는 일은 여기까지)
                         ↓  MySQL binlog
[Kafka Connect + Debezium MySQL 커넥터]  outbox_event_v4 의 INSERT 이벤트 읽기
                         ↓  Outbox Event Router (SMT)
                 order.created 토픽 (key = aggregate_id, value = payload, 헤더 eventType)
                         ↓
                 읽은 binlog 위치를 connect_offsets 토픽에 커밋 (재시작 시 여기부터)
```

v2, v3가 DB를 조회해서(폴링) 발행 대상을 찾았다면, v4는 **DB가 어차피 쓰는 로그를 따라 읽는다**. 그래서 이렇게 바뀐다.
- 폴링 쿼리가 없다.
- 발행 상태를 바꾸는 UPDATE(PENDING → PUBLISHED)가 없다.
- 커밋 순서(binlog 순서) 그대로 발행된다.

### 구현

v1~v3 코드는 건드리지 않고 `order/v4`, `outbox/v4`, `infra/debezium`에만 추가했다.

`order/v4/OrderV4Service.kt`: outbox INSERT만 한다.

```kotlin
@Transactional
fun create(productId: Long, quantity: Int): Order {
    val order = orderRepository.save(Order(productId = productId, quantity = quantity))

    val event = OrderCreatedEvent(order.id, order.productId, order.quantity, order.createdAt)
    outboxEventV4Repository.save(
        OutboxEventV4(
            aggregateType = "ORDER",
            aggregateId = order.id.toString(),
            type = "OrderCreated",
            topic = ORDER_CREATED_TOPIC,
            payload = jsonMapper.writeValueAsString(event),
        ),
    )
    return order
}
```

`outbox/v4/OutboxEventV4.kt`: `outbox_event_v4` 테이블. `status`와 `published_at`이 없다.

| 컬럼 | 쓰임 (Outbox Event Router 설정) |
|---|---|
| `id` | 이벤트 id. Kafka 헤더 `id` (`table.field.event.id`) |
| `aggregate_id` | Kafka key (`table.field.event.key`). 같은 주문은 같은 파티션으로 간다 |
| `type` | Kafka 헤더 `eventType` (`table.fields.additional.placement`) |
| `topic` | 발행할 토픽 (`route.by.field` + `route.topic.replacement=${routedByValue}`) |
| `payload` | Kafka value (`table.field.event.payload`) |
| `aggregate_type`, `created_at` | 기록용 |

**인프라** (`docker-compose.yml`의 `connect` 서비스): Kafka Connect 분산 모드 워커 1대. 커넥터 설정, binlog 위치, 상태를 각각 `connect_configs`, `connect_offsets`, `connect_statuses` 토픽에 저장한다.

**커넥터 설정** (`infra/debezium/outbox-v4-connector.json`의 주요 항목)

| 설정 | 값 | 의미 |
|---|---|---|
| `table.include.list` | `outbox.outbox_event_v4` | 이 테이블의 변경만 읽는다 |
| `snapshot.mode` | `no_data` | 기존 행은 다시 보내지 않고, 등록 시점의 binlog 위치부터 읽는다 |
| `tasks.max` | `1` | MySQL 커넥터는 binlog를 작업 하나가 읽는다 (순서 보장의 근거이자 처리량 상한) |
| `key.converter`, `value.converter` | `StringConverter` | payload JSON 문자열을 그대로 value로 |
| `transforms.outbox.type` | `io.debezium.transforms.outbox.EventRouter` | 변경 이벤트를 "outbox 이벤트 → 지정 토픽 메시지"로 변환 |
| `database.connectionTimeZone` | `Asia/Seoul` | 아래 함정 참고 |

**등록** (`infra/debezium/register-v4-connector.sh`, 여러 번 실행해도 됨)
1. MySQL에 `debezium` 계정을 만들고 binlog 읽기 권한(`REPLICATION SLAVE`, `REPLICATION CLIENT` 등)을 준다.
2. Connect REST API로 커넥터 설정을 `PUT` 한다.

```bash
docker compose up -d --build
./infra/debezium/register-v4-connector.sh
```

**겪은 함정**: 처음 등록할 때 `The server time zone value 'KST' is unrecognized`로 실패했다. MySQL 컨테이너의 `TZ=Asia/Seoul` 때문에 서버가 타임존을 `KST`로 보고하는데, JDBC 드라이버는 이 약어를 해석하지 못한다. 커넥터에 `database.connectionTimeZone`을 명시해서 해결했다. 앱 코드에서는 없던 종류의 설정 이슈로, 인프라가 늘어나면 이런 지점도 함께 늘어난다.

### 재현: 장애 시 복구

- 스크립트: `scripts/repro/v4-cdc-recovery.sh`
- 실행 로그: `docs/repro/v4-cdc-recovery.log`

| 시나리오 | API | outbox | Kafka |
|---|---|---|---|
| 정상 (24233) | 201 | INSERT | 바로 발행 (레코드 생성까지 약 3ms) |
| A. Kafka 네트워크 분리 20초 (24234) | 201 | INSERT | 복구 후 발행. **같은 이벤트 2건** |
| B. Kafka Connect 컨테이너 중지 (24235~24237) | 201 | INSERT 3건 | 중지 중 0건. 재기동 후 **3건 순서대로, 중복 없음** |

**A의 중복은 두 번 실행해서 두 번 다 재현됐다.** 커넥터 로그로 본 순서는 이렇다.

1. 네트워크가 복구되자 버퍼에 있던 메시지가 브로커에 전달되고 ack도 받았다.
2. 이어서 읽은 binlog 위치를 `connect_offsets`에 커밋하려 했지만, 브로커가 막 복구된 참이라 `NOT_LEADER_OR_FOLLOWER`로 재시도 중이었다.
3. 그 사이 장애 중 그룹 멤버십을 잃었던 Connect 워커가 리밸런스를 시작하면서 작업을 멈췄다 (`Graceful stop of task outbox-v4-0 failed`).
4. 다시 시작한 작업이 **마지막으로 커밋된 위치(이 이벤트 이전)부터** binlog를 읽어서 같은 이벤트를 한 번 더 발행했다.

v2의 "발행 성공 → PUBLISHED로 바꾸기 전에 크래시"와 같은 구조다. **발행과 위치 기록이 원자적이지 않으므로 CDC도 at-least-once다.** B는 작업이 정상 종료되면서 위치를 커밋했기 때문에 중복이 없었다.

B는 CDC에서 **새로 생긴 장애 지점**이다. Connect가 죽어 있는 동안 앱은 정상 응답하지만, 발행은 전부 멈춘다. binlog가 지워지지 않는 한 재기동 후 이어서 발행된다.

### 부하 테스트: v2, v3와 같은 조건

- 스크립트: `scripts/load/v4-backlog.sh`
- 실행 로그: `docs/repro/v4-backlog.log`

v4에는 발행 상태 컬럼이 없어서 다르게 측정했다.
- **발행 수**: 토픽 end offset이 늘어난 양
- **발행 지연**: 끝난 뒤 메시지별로 "Kafka 레코드 timestamp - 이벤트 `createdAt`"을 집계

```bash
RATE=200 DURATION=60s ./scripts/load/v4-backlog.sh | tee docs/repro/v4-backlog.log
```

**결과: `POST /v4/orders`에 200 req/s × 60초 = 12,000건**

| 항목 | 값 |
|---|---|
| 발행 | 12,000건 (부하 종료와 함께 전부 발행, 소진 시간 0초) |
| 발행 지연 (평균 / p50 / p95 / p99 / 최대) | 1.2ms / 1ms / 2ms / 2ms / 9ms |
| 중복 key | 0 |
| API (평균 / p99) | 1.52ms / 3.03ms |

**측정 시 주의할 점**
- 레코드 timestamp는 **Connect가 binlog 이벤트를 읽어 레코드를 만든 시각**이다. 브로커에 실제로 기록된 시각이 아니다. v3의 `published_at`은 브로커 ack 이후 시각이라 기준이 다르다. 그래서 v3와 v4의 ms 단위 차이는 정확한 비교가 아니고, "둘 다 ms 수준"으로 보는 게 맞다.
- 5초마다 찍은 샘플에서 PENDING이 100~170건, 지연이 0.6~0.9초로 나왔지만 **측정 오차**다. 토픽 offset 조회(`kafka-get-offsets.sh`)가 JVM 기동 때문에 한 번에 약 1초 걸리고, 그동안 생성된 행(200 req/s × 약 0.5~1초)이 섞였다. 부하가 끝나자마자 0이 됐다.

### 버전 비교 (200 req/s × 60초)

| | v2 폴링 | v3 즉시 발행 + 폴백 | v4 CDC |
|---|---|---|---|
| 부하 종료 후 소진 시간 | 142초 | 0초 | 0초 |
| 발행 지연 | 최대 137.9초 | 평균 4.5ms / 최대 13.1ms | 평균 1.2ms / 최대 9ms (측정 기준 다름) |
| 발행 순서 | id 순서 | 보장 안 됨 | **binlog(커밋) 순서** |
| 앱 코드 | outbox + 릴레이 | outbox + 즉시 발행 + 폴백 | **outbox INSERT만** |
| 발행을 위한 추가 DB 작업 | 폴링 SELECT + 건별 UPDATE | 건별 UPDATE + 폴백 SELECT | **없음** (binlog 읽기) |
| 추가 인프라 | 없음 | 없음 | Kafka Connect + Debezium, DB 계정과 권한 |
| 중복 | 있음 | 있음 (더 잦음) | 있음 (재현됨) |

### 단점

#### 1. 운영할 인프라와 장애 지점이 늘어난다

- Kafka Connect 클러스터, 커넥터 설정, Debezium 버전, binlog 접근 권한을 관리해야 한다.
- 재현 B처럼 **Connect가 죽으면 앱은 멀쩡한데 발행만 전부 멈춘다.** 앱 로그나 API 지표에는 아무것도 나타나지 않으므로, 커넥터 상태(`/connectors/{name}/status`)와 지연(Debezium JMX 지표 `MilliSecondsBehindSource` 등)을 따로 모니터링해야 한다.
- 이번에 겪은 `KST` 타임존 문제처럼 DB, 드라이버, 커넥터 사이의 설정 이슈가 생긴다.

#### 2. 여전히 at-least-once

재현 A에서 실제로 중복이 나왔다. 발행과 binlog 위치 커밋이 원자적이지 않아서 작업 재시작, 리밸런스, 크래시 때 마지막 커밋 위치부터 다시 읽는다. CDC라고 컨슈머 멱등성이 필요 없어지지는 않는다. Kafka Connect의 exactly-once source 지원(`exactly.once.source.support`)을 켜는 방법도 있지만, 워커와 브로커 설정 요구사항이 추가된다.

#### 3. binlog 의존

- **binlog 보존 기간**(`binlog_expire_logs_seconds`, 지금은 30일)보다 오래 커넥터가 멈춰 있으면, 이어 읽을 위치가 사라져 스냅샷을 다시 떠야 한다. 그 경우 이벤트가 유실되거나 대량으로 다시 발행될 수 있다.
- binlog가 `ROW` 형식이어야 하고, DB 장애 조치(failover)나 GTID 설정 변경 때 커넥터 위치 처리를 신경 써야 한다.
- DB의 운영 설정이 발행 파이프라인의 조건이 된다.

#### 4. 처리량 상한은 커넥터 작업 하나

MySQL 커넥터는 DB 하나당 작업 하나(`tasks.max=1`)가 binlog를 순서대로 읽는다. 이게 순서 보장의 근거지만, 처리량도 그 하나에 묶인다. 이번 200 req/s에서는 여유가 있었지만 상한은 측정하지 않았다. 또 binlog에는 outbox 외 테이블의 변경도 모두 섞여 있어서, 커넥터는 필터링하더라도 전부 읽어야 한다.

#### 5. outbox 테이블은 여전히 커진다

발행 상태 UPDATE는 없어졌지만 행은 계속 쌓인다. CDC는 binlog에 INSERT가 남기만 하면 되므로, **INSERT 직후 같은 트랜잭션에서 DELETE**하거나 주기적으로 지워도 된다(Event Router는 DELETE 이벤트를 발행 대상으로 삼지 않는다). 이번 구현은 확인용으로 행을 남겨 두었다.

### 정리

- v4는 앱 코드를 **outbox INSERT 하나로 줄이면서**, v3 수준의 처리량과 ms 단위 지연을 내고 **커밋 순서까지 지킨다**. 같은 부하에서 v2는 142초가 밀렸고, v3와 v4는 밀리지 않았다.
- 대가는 **인프라와 운영 부담**이다. Connect와 Debezium이 새로운 장애 지점이 되고(죽으면 발행 전체가 멈춤), binlog 설정과 보존 기간에 의존하며, 커넥터 상태를 따로 모니터링해야 한다.
- **중복은 여전히 생긴다**(재현됨). 어떤 방식이든 컨슈머 멱등성은 전제다.
- 그래서 대규모 트래픽, 순서 요구, 이미 Connect를 운영하는 환경이 아니라면 v3로 충분한 경우가 많다. 순서와 처리량이 함께 필요해지는 시점이 CDC를 도입할 때다.
