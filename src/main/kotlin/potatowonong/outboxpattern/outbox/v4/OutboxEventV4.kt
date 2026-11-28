package potatowonong.outboxpattern.outbox.v4

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.GeneratedValue
import jakarta.persistence.GenerationType
import jakarta.persistence.Id
import jakarta.persistence.Table
import java.time.LocalDateTime

/**
 * (v4) CDC 용 outbox. 앱은 INSERT 만 한다.
 *
 * 발행은 Debezium 이 binlog 에서 이 테이블의 INSERT 를 읽어 Outbox Event Router 로 처리한다
 * (infra/debezium/outbox-v4-connector.json). 그래서 status / published_at 같은 발행 상태 컬럼이 없고,
 * 앱에 릴레이 코드도 없다.
 */
@Entity
@Table(name = "outbox_event_v4")
class OutboxEventV4(
    val aggregateType: String,
    /** Kafka 메시지 key (table.field.event.key) */
    val aggregateId: String,
    /** 이벤트 타입. Kafka 헤더로 실린다 */
    val type: String,
    /** 발행할 토픽 (route.by.field) */
    val topic: String,
    /** Kafka 메시지 value (table.field.event.payload) */
    @Column(columnDefinition = "TEXT")
    val payload: String,
    val createdAt: LocalDateTime = LocalDateTime.now(),
) {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    val id: Long = 0
}
