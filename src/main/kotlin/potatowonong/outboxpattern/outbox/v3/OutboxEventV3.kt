package potatowonong.outboxpattern.outbox.v3

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.EnumType
import jakarta.persistence.Enumerated
import jakarta.persistence.GeneratedValue
import jakarta.persistence.GenerationType
import jakarta.persistence.Id
import jakarta.persistence.Index
import jakarta.persistence.Table
import potatowonong.outboxpattern.outbox.OutboxStatus
import java.time.LocalDateTime

/** 어느 경로로 발행됐는지 (즉시 발행 / 폴백 스케줄러) */
enum class PublishedBy { IMMEDIATE, FALLBACK }

/**
 * (v3) outbox. v2 릴레이가 집어가지 않도록 테이블을 분리한다.
 */
@Entity
@Table(
    name = "outbox_event_v3",
    indexes = [Index(name = "idx_outbox_v3_status_created", columnList = "status, created_at")],
)
class OutboxEventV3(
    val aggregateType: String,
    val aggregateId: String,
    val topic: String,
    @Column(columnDefinition = "TEXT")
    val payload: String,
    val createdAt: LocalDateTime = LocalDateTime.now(),
) {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    val id: Long = 0

    @Enumerated(EnumType.STRING)
    var status: OutboxStatus = OutboxStatus.PENDING
        protected set

    @Enumerated(EnumType.STRING)
    var publishedBy: PublishedBy? = null
        protected set

    var publishedAt: LocalDateTime? = null
        protected set
}
