package potatowonong.outboxpattern.outbox

import jakarta.persistence.Column
import jakarta.persistence.Entity
import jakarta.persistence.EnumType
import jakarta.persistence.Enumerated
import jakarta.persistence.GeneratedValue
import jakarta.persistence.GenerationType
import jakarta.persistence.Id
import jakarta.persistence.Index
import jakarta.persistence.Table
import java.time.LocalDateTime

enum class OutboxStatus { PENDING, PUBLISHED }

@Entity
@Table(
    name = "outbox_event",
    indexes = [Index(name = "idx_outbox_status_id", columnList = "status, id")],
)
class OutboxEvent(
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

    var publishedAt: LocalDateTime? = null
        protected set

    fun markPublished() {
        status = OutboxStatus.PUBLISHED
        publishedAt = LocalDateTime.now()
    }
}
