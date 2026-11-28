package potatowonong.outboxpattern.outbox.v3

import org.springframework.data.jpa.repository.JpaRepository
import org.springframework.data.jpa.repository.Modifying
import org.springframework.data.jpa.repository.Query
import org.springframework.transaction.annotation.Transactional
import potatowonong.outboxpattern.outbox.OutboxStatus
import java.time.LocalDateTime

interface OutboxEventV3Repository : JpaRepository<OutboxEventV3, Long> {

    /** 폴백 대상: threshold 이전에 생성됐는데 아직 PENDING 인 행 */
    fun findTop100ByStatusAndCreatedAtBeforeOrderByIdAsc(
        status: OutboxStatus,
        threshold: LocalDateTime,
    ): List<OutboxEventV3>

    /**
     * PENDING 일 때만 PUBLISHED 로 바꾼다. 반환값 0 이면 이미 다른 경로가 발행 처리한 것.
     * (즉시 발행과 폴백이 같은 행을 동시에 보낸 경우 어느 쪽이 기록됐는지 구분용)
     */
    @Transactional
    @Modifying(clearAutomatically = true)
    @Query(
        """
        update OutboxEventV3 e
           set e.status = potatowonong.outboxpattern.outbox.OutboxStatus.PUBLISHED,
               e.publishedBy = :publishedBy,
               e.publishedAt = :publishedAt
         where e.id = :id
           and e.status = potatowonong.outboxpattern.outbox.OutboxStatus.PENDING
        """,
    )
    fun markPublished(id: Long, publishedBy: PublishedBy, publishedAt: LocalDateTime = LocalDateTime.now()): Int
}
