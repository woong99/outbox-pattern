package potatowonong.outboxpattern.outbox

import org.springframework.data.jpa.repository.JpaRepository

interface OutboxEventRepository : JpaRepository<OutboxEvent, Long> {

    fun findTop100ByStatusOrderByIdAsc(status: OutboxStatus): List<OutboxEvent>
}
