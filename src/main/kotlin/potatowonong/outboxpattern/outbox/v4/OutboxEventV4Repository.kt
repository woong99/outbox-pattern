package potatowonong.outboxpattern.outbox.v4

import org.springframework.data.jpa.repository.JpaRepository

interface OutboxEventV4Repository : JpaRepository<OutboxEventV4, Long>
