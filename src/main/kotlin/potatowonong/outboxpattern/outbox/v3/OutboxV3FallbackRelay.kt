package potatowonong.outboxpattern.outbox.v3

import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component
import potatowonong.outboxpattern.outbox.OutboxStatus
import java.time.LocalDateTime

/**
 * (v3) 폴백 스케줄러: 즉시 발행이 실패해 남은 PENDING 을 주기적으로 발행한다.
 *
 * 생성 후 grace-ms 가 지난 행만 대상으로 한다. 즉시 발행이 아직 처리 중인 행을 동시에 집어
 * 중복으로 보내는 일을 줄이기 위해서다 (완전히 막지는 못함 -> at-least-once).
 */
@Component
class OutboxV3FallbackRelay(
    private val outboxEventV3Repository: OutboxEventV3Repository,
    private val outboxV3KafkaSender: OutboxV3KafkaSender,
    @Value("\${outbox.v3.fallback.grace-ms:5000}") private val graceMs: Long,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    @Scheduled(fixedDelayString = "\${outbox.v3.fallback.fixed-delay-ms:1000}")
    fun relay() {
        val threshold = LocalDateTime.now().minusNanos(graceMs * 1_000_000)
        val events = outboxEventV3Repository.findTop100ByStatusAndCreatedAtBeforeOrderByIdAsc(OutboxStatus.PENDING, threshold)

        for (event in events) {
            try {
                outboxV3KafkaSender.sendAndWait(event.topic, event.aggregateId, event.payload)
            } catch (e: InterruptedException) {
                Thread.currentThread().interrupt()
                return
            } catch (e: Exception) {
                log.warn("outbox v3 fallback failed, retry next tick: outboxId={}, cause={}", event.id, e.message)
                return // 브로커 장애 중에는 남은 건을 계속 두드리지 않고 다음 주기로
            }

            if (outboxEventV3Repository.markPublished(event.id, PublishedBy.FALLBACK) == 1) {
                log.info("outbox v3 published by fallback: outboxId={}, key={}", event.id, event.aggregateId)
            } else {
                log.warn("outbox v3 already published by immediate (duplicate send): outboxId={}", event.id)
            }
        }
    }
}
