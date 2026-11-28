package potatowonong.outboxpattern.outbox.v3

import jakarta.annotation.PreDestroy
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Value
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor
import org.springframework.stereotype.Component
import org.springframework.transaction.event.TransactionPhase
import org.springframework.transaction.event.TransactionalEventListener
import java.util.concurrent.RejectedExecutionException

/**
 * (v3) 커밋 직후 즉시 발행.
 *
 * - AFTER_COMMIT: 트랜잭션이 실제로 커밋된 경우에만 실행된다 (롤백되면 발행하지 않음).
 * - 요청 스레드를 붙잡지 않도록 전용 스레드풀에 넘겨 비동기로 보낸다.
 * - 발행 실패 / 큐 포화 / 앱 크래시로 발행되지 못한 행은 PENDING 으로 남고 OutboxV3FallbackRelay 가 처리한다.
 *
 * 스레드풀을 빈으로 등록하지 않는 이유: Executor 빈을 추가하면 Spring Boot 의 기본 applicationTaskExecutor
 * 자동 구성이 물러날 수 있어, 다른 버전에 영향이 없도록 이 컴포넌트 안에서만 쓴다.
 */
@Component
class OutboxV3ImmediatePublisher(
    private val outboxEventV3Repository: OutboxEventV3Repository,
    private val outboxV3KafkaSender: OutboxV3KafkaSender,
    @Value("\${outbox.v3.immediate.threads:8}") threads: Int,
    @Value("\${outbox.v3.immediate.queue-capacity:10000}") queueCapacity: Int,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    private val executor = ThreadPoolTaskExecutor().apply {
        corePoolSize = threads
        maxPoolSize = threads
        this.queueCapacity = queueCapacity
        setThreadNamePrefix("outbox-v3-immediate-")
        setWaitForTasksToCompleteOnShutdown(false) // 남은 작업은 버려도 PENDING 이라 폴백이 처리한다
        initialize()
    }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    fun onCommitted(event: OutboxV3SavedEvent) {
        try {
            executor.execute { publish(event) }
        } catch (e: RejectedExecutionException) {
            // 여기서 예외를 던지면 이미 커밋된 요청이 500 이 된다 -> 삼키고 폴백에 맡긴다
            log.warn("outbox v3 immediate queue full, leave to fallback: outboxId={}", event.outboxId)
        }
    }

    private fun publish(event: OutboxV3SavedEvent) {
        try {
            outboxV3KafkaSender.sendAndWait(event.topic, event.key, event.payload)
        } catch (e: Exception) {
            if (e is InterruptedException) Thread.currentThread().interrupt()
            log.warn("outbox v3 immediate publish failed, leave to fallback: outboxId={}, cause={}", event.outboxId, e.message)
            return
        }

        if (outboxEventV3Repository.markPublished(event.outboxId, PublishedBy.IMMEDIATE) == 0) {
            log.warn("outbox v3 already published by fallback (duplicate send): outboxId={}", event.outboxId)
        }
    }

    @PreDestroy
    fun close() = executor.shutdown()
}
