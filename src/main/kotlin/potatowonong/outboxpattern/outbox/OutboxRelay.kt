package potatowonong.outboxpattern.outbox

import jakarta.annotation.PreDestroy
import org.apache.kafka.clients.producer.ProducerConfig
import org.slf4j.LoggerFactory
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.core.ProducerFactory
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component

/**
 * 폴링 퍼블리셔: PENDING 이벤트를 주기적으로 읽어 Kafka 로 발행한다.
 *
 * - 발행은 동기(get)로 확인한 뒤에만 PUBLISHED 로 바꾼다.
 * - 실패하면 그 자리에서 멈추고 다음 주기에 같은 이벤트부터 재시도한다 (발행 순서 유지).
 * - 발행 성공 후 상태 저장 전에 죽으면 다음 주기에 다시 발행된다 -> at-least-once, 컨슈머는 멱등해야 한다.
 */
@Component
class OutboxRelay(
    private val outboxEventRepository: OutboxEventRepository,
    producerFactory: ProducerFactory<String, String>,
) {
    private val log = LoggerFactory.getLogger(javaClass)

    /**
     * 릴레이 전용 KafkaTemplate. send().get() 으로 기다리는 시간의 상한을 짧게 둔다.
     * 기본값(delivery.timeout.ms=120s)이면 브로커 장애 시 한 건에 최대 2분 묶이고,
     * 그 사이 버퍼에 남은 메시지가 늦게 전달되면 재시도분과 함께 중복 발행될 수 있다.
     * (v1 이 쓰는 전역 KafkaTemplate 설정은 건드리지 않는다)
     */
    private val kafkaTemplate = KafkaTemplate(
        producerFactory,
        mapOf<String, Any>(
            ProducerConfig.MAX_BLOCK_MS_CONFIG to 5_000,
            ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG to 5_000,
            ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG to 10_000,
        ),
    )

    @PreDestroy
    fun close() = kafkaTemplate.destroy()

    @Scheduled(fixedDelayString = "\${outbox.relay.fixed-delay-ms:1000}")
    fun relay() {
        val events = outboxEventRepository.findTop100ByStatusOrderByIdAsc(OutboxStatus.PENDING)

        for (event in events) {
            try {
                kafkaTemplate.send(event.topic, event.aggregateId, event.payload).get()
            } catch (e: InterruptedException) {
                Thread.currentThread().interrupt()
                return
            } catch (e: Exception) {
                log.warn("outbox relay failed, retry next tick: outboxId={}, cause={}", event.id, e.message)
                return
            }

            event.markPublished()
            outboxEventRepository.save(event)
            log.info("outbox published: outboxId={}, topic={}, key={}", event.id, event.topic, event.aggregateId)
        }
    }
}
