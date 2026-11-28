package potatowonong.outboxpattern.outbox.v3

import jakarta.annotation.PreDestroy
import org.apache.kafka.clients.producer.ProducerConfig
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.core.ProducerFactory
import org.springframework.stereotype.Component

/**
 * (v3) outbox 발행 전용 Kafka 전송기. 브로커 ack 까지 동기로 기다린다.
 *
 * 기다리는 시간의 상한을 짧게 둔다. 기본값(delivery.timeout.ms=120s)이면 브로커 장애 시 한 건에 최대 2분 묶이고,
 * 그 사이 버퍼에 남은 메시지가 늦게 전달되면 재시도분과 함께 중복 발행될 수 있다.
 * v1 전역 설정 / v2 릴레이와 분리된 v3 전용 템플릿이다.
 */
@Component
class OutboxV3KafkaSender(producerFactory: ProducerFactory<String, String>) {

    private val kafkaTemplate = KafkaTemplate(
        producerFactory,
        mapOf<String, Any>(
            ProducerConfig.MAX_BLOCK_MS_CONFIG to 5_000,
            ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG to 5_000,
            ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG to 10_000,
        ),
    )

    /** 실패하면 예외를 던진다 (ExecutionException, InterruptedException 등) */
    fun sendAndWait(topic: String, key: String, payload: String) {
        kafkaTemplate.send(topic, key, payload).get()
    }

    @PreDestroy
    fun close() = kafkaTemplate.destroy()
}
