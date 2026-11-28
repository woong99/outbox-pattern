package potatowonong.outboxpattern.order

import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import tools.jackson.databind.json.JsonMapper
import java.time.LocalDateTime

const val ORDER_CREATED_TOPIC = "order.created"

data class OrderCreatedEvent(
    val orderId: Long,
    val productId: Long,
    val quantity: Int,
    val createdAt: LocalDateTime,
)

@Service
class OrderService(
    private val orderRepository: OrderRepository,
    private val kafkaTemplate: KafkaTemplate<String, String>,
    private val jsonMapper: JsonMapper,
) {

    @Transactional
    fun create(productId: Long, quantity: Int): Order {
        // 1. 주문 저장 (DB)
        val order = orderRepository.save(Order(productId = productId, quantity = quantity))

        // 2. 다음 프로세스(배송/출고)를 위한 이벤트 발행 (Kafka)
        val event = OrderCreatedEvent(order.id, order.productId, order.quantity, order.createdAt)
        kafkaTemplate.send(ORDER_CREATED_TOPIC, order.id.toString(), jsonMapper.writeValueAsString(event))

        return order
    }
}
