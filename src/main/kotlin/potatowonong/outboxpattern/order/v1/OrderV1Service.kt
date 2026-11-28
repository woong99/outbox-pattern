package potatowonong.outboxpattern.order.v1

import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import potatowonong.outboxpattern.order.ORDER_CREATED_TOPIC
import potatowonong.outboxpattern.order.Order
import potatowonong.outboxpattern.order.OrderCreatedEvent
import potatowonong.outboxpattern.order.OrderRepository
import tools.jackson.databind.json.JsonMapper

@Service
class OrderV1Service(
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
