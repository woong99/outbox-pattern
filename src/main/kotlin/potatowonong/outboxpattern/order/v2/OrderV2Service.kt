package potatowonong.outboxpattern.order.v2

import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import potatowonong.outboxpattern.order.ORDER_CREATED_TOPIC
import potatowonong.outboxpattern.order.Order
import potatowonong.outboxpattern.order.OrderCreatedEvent
import potatowonong.outboxpattern.order.OrderRepository
import potatowonong.outboxpattern.outbox.OutboxEvent
import potatowonong.outboxpattern.outbox.OutboxEventRepository
import tools.jackson.databind.json.JsonMapper

@Service
class OrderV2Service(
    private val orderRepository: OrderRepository,
    private val outboxEventRepository: OutboxEventRepository,
    private val jsonMapper: JsonMapper,
) {

    @Transactional
    fun create(productId: Long, quantity: Int): Order {
        // 1. 주문 저장 (DB)
        val order = orderRepository.save(Order(productId = productId, quantity = quantity))

        // 2. 이벤트는 같은 트랜잭션으로 outbox 테이블에 저장 -> 발행은 OutboxRelay 가 담당
        val event = OrderCreatedEvent(order.id, order.productId, order.quantity, order.createdAt)
        outboxEventRepository.save(
            OutboxEvent(
                aggregateType = "ORDER",
                aggregateId = order.id.toString(),
                topic = ORDER_CREATED_TOPIC,
                payload = jsonMapper.writeValueAsString(event),
            ),
        )

        return order
    }
}
