package potatowonong.outboxpattern.order.v4

import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import potatowonong.outboxpattern.order.ORDER_CREATED_TOPIC
import potatowonong.outboxpattern.order.Order
import potatowonong.outboxpattern.order.OrderCreatedEvent
import potatowonong.outboxpattern.order.OrderRepository
import potatowonong.outboxpattern.outbox.v4.OutboxEventV4
import potatowonong.outboxpattern.outbox.v4.OutboxEventV4Repository
import tools.jackson.databind.json.JsonMapper

@Service
class OrderV4Service(
    private val orderRepository: OrderRepository,
    private val outboxEventV4Repository: OutboxEventV4Repository,
    private val jsonMapper: JsonMapper,
) {

    @Transactional
    fun create(productId: Long, quantity: Int): Order {
        // 1. 주문 저장 (DB)
        val order = orderRepository.save(Order(productId = productId, quantity = quantity))

        // 2. 이벤트는 같은 트랜잭션으로 outbox 에 INSERT 만 한다 -> 발행은 Debezium(CDC)
        val event = OrderCreatedEvent(order.id, order.productId, order.quantity, order.createdAt)
        outboxEventV4Repository.save(
            OutboxEventV4(
                aggregateType = "ORDER",
                aggregateId = order.id.toString(),
                type = "OrderCreated",
                topic = ORDER_CREATED_TOPIC,
                payload = jsonMapper.writeValueAsString(event),
            ),
        )

        return order
    }
}
