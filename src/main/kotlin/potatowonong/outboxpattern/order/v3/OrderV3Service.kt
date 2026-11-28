package potatowonong.outboxpattern.order.v3

import org.springframework.context.ApplicationEventPublisher
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import potatowonong.outboxpattern.order.ORDER_CREATED_TOPIC
import potatowonong.outboxpattern.order.Order
import potatowonong.outboxpattern.order.OrderCreatedEvent
import potatowonong.outboxpattern.order.OrderRepository
import potatowonong.outboxpattern.outbox.v3.OutboxEventV3
import potatowonong.outboxpattern.outbox.v3.OutboxEventV3Repository
import potatowonong.outboxpattern.outbox.v3.OutboxV3SavedEvent
import tools.jackson.databind.json.JsonMapper

@Service
class OrderV3Service(
    private val orderRepository: OrderRepository,
    private val outboxEventV3Repository: OutboxEventV3Repository,
    private val eventPublisher: ApplicationEventPublisher,
    private val jsonMapper: JsonMapper,
) {

    @Transactional
    fun create(productId: Long, quantity: Int): Order {
        // 1. 주문 저장 (DB)
        val order = orderRepository.save(Order(productId = productId, quantity = quantity))

        // 2. 이벤트는 같은 트랜잭션으로 outbox 에 저장 (v2 와 동일)
        val event = OrderCreatedEvent(order.id, order.productId, order.quantity, order.createdAt)
        val outbox = outboxEventV3Repository.save(
            OutboxEventV3(
                aggregateType = "ORDER",
                aggregateId = order.id.toString(),
                topic = ORDER_CREATED_TOPIC,
                payload = jsonMapper.writeValueAsString(event),
            ),
        )

        // 3. 커밋되면 즉시 발행하도록 알림 -> OutboxV3ImmediatePublisher (AFTER_COMMIT)
        eventPublisher.publishEvent(OutboxV3SavedEvent(outbox.id, outbox.topic, outbox.aggregateId, outbox.payload))

        return order
    }
}
