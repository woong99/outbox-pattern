package potatowonong.outboxpattern.order

import java.time.LocalDateTime

const val ORDER_CREATED_TOPIC = "order.created"

data class CreateOrderRequest(val productId: Long, val quantity: Int)

data class CreateOrderResponse(val orderId: Long)

data class OrderCreatedEvent(
    val orderId: Long,
    val productId: Long,
    val quantity: Int,
    val createdAt: LocalDateTime,
)
