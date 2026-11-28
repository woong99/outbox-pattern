package potatowonong.outboxpattern.order.v2

import org.springframework.http.HttpStatus
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.ResponseStatus
import org.springframework.web.bind.annotation.RestController
import potatowonong.outboxpattern.order.CreateOrderRequest
import potatowonong.outboxpattern.order.CreateOrderResponse

/** v2: Transactional Outbox + 스케줄러 폴링 릴레이 (outbox.OutboxRelay) */
@RestController
@RequestMapping("/v2/orders")
class OrderV2Controller(private val orderService: OrderV2Service) {

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    fun create(@RequestBody request: CreateOrderRequest): CreateOrderResponse {
        val order = orderService.create(request.productId, request.quantity)
        return CreateOrderResponse(order.id)
    }
}
