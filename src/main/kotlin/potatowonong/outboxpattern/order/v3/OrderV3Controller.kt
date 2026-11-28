package potatowonong.outboxpattern.order.v3

import org.springframework.http.HttpStatus
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.ResponseStatus
import org.springframework.web.bind.annotation.RestController
import potatowonong.outboxpattern.order.CreateOrderRequest
import potatowonong.outboxpattern.order.CreateOrderResponse

/** v3: Transactional Outbox + 커밋 후 즉시 발행(AFTER_COMMIT) + 실패분 폴백 스케줄러 */
@RestController
@RequestMapping("/v3/orders")
class OrderV3Controller(private val orderService: OrderV3Service) {

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    fun create(@RequestBody request: CreateOrderRequest): CreateOrderResponse {
        val order = orderService.create(request.productId, request.quantity)
        return CreateOrderResponse(order.id)
    }
}
