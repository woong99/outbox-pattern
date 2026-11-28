package potatowonong.outboxpattern.order.v1

import org.springframework.http.HttpStatus
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.ResponseStatus
import org.springframework.web.bind.annotation.RestController
import potatowonong.outboxpattern.order.CreateOrderRequest
import potatowonong.outboxpattern.order.CreateOrderResponse

/** v1: DB 저장 + Kafka 직접 발행 (dual write, 문제 재현용 기준 버전) */
@RestController
@RequestMapping("/v1/orders")
class OrderV1Controller(private val orderService: OrderV1Service) {

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    fun create(@RequestBody request: CreateOrderRequest): CreateOrderResponse {
        val order = orderService.create(request.productId, request.quantity)
        return CreateOrderResponse(order.id)
    }
}
