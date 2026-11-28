package potatowonong.outboxpattern.order.v4

import org.springframework.http.HttpStatus
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.ResponseStatus
import org.springframework.web.bind.annotation.RestController
import potatowonong.outboxpattern.order.CreateOrderRequest
import potatowonong.outboxpattern.order.CreateOrderResponse

/** v4: Transactional Outbox + CDC (Debezium 이 binlog 를 읽어 발행) */
@RestController
@RequestMapping("/v4/orders")
class OrderV4Controller(private val orderService: OrderV4Service) {

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    fun create(@RequestBody request: CreateOrderRequest): CreateOrderResponse {
        val order = orderService.create(request.productId, request.quantity)
        return CreateOrderResponse(order.id)
    }
}
