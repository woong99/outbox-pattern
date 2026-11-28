package potatowonong.outboxpattern

import org.apache.kafka.clients.admin.NewTopic
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.config.TopicBuilder
import potatowonong.outboxpattern.order.ORDER_CREATED_TOPIC

@Configuration
class KafkaTopicConfig {

    @Bean
    fun orderCreatedTopic(): NewTopic = TopicBuilder.name(ORDER_CREATED_TOPIC).partitions(1).replicas(1).build()
}
