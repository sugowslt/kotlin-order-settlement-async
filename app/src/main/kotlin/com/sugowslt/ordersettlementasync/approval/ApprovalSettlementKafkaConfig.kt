package com.sugowslt.ordersettlementasync.approval

import org.apache.kafka.common.TopicPartition
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.context.annotation.Profile
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory
import org.springframework.kafka.config.TopicBuilder
import org.springframework.kafka.core.ConsumerFactory
import org.springframework.kafka.core.KafkaAdmin
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.listener.ContainerProperties
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer
import org.springframework.kafka.listener.DefaultErrorHandler
import org.springframework.util.backoff.FixedBackOff

@Configuration
@Profile("approval-settlement")
class ApprovalSettlementKafkaConfig {
    @Bean
    @ConditionalOnProperty(prefix = "app.kafka.topics", name = ["auto-create"], havingValue = "true", matchIfMissing = true)
    fun approvalSettlementTopics() = KafkaAdmin.NewTopics(
        TopicBuilder.name(APPROVAL_SETTLEMENT_TOPIC).partitions(1).replicas(1).build(),
        TopicBuilder.name(APPROVAL_SETTLEMENT_DLT).partitions(1).replicas(1).build(),
        TopicBuilder.name(CANCELLATION_SETTLEMENT_TOPIC).partitions(1).replicas(1).build(),
        TopicBuilder.name(CANCELLATION_SETTLEMENT_DLT).partitions(1).replicas(1).build(),
    )

    @Bean
    fun approvalSettlementContainerFactory(
        consumers: ConsumerFactory<String, String>,
        kafka: KafkaTemplate<String, String>,
    ): ConcurrentKafkaListenerContainerFactory<String, String> {
        val recoverer = DeadLetterPublishingRecoverer(kafka) { record, _ ->
            val destination = if (record.topic() == CANCELLATION_SETTLEMENT_TOPIC) CANCELLATION_SETTLEMENT_DLT
                else APPROVAL_SETTLEMENT_DLT
            TopicPartition(destination, -1)
        }
        recoverer.setFailIfSendResultIsError(true)
        val handler = DefaultErrorHandler(recoverer, FixedBackOff(1000L, 2L))
        handler.addNotRetryableExceptions(IllegalArgumentException::class.java)

        return ConcurrentKafkaListenerContainerFactory<String, String>().also {
            it.setConsumerFactory(consumers)
            it.containerProperties.ackMode = ContainerProperties.AckMode.RECORD
            it.setCommonErrorHandler(handler)
        }
    }
}
