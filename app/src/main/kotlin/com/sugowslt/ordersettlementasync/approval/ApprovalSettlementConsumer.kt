package com.sugowslt.ordersettlementasync.approval

import org.apache.kafka.clients.consumer.ConsumerRecord
import org.springframework.context.annotation.Profile
import org.springframework.kafka.annotation.KafkaListener
import org.springframework.stereotype.Component

@Component
@Profile("approval-settlement")
class ApprovalSettlementConsumer(private val ledger: ApprovalSettlementLedger) {
    @KafkaListener(
        id = "approvalSettlementListener",
        groupId = "\${app.approval-settlement.group-id:payment-approval-settlement-v1}",
        topics = [APPROVAL_SETTLEMENT_TOPIC],
        containerFactory = "approvalSettlementContainerFactory",
        autoStartup = "\${app.approval-settlement.consumer-enabled:true}",
    )
    fun consume(record: ConsumerRecord<String, String>) {
        val payload = requireNotNull(record.value()) { "Missing approval settlement payload" }
        ledger.record(ApprovalSettlementRequested.parse(payload, record.key()))
    }
}
