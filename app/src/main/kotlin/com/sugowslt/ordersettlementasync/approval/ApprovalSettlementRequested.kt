package com.sugowslt.ordersettlementasync.approval

import com.fasterxml.jackson.core.JsonProcessingException
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import java.math.BigDecimal

internal const val APPROVAL_SETTLEMENT_TOPIC = "payment-approval-settlement.v1"
internal const val APPROVAL_SETTLEMENT_DLT = "$APPROVAL_SETTLEMENT_TOPIC-dlt"

class ApprovalSettlementRequested private constructor(
    val paymentId: Long,
    val eventId: String,
    val requestedAtEpochMs: Long,
    val currency: String,
    val grossAmount: BigDecimal,
    val settlementAmount: BigDecimal,
) {
    companion object {
        private val mapper = ObjectMapper()
        private val amountPattern = Regex("(?:0|[1-9][0-9]{0,15})(?:\\.[0-9]{1,2})?")

        fun parse(payload: String, key: String?): ApprovalSettlementRequested {
            val json = try {
                mapper.readTree(payload)
            } catch (ex: JsonProcessingException) {
                throw IllegalArgumentException("Invalid approval settlement JSON", ex)
            }
            require(json != null && json.isObject) { "Approval settlement must be a JSON object" }
            require(json.path("version").isIntegralNumber && json.path("version").canConvertToInt() &&
                json.path("version").intValue() == 1 &&
                json.path("eventType").textValue() == "SETTLEMENT_REQUESTED") {
                "Unsupported approval settlement contract"
            }
            val paymentId = json.path("paymentId").textValue()?.toLongOrNull()
            require(paymentId != null && paymentId > 0 && paymentId.toString() == key &&
                json.path("paymentId").textValue() == key) { "Invalid approval settlement payment ID or key" }
            val eventId = json.path("eventId").textValue()
            require(eventId == "$APPROVAL_SETTLEMENT_TOPIC:$paymentId") { "Invalid approval settlement event ID" }
            val requestedAt = json.path("requestedAtEpochMs")
            require(requestedAt.isIntegralNumber && requestedAt.canConvertToLong() && requestedAt.asLong() > 0) {
                "Invalid approval settlement timestamp"
            }
            val currency = json.path("currency").textValue()
            require(currency == "KRW") { "Only KRW approval settlement is supported" }
            val gross = json.amount("grossAmount")
            val net = json.amount("settlementAmount")
            require(gross.signum() > 0 && net <= gross) { "Invalid approval settlement amounts" }
            return ApprovalSettlementRequested(paymentId, eventId, requestedAt.asLong(), currency, gross, net)
        }

        private fun JsonNode.amount(field: String): BigDecimal {
            val value = path(field).textValue()
            require(value != null && amountPattern.matches(value)) { "Invalid $field" }
            return value.toBigDecimal().setScale(2)
        }
    }
}
