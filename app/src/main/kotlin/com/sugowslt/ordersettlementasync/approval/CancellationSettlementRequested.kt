package com.sugowslt.ordersettlementasync.approval

import com.fasterxml.jackson.core.JsonProcessingException
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.ObjectMapper
import java.math.BigDecimal

internal const val CANCELLATION_SETTLEMENT_TOPIC = "payment-cancellation-settlement.v1"
internal const val CANCELLATION_SETTLEMENT_DLT = "$CANCELLATION_SETTLEMENT_TOPIC-dlt"

class CancellationSettlementRequested private constructor(
    val cancellationId: Long,
    val paymentId: Long,
    val eventId: String,
    val requestedAtEpochMs: Long,
    val grossAmount: BigDecimal,
    val settlementAmount: BigDecimal,
) {
    companion object {
        private val mapper = ObjectMapper()
        private val amountPattern = Regex("-?(?:0|[1-9][0-9]{0,15})(?:\\.[0-9]{1,2})?")

        fun parse(payload: String, key: String?): CancellationSettlementRequested {
            val json = try {
                mapper.readTree(payload)
            } catch (ex: JsonProcessingException) {
                throw IllegalArgumentException("Invalid cancellation settlement JSON", ex)
            }
            require(json != null && json.isObject) { "Cancellation settlement must be a JSON object" }
            val version = json.path("version")
            require(version.isIntegralNumber && version.canConvertToInt() && version.intValue() == 1 &&
                json.path("eventType").textValue() == "CANCELLATION_SETTLEMENT_REQUESTED") {
                "Unsupported cancellation settlement contract"
            }
            val paymentId = json.id("paymentId")
            val cancellationId = json.id("cancellationId")
            require(key == paymentId.toString()) { "Invalid cancellation settlement key" }
            val eventId = json.path("eventId").textValue()
            require(eventId == "$CANCELLATION_SETTLEMENT_TOPIC:$cancellationId") { "Invalid cancellation settlement event ID" }
            val requestedAt = json.path("requestedAtEpochMs")
            require(requestedAt.isIntegralNumber && requestedAt.canConvertToLong() && requestedAt.asLong() > 0) {
                "Invalid cancellation settlement timestamp"
            }
            require(json.path("currency").textValue() == "KRW") { "Only KRW cancellation settlement is supported" }
            val gross = json.amount("grossAmount")
            val net = json.amount("settlementAmount")
            require(gross.signum() < 0 && net.signum() <= 0 && net >= gross) { "Invalid cancellation settlement amounts" }
            return CancellationSettlementRequested(cancellationId, paymentId, eventId, requestedAt.asLong(), gross, net)
        }

        private fun JsonNode.id(field: String): Long {
            val value = path(field).textValue()
            val id = value?.toLongOrNull()
            require(id != null && id > 0 && id.toString() == value) { "Invalid $field" }
            return id
        }

        private fun JsonNode.amount(field: String): BigDecimal {
            val value = path(field).textValue()
            require(value != null && amountPattern.matches(value)) { "Invalid $field" }
            return value.toBigDecimal().setScale(2)
        }
    }
}
