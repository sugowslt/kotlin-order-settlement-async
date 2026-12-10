package com.sugowslt.ordersettlementasync.approval

import org.springframework.context.annotation.Profile
import org.springframework.dao.DuplicateKeyException
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.jdbc.core.RowMapper
import org.springframework.stereotype.Service
import java.sql.ResultSet
import java.time.LocalDate
import java.time.ZoneId

@Service
@Profile("approval-settlement")
class ApprovalSettlementLedger(private val jdbc: JdbcTemplate) {
    fun record(event: ApprovalSettlementRequested) {
        try {
            jdbc.update(
                """
                    INSERT INTO approval_settlements
                    (payment_id, event_id, requested_at_epoch_ms, recorded_at_epoch_ms, currency, gross_amount, settlement_amount)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                """.trimIndent(),
                event.paymentId, event.eventId, event.requestedAtEpochMs, System.currentTimeMillis(),
                event.currency, event.grossAmount, event.settlementAmount,
            )
        } catch (ex: DuplicateKeyException) {
            val existing = jdbc.query(
                "SELECT * FROM approval_settlements WHERE payment_id = ?",
                rowMapper,
                event.paymentId,
            ).singleOrNull() ?: throw ex

            require(existing.eventId == event.eventId && existing.requestedAtEpochMs == event.requestedAtEpochMs &&
                existing.currency == event.currency && existing.grossAmount.toBigDecimal().compareTo(event.grossAmount) == 0 &&
                existing.settlementAmount.toBigDecimal().compareTo(event.settlementAmount) == 0) {
                "Conflicting approval settlement for payment ${event.paymentId}"
            }
        }
    }

    fun findByDate(date: LocalDate): List<RecordedApprovalSettlement> = jdbc.query(
        """
            SELECT * FROM approval_settlements
            WHERE requested_at_epoch_ms >= ? AND requested_at_epoch_ms < ?
            ORDER BY payment_id
        """.trimIndent(),
        rowMapper,
        date.atStartOfDay(businessZone).toInstant().toEpochMilli(),
        date.plusDays(1).atStartOfDay(businessZone).toInstant().toEpochMilli(),
    )

    private companion object {
        val businessZone: ZoneId = ZoneId.of("Asia/Seoul")

        val rowMapper = RowMapper { row: ResultSet, _: Int ->
            RecordedApprovalSettlement(
                paymentId = row.getLong("payment_id").toString(),
                eventId = row.getString("event_id"),
                requestedAtEpochMs = row.getLong("requested_at_epoch_ms"),
                recordedAtEpochMs = row.getLong("recorded_at_epoch_ms"),
                currency = row.getString("currency"),
                grossAmount = row.getBigDecimal("gross_amount").toPlainString(),
                settlementAmount = row.getBigDecimal("settlement_amount").toPlainString(),
            )
        }
    }
}

data class RecordedApprovalSettlement(
    val paymentId: String,
    val eventId: String,
    val requestedAtEpochMs: Long,
    val recordedAtEpochMs: Long,
    val currency: String,
    val grossAmount: String,
    val settlementAmount: String,
)
