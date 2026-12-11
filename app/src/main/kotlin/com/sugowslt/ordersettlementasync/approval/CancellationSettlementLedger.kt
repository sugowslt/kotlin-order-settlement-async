package com.sugowslt.ordersettlementasync.approval

import org.springframework.context.annotation.Profile
import org.springframework.dao.DuplicateKeyException
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.jdbc.core.RowMapper
import org.springframework.stereotype.Service
import java.time.LocalDate
import java.time.ZoneId

@Service
@Profile("approval-settlement")
class CancellationSettlementLedger(private val jdbc: JdbcTemplate) {
    fun record(event: CancellationSettlementRequested) {
        try {
            jdbc.update(
                """
                    INSERT INTO cancellation_settlements
                    (cancellation_id, payment_id, event_id, requested_at_epoch_ms, recorded_at_epoch_ms, gross_amount, settlement_amount)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                """.trimIndent(),
                event.cancellationId, event.paymentId, event.eventId, event.requestedAtEpochMs,
                System.currentTimeMillis(), event.grossAmount, event.settlementAmount,
            )
        } catch (ex: DuplicateKeyException) {
            val existing = jdbc.query(
                "SELECT * FROM cancellation_settlements WHERE cancellation_id = ?",
                rowMapper,
                event.cancellationId,
            ).singleOrNull() ?: throw ex

            require(existing.paymentId == event.paymentId.toString() && existing.eventId == event.eventId &&
                existing.requestedAtEpochMs == event.requestedAtEpochMs &&
                existing.grossAmount.toBigDecimal().compareTo(event.grossAmount) == 0 &&
                existing.settlementAmount.toBigDecimal().compareTo(event.settlementAmount) == 0) {
                "Conflicting settlement adjustment for cancellation ${event.cancellationId}"
            }
        }
    }

    fun findByDate(date: LocalDate): List<RecordedCancellationSettlement> = jdbc.query(
        """
            SELECT * FROM cancellation_settlements
            WHERE requested_at_epoch_ms >= ? AND requested_at_epoch_ms < ?
            ORDER BY cancellation_id
        """.trimIndent(),
        rowMapper,
        date.atStartOfDay(businessZone).toInstant().toEpochMilli(),
        date.plusDays(1).atStartOfDay(businessZone).toInstant().toEpochMilli(),
    )

    private companion object {
        val businessZone: ZoneId = ZoneId.of("Asia/Seoul")

        val rowMapper = RowMapper { row, _ ->
            RecordedCancellationSettlement(
                cancellationId = row.getLong("cancellation_id").toString(),
                paymentId = row.getLong("payment_id").toString(),
                eventId = row.getString("event_id"),
                requestedAtEpochMs = row.getLong("requested_at_epoch_ms"),
                recordedAtEpochMs = row.getLong("recorded_at_epoch_ms"),
                grossAmount = row.getBigDecimal("gross_amount").toPlainString(),
                settlementAmount = row.getBigDecimal("settlement_amount").toPlainString(),
            )
        }
    }
}

data class RecordedCancellationSettlement(
    val cancellationId: String,
    val paymentId: String,
    val eventId: String,
    val requestedAtEpochMs: Long,
    val recordedAtEpochMs: Long,
    val grossAmount: String,
    val settlementAmount: String,
    val currency: String = "KRW",
)
