package com.sugowslt.ordersettlementasync.approval

import org.springframework.context.annotation.Profile
import org.springframework.format.annotation.DateTimeFormat
import org.springframework.web.bind.annotation.GetMapping
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RequestParam
import org.springframework.web.bind.annotation.RestController
import java.time.LocalDate

@RestController
@Profile("approval-settlement")
@RequestMapping("/api/v1/approval-settlements")
class ApprovalSettlementController(
    private val ledger: ApprovalSettlementLedger,
    private val adjustments: CancellationSettlementLedger,
) {
    @GetMapping
    fun actual(@RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) date: LocalDate) =
        ledger.findByDate(date)

    @GetMapping("/adjustments")
    fun actualAdjustments(@RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE) date: LocalDate) =
        adjustments.findByDate(date)
}
