package com.sugowslt.ordersettlementasync.approval

import org.apache.kafka.clients.consumer.ConsumerRecord
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc
import org.springframework.test.context.ActiveProfiles
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.get
import java.time.Instant

@SpringBootTest(
    properties = [
        "app.approval-settlement.consumer-enabled=false",
        "spring.datasource.url=jdbc:h2:mem:approval_actual_test;MODE=MySQL;DB_CLOSE_DELAY=-1",
    ],
)
@AutoConfigureMockMvc
@ActiveProfiles("approval-settlement")
class ApprovalSettlementLedgerTest {
    @Autowired
    private lateinit var consumer: ApprovalSettlementConsumer

    @Autowired
    private lateinit var mvc: MockMvc

    @Test
    fun `consuming the same event twice posts one actual approval on its Korean business date`() {
        val event = record(1, Instant.parse("2026-12-09T15:00:00Z").toEpochMilli())
        repeat(2) { consumer.consume(event) }
        consumer.consume(record(11, Instant.parse("2026-12-09T14:59:59.999Z").toEpochMilli()))

        mvc.get("/api/v1/approval-settlements?date=2026-12-10").andExpect {
            status { isOk() }
            jsonPath("$.length()") { value(1) }
            jsonPath("$[0].paymentId") { value("1") }
            jsonPath("$[0].grossAmount") { value("100.00") }
            jsonPath("$[0].settlementAmount") { value("97.00") }
        }
        mvc.get("/api/v1/approval-settlements?date=2026-12-09").andExpect {
            status { isOk() }
            jsonPath("$.length()") { value(1) }
            jsonPath("$[0].paymentId") { value("11") }
        }
    }

    @Test
    fun `a conflicting event keeps the first amount committed`() {
        val original = record(2, Instant.parse("2026-12-11T03:00:00Z").toEpochMilli())
        consumer.consume(original)
        assertThatThrownBy {
            consumer.consume(ConsumerRecord(original.topic(), 0, 1, "2", original.value().replace("97.00", "90.00")))
        }.isInstanceOf(IllegalArgumentException::class.java).hasMessageContaining("Conflicting")
        mvc.get("/api/v1/approval-settlements?date=2026-12-11").andExpect {
            status { isOk() }
            jsonPath("$.length()") { value(1) }
            jsonPath("$[0].settlementAmount") { value("97.00") }
        }
    }

    @Test
    fun `a wrong schema version key or currency is rejected before posting`() {
        val event = record(3, Instant.parse("2026-12-12T03:00:00Z").toEpochMilli())
        assertThatThrownBy { ApprovalSettlementRequested.parse(event.value(), "4") }
            .isInstanceOf(IllegalArgumentException::class.java)
        assertThatThrownBy { ApprovalSettlementRequested.parse(event.value().replace("\"version\":1", "\"version\":2"), "3") }
            .isInstanceOf(IllegalArgumentException::class.java)
        assertThatThrownBy { ApprovalSettlementRequested.parse(event.value().replace("KRW", "USD"), "3") }
            .isInstanceOf(IllegalArgumentException::class.java)
        mvc.get("/api/v1/approval-settlements?date=2026-12-12").andExpect {
            status { isOk() }
            jsonPath("$") { isEmpty() }
        }
    }

    private fun record(paymentId: Int, requestedAt: Long): ConsumerRecord<String, String> {
        val id = paymentId.toString()
        val event = """{"version":1,"eventType":"SETTLEMENT_REQUESTED","eventId":"$APPROVAL_SETTLEMENT_TOPIC:$id",
            "paymentId":"$id","requestedAtEpochMs":$requestedAt,"currency":"KRW",
            "grossAmount":"100.00","settlementAmount":"97.00"}"""
        return ConsumerRecord(APPROVAL_SETTLEMENT_TOPIC, 0, 0, id, event)
    }
}
