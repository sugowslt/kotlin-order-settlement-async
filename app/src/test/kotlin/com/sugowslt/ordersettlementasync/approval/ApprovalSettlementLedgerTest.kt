package com.sugowslt.ordersettlementasync.approval

import org.apache.kafka.clients.consumer.ConsumerRecord
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc
import org.springframework.dao.DataIntegrityViolationException
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.test.context.ActiveProfiles
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.get
import java.time.Instant
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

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

    @Autowired
    private lateinit var jdbc: JdbcTemplate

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

    @Test
    fun `cancellation received before approval is booked once on its own Korean business date`() {
        val beforeMidnight = Instant.parse("2026-12-13T14:59:59.999Z")
        val midnight = beforeMidnight.plusMillis(1)
        val first = adjustment(901, 41, midnight, "-3000.00", "-2910.00")
        repeat(2) { consumer.consumeAdjustment(first) }
        mvc.get("/api/v1/approval-settlements?date=2026-12-13").andExpect {
            status { isOk() }
            jsonPath("$") { isEmpty() }
        }
        mvc.get("/api/v1/approval-settlements/adjustments?date=2026-12-14").andExpect {
            status { isOk() }
            jsonPath("$.length()") { value(1) }
            jsonPath("$[0].cancellationId") { value("901") }
            jsonPath("$[0].grossAmount") { value("-3000.00") }
            jsonPath("$[0].settlementAmount") { value("-2910.00") }
        }

        consumer.consume(record(41, beforeMidnight.toEpochMilli(), "10000.00", "9700.00"))
        consumer.consumeAdjustment(adjustment(902, 41, midnight.plusSeconds(1), "-2000.00", "-1940.00"))
        assertThatThrownBy { consumer.consumeAdjustment(adjustment(901, 41, midnight, "-3000.00", "-2800.00")) }
            .isInstanceOf(IllegalArgumentException::class.java)

        mvc.get("/api/v1/approval-settlements?date=2026-12-13").andExpect {
            status { isOk() }
            jsonPath("$.length()") { value(1) }
            jsonPath("$[0].grossAmount") { value("10000.00") }
            jsonPath("$[0].settlementAmount") { value("9700.00") }
        }
        mvc.get("/api/v1/approval-settlements/adjustments?date=2026-12-13").andExpect {
            status { isOk() }
            jsonPath("$") { isEmpty() }
        }
        mvc.get("/api/v1/approval-settlements/adjustments?date=2026-12-14").andExpect {
            status { isOk() }
            jsonPath("$.length()") { value(2) }
            jsonPath("$[0].settlementAmount") { value("-2910.00") }
            jsonPath("$[1].settlementAmount") { value("-1940.00") }
        }
    }

    @Test
    fun `redelivery after a failed insert posts only the failed adjustment`() {
        val time = Instant.parse("2026-12-15T15:00:00Z")
        val other = adjustment(903, 42, time, "-2000.00", "-1940.00")
        val retry = adjustment(904, 42, time, "-3000.00", "-2910.00")
        consumer.consumeAdjustment(other)
        val path = "/api/v1/approval-settlements/adjustments?date=2026-12-16"
        jdbc.execute("ALTER TABLE cancellation_settlements ADD CONSTRAINT reject_test_cancellation CHECK (cancellation_id <> 904)")
        try {
            assertThatThrownBy { consumer.consumeAdjustment(retry) }
                .isInstanceOf(DataIntegrityViolationException::class.java)
            mvc.get(path).andExpect {
                status { isOk() }
                jsonPath("$.length()") { value(1) }
                jsonPath("$[0].cancellationId") { value("903") }
            }
        } finally {
            jdbc.execute("ALTER TABLE cancellation_settlements DROP CONSTRAINT reject_test_cancellation")
        }

        repeat(2) { consumer.consumeAdjustment(retry) }
        mvc.get(path).andExpect {
            status { isOk() }
            jsonPath("$.length()") { value(2) }
            jsonPath("$[0].cancellationId") { value("903") }
            jsonPath("$[1].cancellationId") { value("904") }
            jsonPath("$[1].settlementAmount") { value("-2910.00") }
        }
    }

    private fun record(
        paymentId: Int,
        requestedAt: Long,
        gross: String = "100.00",
        net: String = "97.00",
    ): ConsumerRecord<String, String> {
        val id = paymentId.toString()
        val event = """{"version":1,"eventType":"SETTLEMENT_REQUESTED","eventId":"$APPROVAL_SETTLEMENT_TOPIC:$id",
            "paymentId":"$id","requestedAtEpochMs":$requestedAt,"currency":"KRW",
            "grossAmount":"$gross","settlementAmount":"$net"}"""
        return ConsumerRecord(APPROVAL_SETTLEMENT_TOPIC, 0, 0, id, event)
    }

    @Test
    fun `parallel redeliveries keep one row per cancellation and reject conflicting amounts`() {
        val time = Instant.parse("2026-12-19T03:00:00Z")
        val partial = adjustment(905, 43, time, "-3000.00", "-2910.00")
        val final = adjustment(906, 43, time.plusSeconds(1), "-7000.00", "-6790.00")
        val records = listOf(partial, final, partial, final, partial, final)
        val pool = Executors.newFixedThreadPool(records.size)
        val start = CyclicBarrier(records.size)
        try {
            val tasks = records.map { record ->
                pool.submit {
                    start.await(10, TimeUnit.SECONDS)
                    consumer.consumeAdjustment(record)
                }
            }
            tasks.forEach { it.get(15, TimeUnit.SECONDS) }
        } finally {
            pool.shutdownNow()
            pool.awaitTermination(5, TimeUnit.SECONDS)
        }
        val sql = "SELECT * FROM cancellation_settlements WHERE payment_id = 43 ORDER BY cancellation_id"
        val stored = jdbc.queryForList(sql)
        assertThat(stored).hasSize(2)
        assertThat(stored.map { it["cancellation_id"].toString() }).containsExactly("905", "906")
        assertThat(stored.map { it["settlement_amount"].toString() }).containsExactly("-2910.00", "-6790.00")
        consumer.consumeAdjustment(final)
        assertThatThrownBy {
            consumer.consumeAdjustment(adjustment(906, 43, time.plusSeconds(1), "-7000.00", "-6000.00"))
        }.isInstanceOf(IllegalArgumentException::class.java).hasMessageContaining("Conflicting")
        assertThat(jdbc.queryForList(sql)).isEqualTo(stored)
    }

    private fun adjustment(
        cancellationId: Int,
        paymentId: Int,
        requestedAt: Instant,
        gross: String,
        net: String,
    ): ConsumerRecord<String, String> {
        val event = """{"version":1,"eventType":"CANCELLATION_SETTLEMENT_REQUESTED",
            "eventId":"$CANCELLATION_SETTLEMENT_TOPIC:$cancellationId","paymentId":"$paymentId",
            "cancellationId":"$cancellationId","requestedAtEpochMs":${requestedAt.toEpochMilli()},"currency":"KRW",
            "grossAmount":"$gross","settlementAmount":"$net"}"""
        return ConsumerRecord(CANCELLATION_SETTLEMENT_TOPIC, 0, 0, paymentId.toString(), event)
    }
}
