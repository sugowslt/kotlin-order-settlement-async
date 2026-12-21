package com.sugowslt.ordersettlementasync.api

import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.clients.producer.RecordMetadata
import org.apache.kafka.common.TopicPartition
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.mockito.ArgumentMatchers.any
import org.mockito.Mockito.doAnswer
import org.mockito.Mockito.verifyNoInteractions
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc
import org.springframework.http.MediaType
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.support.SendResult
import org.springframework.test.context.bean.override.mockito.MockitoBean
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.MvcResult
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.request
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.status
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import kotlin.test.assertFalse
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

@SpringBootTest(properties = ["app.kafka.publish-timeout-ms=1500"])
@AutoConfigureMockMvc
class OrderPublicationIntegrationTest {
    @Autowired
    private lateinit var mvc: MockMvc

    @MockitoBean
    private lateinit var kafka: KafkaTemplate<String, String>

    private val sent = CompletableFuture<ProducerRecord<String, String>>()
    private val ack = CompletableFuture<SendResult<String, String>>()

    @Test
    fun `broker acknowledgement is required before PUBLISHED`() {
        val pending = startPublish()
        assertFalse(pending.response.isCommitted)
        assertFailsWith<IllegalStateException> { pending.getAsyncResult(0) }

        acknowledge()
        mvc.perform(asyncDispatch(pending))
            .andExpect(status().isAccepted)
            .andExpect(jsonPath("$.status").value("PUBLISHED"))
            .andExpect(jsonPath("$.orderId").value(123))
            .andExpect(jsonPath("$.traceId").value("trace-123"))
            .andExpect(jsonPath("$.eventId").isNotEmpty)
    }

    @Test
    fun `async producer failure is not a successful publish`() {
        val pending = startPublish()
        ack.completeExceptionally(IllegalStateException("internal broker detail"))
        expectUnconfirmed(pending)
    }

    @Test
    fun `immediate send failure is not a successful publish`() {
        doAnswer { throw IllegalStateException("internal broker detail") }
            .`when`(kafka).send(any<ProducerRecord<String, String>>())
        expectUnconfirmed(mvc.perform(order()).andExpect(request().asyncStarted()).andReturn())
    }

    @Test
    fun `ack timeout is inconclusive and a late acknowledgement cannot change the HTTP result`() {
        val pending = startPublish()
        pending.getAsyncResult(5_000)
        assertFalse(ack.isDone)
        acknowledge()
        expectUnconfirmed(pending)
    }

    @ParameterizedTest
    @ValueSource(strings = ["0", "0.001", "10.005", "100000000000000000", "1E+17"])
    fun `amounts the ledger cannot store are rejected before publication`(amount: String) {
        mvc.perform(order(amount)).andExpect(status().isBadRequest)
        verifyNoInteractions(kafka)
    }

    @Test
    fun `a stalled metadata lookup neither blocks MVC nor extends the acknowledgement deadline`() {
        val release = CountDownLatch(1)
        val finished = CountDownLatch(1)
        doAnswer { invocation ->
            try {
                sent.complete(invocation.getArgument(0))
                check(release.await(8, TimeUnit.SECONDS))
                ack
            } finally {
                finished.countDown()
            }
        }.`when`(kafka).send(any<ProducerRecord<String, String>>())

        try {
            val pending = mvc.perform(order()).andExpect(request().asyncStarted()).andReturn()
            sent.get(5, TimeUnit.SECONDS)
            pending.getAsyncResult(5_000)
            expectUnconfirmed(pending)
        } finally {
            release.countDown()
        }
        assertTrue(finished.await(5, TimeUnit.SECONDS))
        acknowledge()
    }

    @Test
    fun `fields that cannot be persisted do not reach Kafka`() {
        val tooLong = "a".repeat(101)
        val invalid = listOf(
            """{"orderId":123,"userId":456,"amount":7.00,"traceId":"$tooLong"}""",
            """{"orderId":123,"userId":456,"amount":7.00,"traceId":"trace","idempotencyKey":"$tooLong"}""",
            """{"orderId":123,"userId":456,"amount":7.00,"traceId":"trace","idempotencyKey":" "}""",
            """{"orderId":123,"userId":456,"amount":7.00,"traceId":"trace","currency":"KRWX"}""",
        )
        invalid.forEach { payload ->
            mvc.perform(post("/api/v1/events/orders").contentType(MediaType.APPLICATION_JSON).content(payload))
                .andExpect(status().isBadRequest)
        }
        verifyNoInteractions(kafka)
    }

    private fun startPublish(): MvcResult {
        doAnswer { invocation ->
            sent.complete(invocation.getArgument(0))
            ack
        }.`when`(kafka).send(any<ProducerRecord<String, String>>())
        val pending = mvc.perform(order()).andExpect(request().asyncStarted()).andReturn()
        sent.get(5, TimeUnit.SECONDS)
        return pending
    }

    private fun acknowledge() {
        val record = sent.join()
        val metadata = RecordMetadata(TopicPartition(record.topic(), 0), 1L, 0, 0L, 0, 0)
        assertTrue(ack.complete(SendResult(record, metadata)))
    }

    private fun expectUnconfirmed(pending: MvcResult) {
        val result = mvc.perform(asyncDispatch(pending))
            .andExpect(status().isServiceUnavailable)
            .andExpect(jsonPath("$.status").value("PUBLISH_UNCONFIRMED"))
            .andExpect(jsonPath("$.traceId").value("trace-123"))
            .andExpect(jsonPath("$.eventId").isNotEmpty)
            .andReturn()
        assertFalse(result.response.contentAsString.contains("internal broker detail"))
    }

    private fun order(amount: String = "99999999999999999.99") =
        post("/api/v1/events/orders")
            .contentType(MediaType.APPLICATION_JSON)
            .content("""{"orderId":123,"userId":456,"amount":$amount,"traceId":"trace-123"}""")
}
