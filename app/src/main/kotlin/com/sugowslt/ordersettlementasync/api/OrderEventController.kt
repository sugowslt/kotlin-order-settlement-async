package com.sugowslt.ordersettlementasync.api

import com.sugowslt.ordersettlementasync.event.OrderCreatedEvent
import com.sugowslt.ordersettlementasync.kafka.OrderEventProducer
import jakarta.validation.Valid
import jakarta.validation.constraints.DecimalMin
import jakarta.validation.constraints.Digits
import jakarta.validation.constraints.NotBlank
import jakarta.validation.constraints.Pattern
import jakarta.validation.constraints.Positive
import jakarta.validation.constraints.Size
import org.springframework.beans.factory.annotation.Value
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController
import org.springframework.validation.annotation.Validated
import java.math.BigDecimal
import java.time.Instant
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit

@RestController
@Validated
@RequestMapping("/api/v1/events")
class OrderEventController(
	private val orderEventProducer: OrderEventProducer,
	@Value("\${app.kafka.publish-timeout-ms:5000}") private val publishTimeoutMs: Long,
) {

	@PostMapping("/orders")
	fun publishOrderCreated(
		@Valid @RequestBody request: PublishOrderEventRequest,
	): CompletableFuture<ResponseEntity<PublishOrderEventResponse>> {
		val eventId = "evt-order-created-${UUID.randomUUID()}"
		val event = OrderCreatedEvent(
			eventId = eventId,
			occurredAt = Instant.now().toString(),
			traceId = request.traceId,
			orderId = request.orderId,
			userId = request.userId,
			amount = request.amount,
			currency = request.currency,
			idempotencyKey = request.idempotencyKey ?: "order-create-${request.orderId}",
			forceFail = request.forceFail,
		)

		return orderEventProducer.publish(event)
			.orTimeout(publishTimeoutMs, TimeUnit.MILLISECONDS)
			.handle { _, failure ->
				// A timeout cannot distinguish a lost record from a delayed broker acknowledgement.
				val confirmed = failure == null
				val status = if (confirmed) HttpStatus.ACCEPTED else HttpStatus.SERVICE_UNAVAILABLE
				ResponseEntity.status(status).body(
					PublishOrderEventResponse(
						eventId = event.eventId,
						orderId = event.orderId,
						traceId = event.traceId,
						status = if (confirmed) "PUBLISHED" else "PUBLISH_UNCONFIRMED",
					),
				)
			}
	}
}

data class PublishOrderEventRequest(
	@field:Positive
	val orderId: Long,
	@field:Positive
	val userId: Long,
	@field:DecimalMin(value = "0.01")
	@field:Digits(integer = 17, fraction = 2)
	val amount: BigDecimal,
	@field:Pattern(regexp = "[A-Za-z]{3}")
	val currency: String = "KRW",
	@field:NotBlank
	@field:Size(max = 100)
	val traceId: String,
	@field:Size(max = 100)
	@field:Pattern(regexp = "(?sU).*\\S.*")
	val idempotencyKey: String? = null,
	val forceFail: Boolean = false,
)

data class PublishOrderEventResponse(
	val eventId: String,
	val orderId: Long,
	val traceId: String,
	val status: String,
)
