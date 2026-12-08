package com.bestpalitan.paymentservice.messaging;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import com.bestpalitan.paymentservice.model.Payment;
import com.bestpalitan.paymentservice.model.PaymentStatus;
import com.bestpalitan.paymentservice.outbox.OutboxWriter;
import com.bestpalitan.paymentservice.repository.PaymentRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

/**
 * Consumes transfer.requested, simulates processing the payment, and persists a
 * Payment record plus a payment.result outbox event in ONE transaction.
 *
 * Kafka delivery is at-least-once, so this is idempotent: payments has a unique
 * transfer_id and a redelivered event is skipped (its result event is already in
 * the outbox from the first, committed attempt). If two deliveries race, the
 * loser's commit fails on the unique constraint; Spring Kafka's default error
 * handler retries it and the existsByTransferId check then skips it.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class TransferRequestedConsumer {

    private final PaymentProcessor paymentProcessor;
    private final PaymentRepository paymentRepository;
    private final OutboxWriter outboxWriter;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${app.topics.payment-started}")
    private String paymentStartedTopic;

    @Value("${app.topics.payment-result}")
    private String paymentResultTopic;

    @KafkaListener(topics = "${app.topics.transfer-requested}", groupId = "${spring.kafka.consumer.group-id}")
    @Transactional
    public void onMessage(Map<String, Object> event) {
        UUID transferId = UUID.fromString((String) event.get("transfer_id"));
        String senderAccount = (String) event.get("sender_account");
        String receiverAccount = (String) event.get("receiver_account");
        BigDecimal amount = new BigDecimal((String) event.get("amount"));
        String currency = (String) event.get("currency");

        if (paymentRepository.existsByTransferId(transferId)) {
            log.info("Duplicate transfer.requested for transfer_id={} ignored", transferId);
            return;
        }

        log.info("Processing payment for transfer_id={} amount={} {}", transferId, amount, currency);

        // Informational status hint (PENDING -> PROCESSING). Deliberately NOT via the
        // outbox: losing it is harmless and transfer-service never lets it regress a
        // final status. It must never block the payment itself.
        try {
            Map<String, Object> started = new LinkedHashMap<>();
            started.put("event_type", "payment.started");
            started.put("occurred_at", OffsetDateTime.now().toString());
            started.put("transfer_id", transferId.toString());
            kafkaTemplate.send(paymentStartedTopic, transferId.toString(), started);
        } catch (Exception e) {
            log.warn("Could not publish payment.started for {}: {}", transferId, e.toString());
        }

        PaymentResult result = paymentProcessor.process(amount);

        Payment payment = new Payment();
        payment.setTransferId(transferId);
        payment.setAmount(amount);
        payment.setCurrency(currency);
        payment.setStatus(result.success() ? PaymentStatus.SUCCESS : PaymentStatus.FAILED);
        payment.setProviderReference(result.providerReference());
        payment.setFailureReason(result.failureReason());
        payment = paymentRepository.save(payment);

        Map<String, Object> outEvent = new LinkedHashMap<>();
        outEvent.put("event_type", "payment.result");
        outEvent.put("occurred_at", OffsetDateTime.now().toString());
        outEvent.put("transfer_id", transferId.toString());
        outEvent.put("payment_id", payment.getId().toString());
        outEvent.put("status", result.success() ? "SUCCESS" : "FAILED");
        outEvent.put("amount", amount.toPlainString());
        outEvent.put("currency", currency);
        outEvent.put("provider_reference", result.providerReference());
        outEvent.put("sender_account", senderAccount);
        outEvent.put("receiver_account", receiverAccount);
        outEvent.put("failure_reason", result.failureReason());

        // Same transaction as the payment row; OutboxRelay publishes it after commit.
        outboxWriter.add(paymentResultTopic, transferId.toString(), outEvent);
        log.info("Payment {} for transfer_id={} -> {}", payment.getId(), transferId, payment.getStatus());
    }
}
