package com.bestpalitan.transferservice.messaging;

import java.util.Map;
import java.util.UUID;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import com.bestpalitan.transferservice.service.TransferService;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

/**
 * Keeps transfer status in sync with payment outcomes. Subscribes to
 * payment.result under its own consumer group (transfer-service-status-updater)
 * so it receives every message independently of notification-service.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class PaymentResultConsumer {

    private final TransferService transferService;

    @KafkaListener(topics = "${app.topics.payment-result}", groupId = "${spring.kafka.consumer.group-id}")
    public void onMessage(Map<String, Object> event) {
        UUID transferId = UUID.fromString((String) event.get("transfer_id"));
        String status = (String) event.get("status");
        String failureReason = (String) event.get("failure_reason");

        boolean success = "SUCCESS".equals(status);
        boolean updated = transferService.applyPaymentResult(transferId, success, failureReason);
        if (!updated) {
            log.warn("payment.result for unknown transfer_id={}", transferId);
        } else {
            log.info("Transfer {} updated to status={}", transferId, success ? "COMPLETED" : "FAILED");
        }
    }
}
