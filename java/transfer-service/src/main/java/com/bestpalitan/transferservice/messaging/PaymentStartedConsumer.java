package com.bestpalitan.transferservice.messaging;

import java.util.Map;
import java.util.UUID;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import com.bestpalitan.transferservice.service.TransferService;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

/**
 * payment.started -> PENDING becomes PROCESSING. Own consumer group, separate
 * from the payment.result one. Guarded in TransferService so it can never
 * regress a COMPLETED/FAILED transfer when the two topics arrive out of order.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class PaymentStartedConsumer {

    private final TransferService transferService;

    @KafkaListener(topics = "${app.topics.payment-started}", groupId = "transfer-service-processing-updater")
    public void onMessage(Map<String, Object> event) {
        UUID transferId = UUID.fromString((String) event.get("transfer_id"));
        if (transferService.markProcessing(transferId)) {
            log.info("Transfer {} is now PROCESSING", transferId);
        }
    }
}
