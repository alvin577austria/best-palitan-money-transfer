package com.bestpalitan.notificationservice.messaging;

import java.util.Map;
import java.util.UUID;

import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import com.bestpalitan.notificationservice.model.Notification;
import com.bestpalitan.notificationservice.model.NotificationStatus;
import com.bestpalitan.notificationservice.repository.NotificationRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

/**
 * Consumes payment.result and simulates sending a notification to the
 * sender, persisting a record of it for auditing / debugging via
 * GET /api/v1/notifications.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class PaymentResultConsumer {

    private final Notifier notifier;
    private final NotificationRepository notificationRepository;

    @KafkaListener(topics = "${app.topics.payment-result}", groupId = "${spring.kafka.consumer.group-id}")
    public void onMessage(Map<String, Object> event) {
        UUID transferId = UUID.fromString((String) event.get("transfer_id"));
        String status = (String) event.get("status");
        String amount = (String) event.get("amount");
        String currency = (String) event.get("currency");
        String senderAccount = (String) event.get("sender_account");
        String receiverAccount = (String) event.get("receiver_account");
        String failureReason = (String) event.get("failure_reason");

        // At-least-once delivery: skip if this transfer was already notified.
        if (notificationRepository.existsByTransferId(transferId)) {
            log.info("Duplicate payment.result for transfer_id={} ignored", transferId);
            return;
        }

        // In this starter, "recipient" is just the sender's account identifier;
        // a real system would look up a verified email/phone from a user-profile store.
        String recipient = senderAccount;

        Notifier.Content content = "SUCCESS".equals(status)
                ? notifier.buildSuccessMessage(transferId.toString(), amount, currency, receiverAccount)
                : notifier.buildFailureMessage(transferId.toString(), amount, currency, failureReason);

        boolean sent = notifier.send(recipient, content.subject(), content.message());

        Notification notification = new Notification();
        notification.setTransferId(transferId);
        notification.setChannel("EMAIL");
        notification.setRecipient(recipient);
        notification.setSubject(content.subject());
        notification.setMessage(content.message());
        notification.setStatus(sent ? NotificationStatus.SENT : NotificationStatus.FAILED);
        try {
            notification = notificationRepository.save(notification);
        } catch (DataIntegrityViolationException e) {
            // A concurrent duplicate won the race on the unique transfer_id.
            log.info("Concurrent duplicate for transfer_id={} ignored", transferId);
            return;
        }

        log.info("Notification {} recorded for transfer_id={}", notification.getId(), transferId);
    }
}
