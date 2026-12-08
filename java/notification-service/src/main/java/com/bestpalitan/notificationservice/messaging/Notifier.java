package com.bestpalitan.notificationservice.messaging;

import org.springframework.stereotype.Component;

import lombok.extern.slf4j.Slf4j;

/**
 * Notification "sending" is simulated with structured logging. Swap this out
 * for a real email/SMS/push provider (SES, Twilio, FCM, ...) later without
 * touching the Kafka consumer wiring.
 */
@Component
@Slf4j
public class Notifier {

    public record Content(String subject, String message) {
    }

    public boolean send(String recipient, String subject, String message) {
        log.info("Sending notification to {} | subject={} | message={}", recipient, subject, message);
        return true;
    }

    public Content buildSuccessMessage(String transferId, String amount, String currency, String receiverAccount) {
        String subject = "Your transfer was completed";
        String message = "Your transfer of %s %s to %s (reference %s) has completed successfully."
                .formatted(amount, currency, receiverAccount, transferId);
        return new Content(subject, message);
    }

    public Content buildFailureMessage(String transferId, String amount, String currency, String failureReason) {
        String subject = "Your transfer could not be completed";
        String reason = failureReason != null ? failureReason : "an unexpected error";
        String message = "Your transfer of %s %s (reference %s) failed: %s. No funds were moved."
                .formatted(amount, currency, transferId, reason);
        return new Content(subject, message);
    }
}
