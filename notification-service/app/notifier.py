"""
Notification "sending" is simulated with structured logging. Swap this out
for a real email/SMS/push provider (SES, Twilio, FCM, ...) later without
touching the Kafka consumer wiring.
"""
import logging

logger = logging.getLogger("notification-service.notifier")


def send_notification(*, recipient: str, subject: str, message: str) -> bool:
    """Returns True if 'sent' successfully. Simulated: always succeeds."""
    logger.info("Sending notification to %s | subject=%r | message=%r", recipient, subject, message)
    return True


def build_success_message(transfer_id: str, amount: str, currency: str, receiver_account: str) -> tuple[str, str]:
    subject = "Your transfer was completed"
    message = (
        f"Your transfer of {amount} {currency} to {receiver_account} "
        f"(reference {transfer_id}) has completed successfully."
    )
    return subject, message


def build_failure_message(transfer_id: str, amount: str, currency: str, failure_reason: str | None) -> tuple[str, str]:
    subject = "Your transfer could not be completed"
    reason = failure_reason or "an unexpected error"
    message = (
        f"Your transfer of {amount} {currency} (reference {transfer_id}) failed: {reason}. "
        f"No funds were moved."
    )
    return subject, message
