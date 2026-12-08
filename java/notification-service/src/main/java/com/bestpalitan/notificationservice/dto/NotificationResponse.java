package com.bestpalitan.notificationservice.dto;

import java.time.OffsetDateTime;
import java.util.UUID;

import com.bestpalitan.notificationservice.model.Notification;
import com.bestpalitan.notificationservice.model.NotificationStatus;

public record NotificationResponse(
        UUID id,
        UUID transferId,
        String channel,
        String recipient,
        String subject,
        String message,
        NotificationStatus status,
        OffsetDateTime createdAt
) {
    public static NotificationResponse from(Notification n) {
        return new NotificationResponse(
                n.getId(), n.getTransferId(), n.getChannel(), n.getRecipient(),
                n.getSubject(), n.getMessage(), n.getStatus(), n.getCreatedAt()
        );
    }
}
