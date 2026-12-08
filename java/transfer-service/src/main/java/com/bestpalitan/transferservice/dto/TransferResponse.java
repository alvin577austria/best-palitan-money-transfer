package com.bestpalitan.transferservice.dto;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.util.UUID;

import com.bestpalitan.transferservice.model.Transfer;
import com.bestpalitan.transferservice.model.TransferStatus;

public record TransferResponse(
        UUID id,
        String senderAccount,
        String receiverAccount,
        BigDecimal amount,
        String currency,
        String note,
        TransferStatus status,
        String failureReason,
        OffsetDateTime createdAt,
        OffsetDateTime updatedAt
) {
    public static TransferResponse from(Transfer t) {
        return new TransferResponse(
                t.getId(),
                t.getSenderAccount(),
                t.getReceiverAccount(),
                t.getAmount(),
                t.getCurrency(),
                t.getNote(),
                t.getStatus(),
                t.getFailureReason(),
                t.getCreatedAt(),
                t.getUpdatedAt()
        );
    }
}
