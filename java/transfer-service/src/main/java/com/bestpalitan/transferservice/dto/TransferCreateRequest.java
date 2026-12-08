package com.bestpalitan.transferservice.dto;

import java.math.BigDecimal;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

/**
 * Field names are camelCase here but serialize as snake_case on the wire
 * (see spring.jackson.property-naming-strategy), so the JSON body is
 * identical to the Python service's: sender_account, receiver_account, ...
 */
public record TransferCreateRequest(
        @NotBlank @Size(max = 64) String senderAccount,
        @NotBlank @Size(max = 64) String receiverAccount,
        @NotNull @DecimalMin(value = "0.0", inclusive = false) BigDecimal amount,
        @Size(min = 3, max = 3) String currency,
        @Size(max = 500) String note
) {
    public TransferCreateRequest {
        if (currency == null || currency.isBlank()) {
            currency = "USD";
        }
        currency = currency.toUpperCase();
    }
}
