package com.bestpalitan.paymentservice.messaging;

public record PaymentResult(boolean success, String providerReference, String failureReason) {
}
