package com.bestpalitan.paymentservice.messaging;

import java.math.BigDecimal;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Payment simulation logic -- stands in for a real acquiring bank / card
 * network / PSP integration. Mirrors payment-service/app/processor.py in
 * the Python version:
 *   - amounts above payment.max-amount are declined as over-limit
 *   - a small random percentage of otherwise-valid payments are declined,
 *     simulating a provider-side decline
 */
@Component
public class PaymentProcessor {

    private final BigDecimal maxAmount;
    private final double randomFailureRate;

    public PaymentProcessor(
            @Value("${app.payment.max-amount}") String maxAmount,
            @Value("${app.payment.random-failure-rate}") double randomFailureRate) {
        this.maxAmount = new BigDecimal(maxAmount);
        this.randomFailureRate = randomFailureRate;
    }

    public PaymentResult process(BigDecimal amount) {
        String providerReference = "SIM-" + UUID.randomUUID().toString().replace("-", "")
                .substring(0, 12).toUpperCase();

        if (amount.compareTo(BigDecimal.ZERO) <= 0) {
            return new PaymentResult(false, providerReference, "INVALID_AMOUNT");
        }
        if (amount.compareTo(maxAmount) > 0) {
            return new PaymentResult(false, providerReference, "AMOUNT_LIMIT_EXCEEDED");
        }
        if (ThreadLocalRandom.current().nextDouble() < randomFailureRate) {
            return new PaymentResult(false, providerReference, "PROVIDER_DECLINED");
        }
        return new PaymentResult(true, providerReference, null);
    }
}
