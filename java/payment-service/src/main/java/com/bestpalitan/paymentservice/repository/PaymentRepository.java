package com.bestpalitan.paymentservice.repository;

import java.util.UUID;

import org.springframework.data.jpa.repository.JpaRepository;

import com.bestpalitan.paymentservice.model.Payment;

public interface PaymentRepository extends JpaRepository<Payment, UUID> {
    boolean existsByTransferId(UUID transferId);
}
