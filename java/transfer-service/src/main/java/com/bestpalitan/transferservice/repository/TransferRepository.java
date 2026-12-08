package com.bestpalitan.transferservice.repository;

import java.util.UUID;

import org.springframework.data.jpa.repository.JpaRepository;

import com.bestpalitan.transferservice.model.Transfer;

public interface TransferRepository extends JpaRepository<Transfer, UUID> {
}
