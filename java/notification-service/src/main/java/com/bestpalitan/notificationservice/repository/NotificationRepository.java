package com.bestpalitan.notificationservice.repository;

import java.util.List;
import java.util.UUID;

import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;

import com.bestpalitan.notificationservice.model.Notification;

public interface NotificationRepository extends JpaRepository<Notification, UUID> {
    List<Notification> findByTransferIdOrderByCreatedAtDesc(UUID transferId, Pageable pageable);

    List<Notification> findAllByOrderByCreatedAtDesc(Pageable pageable);

    boolean existsByTransferId(UUID transferId);
}
