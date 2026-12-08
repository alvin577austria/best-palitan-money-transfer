package com.bestpalitan.transferservice.outbox;

import java.time.OffsetDateTime;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.PrePersist;
import jakarta.persistence.Table;

import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

/**
 * Transactional outbox row. Inserted in the SAME database transaction as the
 * business change; {@link OutboxRelay} publishes it to Kafka afterwards and
 * stamps publishedAt. Same table/columns as the Python version's outbox_events.
 */
@Entity
@Table(name = "outbox_events", indexes = @Index(name = "ix_outbox_pending", columnList = "producer, published_at, id"))
@Getter
@Setter
@NoArgsConstructor
public class OutboxEvent {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(nullable = false, length = 64)
    private String producer;

    @Column(nullable = false, length = 128)
    private String topic;

    @Column(length = 128)
    private String eventKey;

    @Column(nullable = false, columnDefinition = "text")
    private String payload;

    @Column(nullable = false, updatable = false)
    private OffsetDateTime createdAt;

    private OffsetDateTime publishedAt;

    @PrePersist
    void onCreate() {
        this.createdAt = OffsetDateTime.now();
    }
}
