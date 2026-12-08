package com.bestpalitan.transferservice.outbox;

import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, Long> {

    /**
     * Locks a batch of unpublished rows for one producer. SKIP LOCKED means
     * several replicas of a service never publish the same row at once.
     */
    @Query(value = "SELECT * FROM outbox_events WHERE producer = :producer AND published_at IS NULL "
            + "ORDER BY id LIMIT :batchSize FOR UPDATE SKIP LOCKED", nativeQuery = true)
    List<OutboxEvent> lockPending(@Param("producer") String producer, @Param("batchSize") int batchSize);
}
