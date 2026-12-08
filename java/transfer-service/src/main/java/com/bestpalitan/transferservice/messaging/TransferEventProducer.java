package com.bestpalitan.transferservice.messaging;

import java.time.OffsetDateTime;
import java.util.LinkedHashMap;
import java.util.Map;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import com.bestpalitan.transferservice.model.Transfer;
import com.bestpalitan.transferservice.outbox.OutboxWriter;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

/**
 * Records transfer.requested in the transactional outbox. It does NOT talk to
 * Kafka directly: the row is written in the caller's database transaction
 * (see TransferService.createTransfer) and OutboxRelay publishes it afterwards.
 * So a saved transfer always has its event, and a rolled-back one never does.
 *
 * The event shape (field names, amount as a plain string) matches the Python
 * version's shared/events.py exactly.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class TransferEventProducer {

    private final OutboxWriter outboxWriter;

    @Value("${app.topics.transfer-requested}")
    private String topic;

    /** Must be called inside a transaction (OutboxWriter enforces this). */
    public void publishTransferRequested(Transfer transfer) {
        Map<String, Object> event = new LinkedHashMap<>();
        event.put("event_type", "transfer.requested");
        event.put("occurred_at", OffsetDateTime.now().toString());
        event.put("transfer_id", transfer.getId().toString());
        event.put("sender_account", transfer.getSenderAccount());
        event.put("receiver_account", transfer.getReceiverAccount());
        event.put("amount", transfer.getAmount().toPlainString());
        event.put("currency", transfer.getCurrency());

        outboxWriter.add(topic, transfer.getId().toString(), event);
        log.info("Queued transfer.requested in outbox (transfer_id={})", transfer.getId());
    }
}
