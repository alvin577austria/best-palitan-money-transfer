package com.bestpalitan.transferservice.service;

import java.util.List;
import java.util.UUID;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import com.bestpalitan.transferservice.dto.TransferCreateRequest;
import com.bestpalitan.transferservice.dto.TransferListResponse;
import com.bestpalitan.transferservice.dto.TransferResponse;
import com.bestpalitan.transferservice.exception.BadRequestException;
import com.bestpalitan.transferservice.exception.TransferNotFoundException;
import com.bestpalitan.transferservice.messaging.TransferEventProducer;
import com.bestpalitan.transferservice.model.Transfer;
import com.bestpalitan.transferservice.model.TransferStatus;
import com.bestpalitan.transferservice.repository.TransferQueryRepository;
import com.bestpalitan.transferservice.repository.TransferRepository;

import lombok.RequiredArgsConstructor;

@Service
@RequiredArgsConstructor
public class TransferService {

    private final TransferRepository transferRepository;
    private final TransferQueryRepository transferQueryRepository;
    private final TransferEventProducer eventProducer;

    @Transactional
    public TransferResponse createTransfer(TransferCreateRequest request) {
        if (request.senderAccount().equals(request.receiverAccount())) {
            throw new BadRequestException("sender_account and receiver_account must differ");
        }

        Transfer transfer = new Transfer();
        transfer.setSenderAccount(request.senderAccount());
        transfer.setReceiverAccount(request.receiverAccount());
        transfer.setAmount(request.amount());
        transfer.setCurrency(request.currency());
        transfer.setNote(request.note());
        transfer.setStatus(TransferStatus.PENDING);

        transfer = transferRepository.save(transfer);
        eventProducer.publishTransferRequested(transfer);

        return TransferResponse.from(transfer);
    }

    public TransferResponse getTransfer(UUID id) {
        Transfer transfer = transferRepository.findById(id)
                .orElseThrow(() -> new TransferNotFoundException(id));
        return TransferResponse.from(transfer);
    }

    public TransferListResponse listTransfers(String account, int limit, int offset) {
        List<TransferResponse> items = transferQueryRepository.search(account, limit, offset).stream()
                .map(TransferResponse::from)
                .toList();
        long count = transferQueryRepository.count(account);
        return new TransferListResponse(items, count);
    }

    /**
     * PENDING -> PROCESSING only. Returns true if the status actually changed.
     * Never regresses a final status: payment.started and payment.result travel
     * on different topics, so the result can arrive first.
     */
    @Transactional
    public boolean markProcessing(UUID transferId) {
        return transferRepository.findById(transferId)
                .filter(transfer -> transfer.getStatus() == TransferStatus.PENDING)
                .map(transfer -> {
                    transfer.setStatus(TransferStatus.PROCESSING);
                    transferRepository.save(transfer);
                    return true;
                }).orElse(false);
    }

    /** Idempotent. Returns true if a matching transfer was found and updated. */
    @Transactional
    public boolean applyPaymentResult(UUID transferId, boolean success, String failureReason) {
        return transferRepository.findById(transferId).map(transfer -> {
            transfer.setStatus(success ? TransferStatus.COMPLETED : TransferStatus.FAILED);
            transfer.setFailureReason(success ? null : failureReason);
            transferRepository.save(transfer);
            return true;
        }).orElse(false);
    }
}
