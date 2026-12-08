package com.bestpalitan.transferservice.exception;

import java.util.UUID;

public class TransferNotFoundException extends RuntimeException {
    public TransferNotFoundException(UUID id) {
        super("transfer not found: " + id);
    }
}
