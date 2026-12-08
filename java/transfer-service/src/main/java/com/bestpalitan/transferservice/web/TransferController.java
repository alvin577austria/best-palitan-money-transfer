package com.bestpalitan.transferservice.web;

import java.util.UUID;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import com.bestpalitan.transferservice.dto.TransferCreateRequest;
import com.bestpalitan.transferservice.dto.TransferListResponse;
import com.bestpalitan.transferservice.dto.TransferResponse;
import com.bestpalitan.transferservice.service.TransferService;

import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;

@RestController
@RequestMapping("/api/v1/transfers")
@RequiredArgsConstructor
public class TransferController {

    private final TransferService transferService;

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public TransferResponse createTransfer(@Valid @RequestBody TransferCreateRequest request) {
        return transferService.createTransfer(request);
    }

    @GetMapping("/{id}")
    public TransferResponse getTransfer(@PathVariable UUID id) {
        return transferService.getTransfer(id);
    }

    @GetMapping
    public TransferListResponse listTransfers(
            @RequestParam(required = false) String account,
            @RequestParam(defaultValue = "20") int limit,
            @RequestParam(defaultValue = "0") int offset) {
        int cappedLimit = Math.min(Math.max(limit, 1), 100);
        int flooredOffset = Math.max(offset, 0);
        return transferService.listTransfers(account, cappedLimit, flooredOffset);
    }
}
