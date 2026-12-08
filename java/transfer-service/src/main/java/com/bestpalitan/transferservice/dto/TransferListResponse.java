package com.bestpalitan.transferservice.dto;

import java.util.List;

public record TransferListResponse(List<TransferResponse> items, long count) {
}
