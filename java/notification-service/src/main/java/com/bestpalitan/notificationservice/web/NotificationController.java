package com.bestpalitan.notificationservice.web;

import java.util.List;
import java.util.UUID;

import org.springframework.data.domain.PageRequest;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.bestpalitan.notificationservice.dto.NotificationResponse;
import com.bestpalitan.notificationservice.repository.NotificationRepository;

import lombok.RequiredArgsConstructor;

/** Debugging/demo endpoint so you can see what would have been emailed/texted. */
@RestController
@RequestMapping("/api/v1/notifications")
@RequiredArgsConstructor
public class NotificationController {

    private final NotificationRepository notificationRepository;

    @GetMapping
    public List<NotificationResponse> list(
            @RequestParam(required = false) UUID transferId,
            @RequestParam(defaultValue = "20") int limit) {
        int cappedLimit = Math.min(Math.max(limit, 1), 100);
        var pageable = PageRequest.of(0, cappedLimit);

        var notifications = transferId != null
                ? notificationRepository.findByTransferIdOrderByCreatedAtDesc(transferId, pageable)
                : notificationRepository.findAllByOrderByCreatedAtDesc(pageable);

        return notifications.stream().map(NotificationResponse::from).toList();
    }
}
