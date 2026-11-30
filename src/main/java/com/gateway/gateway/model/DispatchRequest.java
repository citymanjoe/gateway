package com.gateway.gateway.model;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Size;
import java.util.List;
import java.util.Map;

// Incoming Bulk API Payload (up to 1,000 messages per HTTP call)
public record DispatchRequest(
        @NotBlank String channel,       // "SMS" or "EMAIL"
        @NotBlank String trafficType,   // "TRANSACTIONAL" or "PROMOTIONAL"
        @NotBlank String senderId,
        String webhookUrl,
        @NotEmpty @Size(max = 1000) @Valid List<RecipientItem> items
) {
    public record RecipientItem(
            @NotBlank String clientMsgId,
            @NotBlank String recipient, // MSISDN (234803...) or Email
            String subject,             // Email only
            @NotBlank String body,
            Map<String, String> templateVars
    ) {}
}
