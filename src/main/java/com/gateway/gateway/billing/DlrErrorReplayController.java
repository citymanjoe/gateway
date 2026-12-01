package com.gateway.gateway.billing;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Size;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.Authentication;

import java.util.List;
import java.util.Map;

@Slf4j
@RestController
@RequestMapping("/api/v1/admin/dlq/dlr")
public class DlrErrorReplayController {

    private final DlrErrorReplayService replayService;

    public DlrErrorReplayController(DlrErrorReplayService replayService) {
        this.replayService = replayService;
    }

    /**
     * Lists unresolved ClickHouse DLR dead-letter entries.
     */
    @GetMapping("/errors")
    public ResponseEntity<List<Map<String, Object>>> listUnresolvedErrors(
            @RequestParam(defaultValue = "50") @Min(1) @Max(500) int limit) {
        return ResponseEntity.ok(replayService.listUnresolvedErrors(limit));
    }

    /**
     * Validates a corrected JSON payload, republishes it to gateway.dlr.events,
     * and marks the original ClickHouse DLQ offset as REPLAYED.
     */
    @PostMapping("/replay")
    @PreAuthorize("hasAnyRole('ADMIN', 'OPS_REPLAY')")
    public ResponseEntity<Map<String, Object>> replaySingleMessage(
            @Valid @RequestBody ReplayRequest request,
            Authentication authentication) {
        try {
            replayService.replayCorrectedPayload(
                    request.topic(),
                    request.partition(),
                    request.offset(),
                    request.correctedJson(),
                    authenticatedOperator(authentication)
            );
            return ResponseEntity.ok(Map.of(
                    "status", "REPLAYED",
                    "topic", request.topic(),
                    "partition", request.partition(),
                    "offset", request.offset()
            ));
        } catch (IllegalArgumentException | com.fasterxml.jackson.core.JsonProcessingException ex) {
            return ResponseEntity.badRequest().body(Map.of(
                    "status", "VALIDATION_FAILED",
                    "error", ex.getMessage()
            ));
        } catch (Exception ex) {
            log.error("Failed to replay DLQ offset {}:{}:{}",
                    request.topic(), request.partition(), request.offset(), ex);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(Map.of(
                    "status", "REPLAY_FAILED",
                    "error", ex.getMessage()
            ));
        }
    }

    /**
     * Marks an unrecoverable dead-letter entry as DISCARDED without republishing to Kafka.
     */
    @PostMapping("/discard")
    @PreAuthorize("hasAnyRole('ADMIN', 'OPS_REPLAY')")
    public ResponseEntity<Map<String, Object>> discardUnrecoverableEntry(
            @Valid @RequestBody DiscardRequest request,
            Authentication authentication) {
        replayService.discardUnrecoverablePayload(
                request.topic(),
                request.partition(),
                request.offset(),
                request.reason(),
                authenticatedOperator(authentication)
        );
        return ResponseEntity.ok(Map.of(
                "status", "DISCARDED",
                "topic", request.topic(),
                "partition", request.partition(),
                "offset", request.offset()
        ));
    }

    /**
     * Replays up to 200 corrected DLQ messages in a single request and returns per-offset results.
     */
    @PostMapping("/replay/batch")
    @PreAuthorize("hasAnyRole('ADMIN', 'OPS_REPLAY')")
    public ResponseEntity<Map<String, Object>> replayBatchMessages(
            @Valid @RequestBody BatchReplayRequest request,
            Authentication authentication) {

        String authenticatedOperator = authenticatedOperator(authentication);

        List<DlrErrorReplayService.BatchReplayItem> items = request.items().stream()
                .map(i -> new DlrErrorReplayService.BatchReplayItem(
                        i.topic(), i.partition(), i.offset(), i.correctedJson()))
                .toList();

        List<DlrErrorReplayService.BatchItemResult> results =
                replayService.replayBatch(items, authenticatedOperator);

        long succeeded = results.stream().filter(r -> "REPLAYED".equals(r.status())).count();
        long failed = results.size() - succeeded;

        return ResponseEntity.ok(Map.of(
                "operator", authenticatedOperator,
                "total", results.size(),
                "succeeded", succeeded,
                "failed", failed,
                "results", results
        ));
    }

    private String authenticatedOperator(Authentication authentication) {
        if (authentication == null || !authentication.isAuthenticated()) {
            return "unknown";
        }
        return authentication.getName();
    }

    public record BatchReplayRequest(
            @NotEmpty @Size(max = 200) List<@Valid BatchItemRequest> items
    ) {}

    public record BatchItemRequest(
            @NotBlank String topic,
            @NotNull @Min(0) Long partition,
            @NotNull @Min(0) Long offset,
            @NotBlank String correctedJson
    ) {}

    public record ReplayRequest(
            @NotBlank String topic,
            @NotNull @Min(0) Long partition,
            @NotNull @Min(0) Long offset,
            @NotBlank String correctedJson
    ) {}

    public record DiscardRequest(
            @NotBlank String topic,
            @NotNull @Min(0) Long partition,
            @NotNull @Min(0) Long offset,
            String reason
    ) {}
}
