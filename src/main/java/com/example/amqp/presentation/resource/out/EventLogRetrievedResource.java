package com.example.amqp.presentation.resource.out;

import java.time.Instant;

/**
 * 領域事件歷程回應載體（{@code N + Ved + Resource}，純資料載體）。
 */
public record EventLogRetrievedResource(
        Long sequenceNo,
        String eventId,
        String correlationId,
        String aggregateId,
        String eventName,
        String destination,
        int priority,
        String payload,
        Instant occurredAt,
        Instant recordedAt
) {
}
