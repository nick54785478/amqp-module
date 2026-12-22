package com.example.amqp.presentation.resource.out;

import java.time.Instant;

/**
 * 轉帳回應載體（{@code N + Ved + Resource}，純資料載體）。
 */
public record TransferRetrievedResource(
        String transferId,
        String sagaId,
        String fromCustomerId,
        String toCustomerId,
        long amount,
        String status,
        String debitTransactionId,
        String creditTransactionId,
        String failureReason,
        Instant createdAt,
        Instant updatedAt
) {
}
