package com.example.amqp.application.contract.dto;

import java.time.Instant;

/**
 * 轉帳查詢結果載體（{@code N + Gotten + Result}，純資料載體）。
 */
public record TransferGottenResult(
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
