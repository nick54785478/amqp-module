package com.example.amqp.application.contract.dto;

import java.time.Instant;

/**
 * 使用者帳戶查詢結果載體（{@code N + Gotten + Result}，純資料載體）。
 */
public record AccountGottenResult(
        String accountId,
        String customerId,
        String ownerName,
        long balance,
        String status,
        Instant createdAt,
        Instant updatedAt
) {
}
