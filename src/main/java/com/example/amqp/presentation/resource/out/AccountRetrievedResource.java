package com.example.amqp.presentation.resource.out;

import java.time.Instant;

/**
 * 使用者帳戶回應載體（{@code N + Ved + Resource}，純資料載體）。
 */
public record AccountRetrievedResource(
        String accountId,
        String customerId,
        String ownerName,
        long balance,
        String status,
        Instant createdAt,
        Instant updatedAt
) {
}
