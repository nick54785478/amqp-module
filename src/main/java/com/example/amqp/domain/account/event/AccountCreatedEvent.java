package com.example.amqp.domain.account.event;

import com.example.amqp.domain.shared.event.DomainEvent;

import java.time.Instant;

/**
 * 使用者帳戶已建立領域事件（{@code N + Ved + Event}）。
 *
 * @param eventId        事件唯一識別碼
 * @param accountId      帳戶識別碼
 * @param customerId     客戶識別碼
 * @param ownerName      帳戶持有人姓名
 * @param initialBalance 開戶初始餘額
 * @param occurredAt     事件發生時間（UTC）
 */
public record AccountCreatedEvent(
        String eventId,
        String accountId,
        String customerId,
        String ownerName,
        long initialBalance,
        Instant occurredAt
) implements DomainEvent {

    @Override
    public String aggregateId() {
        return accountId;
    }
}
