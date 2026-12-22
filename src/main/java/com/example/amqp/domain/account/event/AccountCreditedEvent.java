package com.example.amqp.domain.account.event;

import com.example.amqp.domain.shared.event.DomainEvent;

import java.time.Instant;

/**
 * 使用者帳戶已入帳領域事件（{@code N + Ved + Event}）。
 *
 * <p>由轉入帳戶成功完成入帳後發布，通知轉帳 SAGA 編排端將轉帳狀態推進至 {@code COMPLETED}。</p>
 *
 * @param eventId        事件唯一識別碼
 * @param accountId      轉入帳戶識別碼
 * @param customerId     轉入客戶識別碼
 * @param transferId     關聯之轉帳識別碼
 * @param sagaId         SAGA 追蹤識別碼（作為 {@link #correlationId()}）
 * @param transactionId  入帳交易明細識別碼
 * @param amount         本次入帳金額
 * @param updatedBalance 入帳後最新可用餘額
 * @param occurredAt     事件發生時間（UTC）
 */
public record AccountCreditedEvent(
        String eventId,
        String accountId,
        String customerId,
        String transferId,
        String sagaId,
        String transactionId,
        long amount,
        long updatedBalance,
        Instant occurredAt
) implements DomainEvent {

    @Override
    public String aggregateId() {
        return accountId;
    }

    @Override
    public String correlationId() {
        return sagaId;
    }
}
