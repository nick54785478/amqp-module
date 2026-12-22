package com.example.amqp.domain.account.event;

import com.example.amqp.domain.shared.event.DomainEvent;

import java.time.Instant;

/**
 * 使用者帳戶已扣款領域事件（{@code N + Ved + Event}）。
 *
 * <p>由轉出帳戶成功扣款後發布，通知轉帳 SAGA 編排端將轉帳狀態推進至 {@code DEBITED} 並觸發下一步入帳。</p>
 *
 * @param eventId          事件唯一識別碼
 * @param accountId        轉出帳戶識別碼
 * @param customerId       轉出客戶識別碼
 * @param transferId       關聯之轉帳識別碼
 * @param sagaId           SAGA 追蹤識別碼（作為 {@link #correlationId()}）
 * @param transactionId    扣款交易明細識別碼
 * @param amount           本次扣款金額
 * @param remainingBalance 扣款後剩餘可用餘額
 * @param occurredAt       事件發生時間（UTC）
 */
public record AccountDebitedEvent(
        String eventId,
        String accountId,
        String customerId,
        String transferId,
        String sagaId,
        String transactionId,
        long amount,
        long remainingBalance,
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
