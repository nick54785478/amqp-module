package com.example.amqp.domain.account.event;

import com.example.amqp.domain.shared.event.DomainEvent;

import java.time.Instant;

/**
 * 使用者帳戶已退款領域事件（{@code N + Ved + Event}）。
 *
 * <p>由原轉出帳戶完成 SAGA 補償退款後發布（組態優先級為 9），
 * 通知轉帳 SAGA 編排端將補償中的轉帳收斂為最終態 {@code FAILED}。</p>
 *
 * @param eventId         事件唯一識別碼
 * @param accountId       原轉出帳戶識別碼
 * @param customerId      原轉出客戶識別碼
 * @param transferId      關聯之轉帳識別碼
 * @param sagaId          SAGA 追蹤識別碼（作為 {@link #correlationId()}）
 * @param transactionId   已標記為退款之原扣款交易明細識別碼
 * @param amount          退還金額
 * @param restoredBalance 退款後恢復之可用餘額
 * @param occurredAt      事件發生時間（UTC）
 */
public record AccountRefundedEvent(
        String eventId,
        String accountId,
        String customerId,
        String transferId,
        String sagaId,
        String transactionId,
        long amount,
        long restoredBalance,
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
