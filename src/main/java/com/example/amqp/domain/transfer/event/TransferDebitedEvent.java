package com.example.amqp.domain.transfer.event;

import com.example.amqp.domain.shared.event.DomainEvent;

import java.time.Instant;

/**
 * 轉帳已扣款領域事件（{@code N + Ved + Event}）。
 *
 * <p>轉出帳戶扣款完成後觸發，通知帳戶服務將 {@code amount} 入帳至 {@code toCustomerId}。</p>
 *
 * @param eventId            事件唯一識別碼
 * @param transferId         轉帳識別碼（作為 {@link #aggregateId()}）
 * @param sagaId             SAGA 追蹤識別碼（作為 {@link #correlationId()}）
 * @param toCustomerId       轉入客戶識別碼
 * @param debitTransactionId 轉出帳戶扣款交易明細識別碼
 * @param amount             需入帳金額
 * @param occurredAt         事件發生時間（UTC）
 */
public record TransferDebitedEvent(
        String eventId,
        String transferId,
        String sagaId,
        String toCustomerId,
        String debitTransactionId,
        long amount,
        Instant occurredAt
) implements DomainEvent {

    @Override
    public String aggregateId() {
        return transferId;
    }

    @Override
    public String correlationId() {
        return sagaId;
    }
}
