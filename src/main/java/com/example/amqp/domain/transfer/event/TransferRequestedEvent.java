package com.example.amqp.domain.transfer.event;

import com.example.amqp.domain.shared.event.DomainEvent;

import java.time.Instant;

/**
 * 轉帳已申請領域事件（{@code N + Ved + Event}）。
 *
 * <p>使用者建立新轉帳單時觸發，通知帳戶服務自 {@code fromCustomerId} 扣款 {@code amount}。</p>
 *
 * @param eventId        事件唯一識別碼
 * @param transferId     轉帳識別碼（作為 {@link #aggregateId()}）
 * @param sagaId         SAGA 追蹤識別碼（作為 {@link #correlationId()}）
 * @param fromCustomerId 轉出客戶識別碼
 * @param toCustomerId   轉入客戶識別碼
 * @param amount         轉帳金額
 * @param occurredAt     事件發生時間（UTC）
 */
public record TransferRequestedEvent(
        String eventId,
        String transferId,
        String sagaId,
        String fromCustomerId,
        String toCustomerId,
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
