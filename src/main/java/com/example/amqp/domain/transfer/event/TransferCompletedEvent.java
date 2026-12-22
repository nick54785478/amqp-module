package com.example.amqp.domain.transfer.event;

import com.example.amqp.domain.shared.event.DomainEvent;

import java.time.Instant;

/**
 * 轉帳已完成領域事件（{@code N + Ved + Event}）。
 *
 * <p>當轉入帳戶成功入帳且轉帳狀態收斂至終態 {@code COMPLETED} 時發布，供下游通知、報表或稽核服務訂閱。</p>
 *
 * @param eventId             事件唯一識別碼
 * @param transferId          轉帳識別碼（作為 {@link #aggregateId()}）
 * @param sagaId              SAGA 追蹤識別碼（作為 {@link #correlationId()}）
 * @param creditTransactionId 轉入帳戶入帳交易明細識別碼
 * @param occurredAt          事件發生時間（UTC）
 */
public record TransferCompletedEvent(
        String eventId,
        String transferId,
        String sagaId,
        String creditTransactionId,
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
