package com.example.amqp.domain.transfer.event;

import com.example.amqp.domain.shared.event.DomainEvent;

import java.time.Instant;

/**
 * 轉帳已失敗領域事件（{@code N + Ved + Event}）。
 *
 * <p>當轉帳因扣款前失敗或補償退款完成而收斂至終態 {@code FAILED} 時發布，供下游通知或稽核服務訂閱。</p>
 *
 * @param eventId    事件唯一識別碼
 * @param transferId 轉帳識別碼（作為 {@link #aggregateId()}）
 * @param sagaId     SAGA 追蹤識別碼（作為 {@link #correlationId()}）
 * @param reason     最終失敗原因說明
 * @param occurredAt 事件發生時間（UTC）
 */
public record TransferFailedEvent(
        String eventId,
        String transferId,
        String sagaId,
        String reason,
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
