package com.example.amqp.domain.account.event;

import com.example.amqp.domain.shared.event.DomainEvent;

import java.time.Instant;

/**
 * 使用者帳戶扣款已失敗領域事件（{@code N + Ved + Event}）。
 *
 * <p>當轉出帳戶餘額不足或處於凍結狀態無法扣款時發布（組態優先級為 9），
 * 通知轉帳 SAGA 編排端免補償直接收斂為 {@code FAILED}。</p>
 *
 * @param eventId    事件唯一識別碼
 * @param accountId  轉出帳戶識別碼
 * @param customerId 轉出客戶識別碼
 * @param transferId 關聯之轉帳識別碼
 * @param sagaId     SAGA 追蹤識別碼（作為 {@link #correlationId()}）
 * @param amount     嘗試扣款金額
 * @param reason     扣款失敗原因說明
 * @param occurredAt 事件發生時間（UTC）
 */
public record AccountDebitFailedEvent(
        String eventId,
        String accountId,
        String customerId,
        String transferId,
        String sagaId,
        long amount,
        String reason,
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
