package com.example.amqp.domain.account.event;

import com.example.amqp.domain.shared.event.DomainEvent;

import java.time.Instant;

/**
 * 使用者帳戶入帳已失敗領域事件（{@code N + Ved + Event}）。
 *
 * <p>當轉入帳戶處於凍結或非啟用狀態導致無法入帳時發布（組態優先級為 9），
 * 通知轉帳 SAGA 編排端立即啟動對轉出帳戶之補償退款流程。</p>
 *
 * @param eventId    事件唯一識別碼
 * @param accountId  轉入帳戶識別碼
 * @param customerId 轉入客戶識別碼
 * @param transferId 關聯之轉帳識別碼
 * @param sagaId     SAGA 追蹤識別碼（作為 {@link #correlationId()}）
 * @param amount     嘗試入帳金額
 * @param reason     入帳失敗原因說明
 * @param occurredAt 事件發生時間（UTC）
 */
public record AccountCreditFailedEvent(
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
