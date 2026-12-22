package com.example.amqp.domain.transfer.event;

import com.example.amqp.domain.shared.event.DomainEvent;

import java.time.Instant;

/**
 * 轉帳補償已啟動領域事件（{@code N + Ved + Event}）。
 *
 * <p>當轉入帳戶入帳失敗時觸發（組態為高優先級 9），通知帳戶服務退還 {@code fromCustomerId} 之原扣款金額。</p>
 *
 * @param eventId            事件唯一識別碼
 * @param transferId         轉帳識別碼（作為 {@link #aggregateId()}）
 * @param sagaId             SAGA 追蹤識別碼（作為 {@link #correlationId()}）
 * @param fromCustomerId     需接收補償退款之原轉出客戶識別碼
 * @param debitTransactionId 原扣款交易明細識別碼
 * @param amount             需退還金額
 * @param failureReason      觸發補償之失敗原因說明
 * @param occurredAt         事件發生時間（UTC）
 */
public record TransferCompensationStartedEvent(
        String eventId,
        String transferId,
        String sagaId,
        String fromCustomerId,
        String debitTransactionId,
        long amount,
        String failureReason,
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
