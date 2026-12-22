package com.example.amqp.application.contract.command;

/**
 * SAGA 轉出帳戶補償退款命令（{@code V + N + Command}）。
 *
 * @param transferId 轉帳識別碼
 * @param sagaId     SAGA 追蹤識別碼
 * @param customerId 轉出客戶識別碼
 */
public record RefundAccountCommand(
        String transferId,
        String sagaId,
        String customerId
) {
}
