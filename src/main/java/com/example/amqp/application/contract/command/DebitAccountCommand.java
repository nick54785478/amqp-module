package com.example.amqp.application.contract.command;

/**
 * SAGA 轉出帳戶扣款命令（{@code V + N + Command}）。
 *
 * @param transferId 轉帳識別碼
 * @param sagaId     SAGA 追蹤識別碼
 * @param customerId 轉出客戶識別碼
 * @param amount     扣款金額
 */
public record DebitAccountCommand(
        String transferId,
        String sagaId,
        String customerId,
        long amount
) {
}
