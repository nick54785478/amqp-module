package com.example.amqp.application.contract.command;

/**
 * SAGA 轉入帳戶入帳命令（{@code V + N + Command}）。
 *
 * @param transferId 轉帳識別碼
 * @param sagaId     SAGA 追蹤識別碼
 * @param customerId 轉入客戶識別碼
 * @param amount     入帳金額
 */
public record CreditAccountCommand(
        String transferId,
        String sagaId,
        String customerId,
        long amount
) {
}
