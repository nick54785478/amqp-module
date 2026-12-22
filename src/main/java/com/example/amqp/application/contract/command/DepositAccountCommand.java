package com.example.amqp.application.contract.command;

/**
 * 帳戶儲值命令（{@code V + N + Command}）。
 *
 * @param customerId 客戶識別碼
 * @param amount     儲值金額
 */
public record DepositAccountCommand(
        String customerId,
        long amount
) {
}
