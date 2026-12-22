package com.example.amqp.application.contract.command;

/**
 * 凍結使用者帳戶命令（{@code V + N + Command}）。
 *
 * @param customerId 客戶識別碼
 */
public record FreezeAccountCommand(
        String customerId
) {
}
