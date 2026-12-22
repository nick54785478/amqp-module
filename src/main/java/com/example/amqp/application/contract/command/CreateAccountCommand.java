package com.example.amqp.application.contract.command;

/**
 * 建立使用者帳戶命令（{@code V + N + Command}）。
 *
 * @param customerId     客戶唯一識別碼
 * @param ownerName      帳戶持有人姓名
 * @param initialBalance 初始餘額
 */
public record CreateAccountCommand(
        String customerId,
        String ownerName,
        long initialBalance
) {
}
