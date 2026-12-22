package com.example.amqp.application.contract.command;

/**
 * 發起帳戶轉帳命令（{@code V + N + Command}）。
 *
 * @param fromCustomerId 轉出客戶識別碼
 * @param toCustomerId   轉入客戶識別碼
 * @param amount         轉帳金額
 */
public record RequestTransferCommand(
        String fromCustomerId,
        String toCustomerId,
        long amount
) {
}
