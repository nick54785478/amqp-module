package com.example.amqp.application.contract.command;

/**
 * 標記轉帳完成命令（{@code V + N + Command}）。
 */
public record CompleteTransferCommand(
        String transferId,
        String creditTransactionId
) {
}
