package com.example.amqp.application.contract.command;

/**
 * 標記轉出帳戶已扣款命令（{@code V + N + Command}）。
 */
public record MarkTransferDebitedCommand(
        String transferId,
        String debitTransactionId
) {
}
