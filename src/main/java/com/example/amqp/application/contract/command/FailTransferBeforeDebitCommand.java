package com.example.amqp.application.contract.command;

/**
 * 扣款前失敗關閉轉帳命令（{@code V + N + Command}）。
 */
public record FailTransferBeforeDebitCommand(
        String transferId,
        String reason
) {
}
