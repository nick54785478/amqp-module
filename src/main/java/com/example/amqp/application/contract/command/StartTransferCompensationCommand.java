package com.example.amqp.application.contract.command;

/**
 * 啟動轉帳補償退款命令（{@code V + N + Command}）。
 */
public record StartTransferCompensationCommand(
        String transferId,
        String reason
) {
}
