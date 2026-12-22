package com.example.amqp.application.contract.command;

/**
 * 完成轉帳補償退款命令（{@code V + N + Command}）。
 */
public record CompleteTransferCompensationCommand(
        String transferId
) {
}
