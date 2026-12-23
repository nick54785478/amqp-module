package com.example.amqp.application.contract.command;

/**
 * 執行消費端模擬失敗以驗證 DLQ 之命令（Command）。
 *
 * <p>由入站監聽器收到預設測試佇列（{@code demo.message.queue}）之測試訊息後建立，
 * 交由應用層 UseCase 依 {@code failureMode} 拋出對應之不可重試或可重試例外。</p>
 *
 * @param messageId     入站訊息識別碼
 * @param correlationId 關聯追蹤識別碼
 * @param failureMode   失敗模式（{@code NON_RETRYABLE} 或 {@code RETRYABLE}）
 * @param reason        模擬失敗原因描述
 */
public record FailDlqTestCommand(
        String messageId,
        String correlationId,
        String failureMode,
        String reason
) {
}
