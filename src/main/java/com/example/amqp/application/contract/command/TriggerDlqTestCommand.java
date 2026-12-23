package com.example.amqp.application.contract.command;

/**
 * 觸發死信佇列（DLQ）測試命令（Command）。
 *
 * <p>封裝由表現層傳入之 DLQ 測試發送參數，屬於純資料載體（Pure Data Carrier），
 * 不包含任何驗證或轉換邏輯。</p>
 *
 * @param failureMode   消費端模擬失敗模式（{@code NON_RETRYABLE} 觸發 0 次重試立即拒收；{@code RETRYABLE} 觸發退避重試耗盡後拒收；為 null 或空白時預設為 {@code NON_RETRYABLE}）
 * @param reason        自訂錯誤說明（選填，將寫入訊息內容與例外訊息，便於在 DLQ 辨識）
 * @param correlationId 關聯追蹤識別碼（選填，留空時由發布端自動產生）
 */
public record TriggerDlqTestCommand(
        String failureMode,
        String reason,
        String correlationId
) {
}
