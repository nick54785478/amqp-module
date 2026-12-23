package com.example.amqp.presentation.resource.in;

import io.swagger.v3.oas.annotations.media.Schema;

/**
 * 觸發 DLQ 測試請求載體（{@code V + N + Resource}，純資料載體）。
 *
 * <p>嚴格維持為純資料載體，不內含任何轉換邏輯（轉換職責由 {@code DlqTestResourceAssembler} 負責）。</p>
 *
 * @param failureMode   模擬消費端失敗模式：{@code NON_RETRYABLE}（預設，0 次重試立即拒收進 DLQ）或 {@code RETRYABLE}（重試 3 次耗盡後拒收進 DLQ）
 * @param reason        自訂模擬錯誤原因（選填，將保留於 DLQ 訊息內容中便於辨識）
 * @param correlationId 關聯追蹤識別碼（選填，留空則自動產生 UUID）
 */
@Schema(description = "觸發 AMQP 1.0 消費端例外並路由至原生 DLQ 的測試請求")
public record TriggerDlqTestResource(
        @Schema(description = "模擬失敗模式：NON_RETRYABLE（0 次重試直入 DLQ）或 RETRYABLE（重試 3 次耗盡後進 DLQ）",
                example = "NON_RETRYABLE",
                allowableValues = {"NON_RETRYABLE", "RETRYABLE"})
        String failureMode,

        @Schema(description = "自訂模擬錯誤說明（選填，將寫入訊息內容與例外日誌）",
                example = "Simulated poison message for DLQ verification")
        String reason,

        @Schema(description = "關聯追蹤識別碼（選填，留空時自動產生）",
                example = "dlq-demo-001")
        String correlationId
) {
}
