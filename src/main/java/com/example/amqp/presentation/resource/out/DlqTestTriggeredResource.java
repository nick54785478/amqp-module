package com.example.amqp.presentation.resource.out;

import io.swagger.v3.oas.annotations.media.Schema;

import java.time.Instant;

/**
 * DLQ 測試已觸發回應載體（{@code N + Ved + Resource}，純資料載體）。
 *
 * <p>嚴格維持為純資料載體，不包含任何轉換邏輯。</p>
 *
 * @param messageId     已發布之測試訊息唯一識別碼（可於 DLQ 中對應追蹤）
 * @param correlationId 關聯追蹤識別碼
 * @param destination   實際發布之目標佇列位址（RabbitMQ 為 {@code /queues/demo.message.queue}；Artemis 為 {@code demo.message.queue}）
 * @param failureMode   生效之模擬失敗模式（{@code NON_RETRYABLE} 或 {@code RETRYABLE}）
 * @param reason        生效之錯誤說明
 * @param publishedAt   訊息完成發布確認之 UTC 時間戳記
 */
@Schema(description = "DLQ 測試訊息已發布回應（消費端隨後將拋出對應例外並由 Broker 路由至 DLQ）")
public record DlqTestTriggeredResource(
        @Schema(description = "已發布之測試訊息 ID，可於 DLQ 中比對")
        String messageId,

        @Schema(description = "關聯追蹤識別碼")
        String correlationId,

        @Schema(description = "目標測試佇列位址")
        String destination,

        @Schema(description = "消費端模擬失敗模式")
        String failureMode,

        @Schema(description = "模擬錯誤說明")
        String reason,

        @Schema(description = "訊息發布完成時間（UTC）")
        Instant publishedAt
) {
}
