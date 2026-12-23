package com.example.amqp.application.contract.dto;

import java.time.Instant;

/**
 * DLQ 測試訊息發布結果 DTO（Application Layer Pure Data Carrier）。
 *
 * <p>僅作為應用層回傳結果之純資料載體，不包含任何轉換邏輯。</p>
 *
 * @param messageId     已發布之訊息唯一識別碼
 * @param correlationId 關聯追蹤識別碼
 * @param destination   實際發送之目標 AMQP 1.0 佇列位址
 * @param failureMode   生效之消費端模擬失敗模式（{@code NON_RETRYABLE} 或 {@code RETRYABLE}）
 * @param reason        生效之錯誤說明
 * @param publishedAt   訊息完成發布確認之 UTC 時間戳記
 */
public record DlqTestGottenResult(
        String messageId,
        String correlationId,
        String destination,
        String failureMode,
        String reason,
        Instant publishedAt
) {
}
