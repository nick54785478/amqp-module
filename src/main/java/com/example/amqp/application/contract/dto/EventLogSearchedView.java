package com.example.amqp.application.contract.dto;

import java.time.Instant;

/**
 * 領域事件歷程查詢投影載體（{@code N + Searched + View}，純資料載體）。
 *
 * @param sequenceNo    資料庫自增事件序號
 * @param eventId       領域事件唯一識別碼
 * @param correlationId 跨聚合關聯追蹤識別碼
 * @param aggregateId   觸發此事件的聚合根識別碼
 * @param eventName     領域事件名稱
 * @param destination   目標 AMQP 1.0 路由位址
 * @param priority      AMQP 1.0 優先級（0–9）
 * @param payload       序列化後之事件 JSON 內容
 * @param occurredAt    事件發生時間（UTC）
 * @param recordedAt    寫入歷程表時間（UTC）
 */
public record EventLogSearchedView(
        Long sequenceNo,
        String eventId,
        String correlationId,
        String aggregateId,
        String eventName,
        String destination,
        int priority,
        String payload,
        Instant occurredAt,
        Instant recordedAt
) {
}
