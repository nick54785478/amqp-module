package com.example.amqp.infrastructure.messaging.contract.payload;

import java.time.Instant;

/**
 * AMQP 1.0 出站 JSON 傳輸主體（Outbound Wire Body）。
 *
 * <p>純基礎設施層載體，不依賴任何 {@code application/} 層型別，僅保留需序列化為 JSON Body 的核心欄位；
 * 自訂 AMQP 標頭（{@code headers}）與持久化旗標（{@code durable}）改由 {@link AmqpOutboundMessage}
 * 承載並寫入 AMQP 1.0 協定標頭，避免在 Body 與 Header 之間重複傳輸。</p>
 *
 * @param id            訊息唯一識別碼（對應 AMQP 1.0 {@code message-id}）
 * @param targetId      外部業務目標代碼（同步寫入 {@code x-target-id} 標頭）
 * @param priority      AMQP 1.0 標準優先級數值（範圍 0–9，預設 4，數值越大越優先）
 * @param schemaVersion 結構版本號
 * @param correlationId 關聯追蹤識別碼
 * @param payload       業務酬載內容（{@code BaseEvent} 或 {@code DomainEvent} 內容）
 * @param createdAt     建立時間（UTC）
 */
public record AmqpMessagePayload(
        String id,
        String targetId,
        int priority,
        int schemaVersion,
        String correlationId,
        Object payload,
        Instant createdAt
) {

    /**
     * 預設傳輸載體結構版本號。
     */
    public static final int DEFAULT_SCHEMA_VERSION = 1;

    /**
     * AMQP 1.0 標準預設優先級。
     */
    public static final int DEFAULT_PRIORITY = 4;

    /**
     * 確保 {@code priority} 落在 AMQP 1.0 常用範圍（0–9）。
     */
    public AmqpMessagePayload {
        priority = Math.max(0, Math.min(9, priority));
    }
}
