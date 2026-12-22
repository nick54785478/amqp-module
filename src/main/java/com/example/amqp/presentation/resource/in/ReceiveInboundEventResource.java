package com.example.amqp.presentation.resource.in;

import java.time.Instant;
import java.util.Map;

/**
 * 接收通用 AMQP 1.0 入站事件載體（{@code V + N + Resource}，純資料載體）。
 *
 * <p>與出站 JSON 主體 {@code AmqpMessagePayload} 完全對稱，適用於編排回覆、編舞訂閱或
 * 通用整合事件消費場景；將內部事件酬載接收為通用 Map，交由對應 Assembler 依據 {@code x-event-name}
 * 標頭安全轉換為強型別應用層 Command，確保 Domain 層零反序列化框架污染。</p>
 */
public record ReceiveInboundEventResource(
        String id,
        String targetId,
        Integer priority,
        int schemaVersion,
        String correlationId,
        Map<String, Object> payload,
        Instant createdAt
) {
}
