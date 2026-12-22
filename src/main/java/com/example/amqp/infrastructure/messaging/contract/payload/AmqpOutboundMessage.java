package com.example.amqp.infrastructure.messaging.contract.payload;

import java.util.Map;

/**
 * AMQP 1.0 出站發送封裝（Outbound Dispatch Envelope）。
 *
 * <p>僅供基礎設施層內部傳遞給 {@code AmqpMessageProducer}，將「實際序列化成 JSON Body 的
 * {@link AmqpMessagePayload}」與「寫入 AMQP 1.0 協定標頭的 {@code headers}、{@code destination}、
 * {@code durable}」清楚分離，同時支援 {@code BaseEvent} 與未來 {@code DomainEvent} 兩條發送路徑共用。</p>
 *
 * @param destination 目標 AMQP 1.0 位址（必填）
 * @param body        將序列化為 JSON Body 的傳輸主體（必填）
 * @param headers     僅寫入 AMQP 1.0 Application Properties 的自訂標頭（選填，不重複寫入 JSON Body）
 * @param durable     是否標記持久化（選填；為 null 時由 {@code AmqpMessageProducer} 套用 {@code app.amqp.durable} 預設值）
 */
public record AmqpOutboundMessage(
        String destination,
        AmqpMessagePayload body,
        Map<String, Object> headers,
        Boolean durable
) {

    /**
     * 確保 {@code headers} 不為 null 且維持不可變。
     */
    public AmqpOutboundMessage {
        headers = (headers == null) ? Map.of() : Map.copyOf(headers);
    }

    /**
     * 建立使用預設持久化與無額外自訂標頭的出站發送封裝（便於未來 {@code DomainEvent} 橋接器呼叫）。
     *
     * @param destination 目標 AMQP 1.0 位址
     * @param body        傳輸主體
     */
    public AmqpOutboundMessage(String destination, AmqpMessagePayload body) {
        this(destination, body, Map.of(), null);
    }
}
