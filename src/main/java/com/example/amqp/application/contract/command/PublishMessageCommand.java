package com.example.amqp.application.contract.command;

import com.example.amqp.application.contract.event.BaseEvent;
import com.example.amqp.application.contract.event.EventPriority;

import java.util.Map;

/**
 * 發布訊息命令（Command）。
 *
 * <p>供微服務於呼叫 {@code MessagePublisherPort} 時傳遞發布參數，支援直接傳入實作
 * {@link BaseEvent} 的 EDA 事件物件，或手動指定完整欄位。本物件為純資料載體（Pure Data Carrier），
 * 不依賴任何 AMQP 或 Spring 框架型別。</p>
 *
 * @param destination   目標 AMQP 1.0 位址（選填；若為 null 或空白則採用 {@code app.amqp.destination} 預設位址）
 * @param messageId     訊息唯一識別碼（選填；若為 null 或空白則自動產生 UUID；傳入 {@link BaseEvent} 時對應 {@code eventId()}）
 * @param correlationId 關聯追蹤識別碼（選填；若為 null 或空白則預設等同 {@code messageId}）
 * @param targetId      外部業務目標代碼（必填，不可為 null 或空白）
 * @param priority      事件優先級（選填；為 null 時預設為 {@link EventPriority#NORMAL}）
 * @param payload       待發送之訊息內容物件（必填，不可為 null）
 * @param headers       自訂應用標頭鍵值對（選填）
 * @param durable       是否標記為持久化訊息（選填；若為 null 則採用 {@code app.amqp.durable} 預設值）
 */
public record PublishMessageCommand(
        String destination,
        String messageId,
        String correlationId,
        String targetId,
        EventPriority priority,
        Object payload,
        Map<String, Object> headers,
        Boolean durable
) {

    /**
     * 確保 {@code headers} 為不可變集合，避免外部異動造成狀態污染。
     */
    public PublishMessageCommand {
        headers = (headers == null) ? Map.of() : Map.copyOf(headers);
    }

    /**
     * 直接以 EDA {@link BaseEvent} 建立發布命令（使用預設目標位址）。
     *
     * @param event 實作 {@link BaseEvent} 的事件物件（不可為 null）
     */
    public PublishMessageCommand(BaseEvent event) {
        this(
                null,
                event != null ? event.eventId() : null,
                null,
                event != null ? event.targetId() : null,
                event != null ? event.priority() : null,
                event,
                Map.of(),
                null
        );
    }

    /**
     * 直接以目標位址與 EDA {@link BaseEvent} 建立發布命令。
     *
     * @param destination 目標 AMQP 1.0 位址
     * @param event       實作 {@link BaseEvent} 的事件物件（不可為 null）
     */
    public PublishMessageCommand(String destination, BaseEvent event) {
        this(
                destination,
                event != null ? event.eventId() : null,
                null,
                event != null ? event.targetId() : null,
                event != null ? event.priority() : null,
                event,
                Map.of(),
                null
        );
    }

    /**
     * 建立指定目標代碼與訊息內容的簡易發布命令（目標位址與其餘選填欄位採用預設值）。
     *
     * @param targetId 外部業務目標代碼（必填）
     * @param payload  待發送之訊息內容物件（必填）
     */
    public PublishMessageCommand(String targetId, Object payload) {
        this(null, null, null, targetId, null, payload, Map.of(), null);
    }

    /**
     * 建立指定目標位址、目標代碼與訊息內容的發布命令。
     *
     * @param destination 目標 AMQP 1.0 位址
     * @param targetId    外部業務目標代碼（必填）
     * @param payload     待發送之訊息內容物件（必填）
     */
    public PublishMessageCommand(String destination, String targetId, Object payload) {
        this(destination, null, null, targetId, null, payload, Map.of(), null);
    }
}
