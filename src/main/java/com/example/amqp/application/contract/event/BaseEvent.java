package com.example.amqp.application.contract.event;

/**
 * EDA 事件基礎契約介面（Application Layer）。
 *
 * <p>供各微服務定義具體事件（例如 {@code OrderCreatedEvent}）時實作，
 * 統一事件唯一識別碼、外部業務目標代碼與 AMQP 1.0 優先級。本介面為純 Java 契約，
 * 不依賴特定微服務領域或底層技術框架。</p>
 */
public interface BaseEvent {

    /**
     * 事件的唯一識別符（發送至 AMQP 1.0 時對應標準 {@code message-id}）。
     *
     * @return 全域唯一事件識別符
     */
    String eventId();

    /**
     * 外部業務目標代碼（例如聚合根 ID、訂單編號或受眾代碼），用於追蹤與日誌歸類。
     *
     * @return 業務目標代碼
     */
    String targetId();

    /**
     * 事件優先級（預設為 {@link EventPriority#NORMAL}，對應 AMQP 1.0 優先級 4）。
     *
     * @return {@link EventPriority}
     */
    default EventPriority priority() {
        return EventPriority.NORMAL;
    }
}
