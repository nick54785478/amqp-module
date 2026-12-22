package com.example.amqp.infrastructure.messaging.contract.constant;

/**
 * AMQP 1.0 自訂訊息標頭常數。
 *
 * <p>集中管理基礎設施層寫入 AMQP 1.0 Application Properties 的標頭鍵名，
 * 供跨服務追蹤、版本辨識與目標路由使用。</p>
 */
public final class AmqpMessageHeaders {

    /**
     * 外部業務目標代碼標頭鍵名。
     */
    public static final String TARGET_ID = "x-target-id";

    /**
     * 訊息封包結構版本標頭鍵名。
     */
    public static final String SCHEMA_VERSION = "x-schema-version";

    /**
     * 關聯追蹤識別碼標頭鍵名。
     */
    public static final String CORRELATION_ID = "x-correlation-id";

    /**
     * SAGA 追蹤識別碼標頭鍵名。
     */
    public static final String SAGA_ID = "x-saga-id";

    /**
     * 領域事件簡稱標頭鍵名（僅用於基礎設施路由與消費端分派，不污染領域模型）。
     */
    public static final String EVENT_NAME = "x-event-name";

    private AmqpMessageHeaders() {
    }
}
