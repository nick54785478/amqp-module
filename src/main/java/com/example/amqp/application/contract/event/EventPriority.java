package com.example.amqp.application.contract.event;

/**
 * 事件優先級列舉（Application Layer）。
 *
 * <p>直接對應 AMQP 1.0 標準 Header Section 的 {@code priority}（範圍 0–9，數值越大越優先，預設為 4）。</p>
 */
public enum EventPriority {

    /**
     * 高優先級（AMQP 1.0 優先級 9）。
     */
    HIGH(9),

    /**
     * 一般優先級（AMQP 1.0 預設優先級 4）。
     */
    NORMAL(4),

    /**
     * 低優先級（AMQP 1.0 優先級 1）。
     */
    LOW(1);

    private final int value;

    EventPriority(int value) {
        this.value = value;
    }

    /**
     * 取得對應的 AMQP 1.0 標準優先級數值（0–9，數值越大越優先）。
     *
     * @return AMQP 1.0 優先級數值
     */
    public int value() {
        return value;
    }

    /**
     * 將 AMQP 1.0 標準優先級數值（0–9）映射為對應的 {@link EventPriority}。
     *
     * <p>對齊 AMQP 1.0 預設值與 RabbitMQ Quorum Queue 門檻（{@code > 4} 為高、{@code <= 1} 為低、其餘為一般）。</p>
     *
     * @param value AMQP 1.0 優先級數值
     * @return 對應之 {@link EventPriority}
     */
    public static EventPriority fromValue(int value) {
        if (value > NORMAL.value) {
            return HIGH;
        }
        if (value <= LOW.value) {
            return LOW;
        }
        return NORMAL;
    }
}
