package com.example.amqp.domain.shared.event;

import java.time.Instant;

/**
 * 領域事件統一基底介面（Pure Java Domain Event）。
 *
 * <p>集中定義所有 Aggregate 領域事件的共用契約，使各 Aggregate Root 皆能以統一的
 * {@code List<DomainEvent>} 收集與釋出事件，並讓基礎設施層以單一事件組裝與發布管線處理。</p>
 *
 * <p>嚴格遵循 DDD 與整潔架構的零框架、零外層依賴原則：本介面為純 Java 實作，
 * <strong>絕對不可</strong>繼承 {@code application/} 層的 {@code BaseEvent}，
 * 亦不得引入 Spring、JPA、Jackson 或 Lombok 相關類別。</p>
 */
public interface DomainEvent {

    /**
     * 領域事件唯一識別碼。
     *
     * @return 事件 UUID
     */
    String eventId();

    /**
     * 觸發此領域事件的聚合根識別碼。
     *
     * @return 聚合根識別碼
     */
    String aggregateId();

    /**
     * 領域事件發生時間（UTC）。
     *
     * @return 事件發生時間
     */
    Instant occurredAt();

    /**
     * 跨聚合或分散式流程之關聯追蹤識別碼（例如 SAGA 識別碼）。
     *
     * <p>預設回傳 {@link #eventId()}；參與 SAGA 或跨服務流程之領域事件可覆寫此方法回傳專屬追蹤碼。</p>
     *
     * @return 關聯追蹤識別碼
     */
    default String correlationId() {
        return eventId();
    }
}
