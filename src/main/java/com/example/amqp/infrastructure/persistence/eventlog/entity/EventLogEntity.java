package com.example.amqp.infrastructure.persistence.eventlog.entity;

import com.example.amqp.application.contract.dto.EventLogSearchedView;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;
import lombok.Getter;

import java.time.Instant;

/**
 * 領域事件歷程持久化實體（充血模型：{@code N + Entity}）。
 *
 * <p>對應 H2 資料表 {@code event_logs}，移除外部 {@code @Setter}，提供具語意的靜態工廠方法
 * {@link #record} 建立不可變歷程紀錄，以及 {@link #toView()} 轉換為應用層唯讀查詢投影；
 * 與業務聚合根於同一資料庫交易內寫入，確保交易 Rollback 時零幽靈紀錄。</p>
 */
@Entity
@Table(
        name = "event_logs",
        indexes = {
                @Index(name = "idx_event_logs_correlation_id", columnList = "correlation_id"),
                @Index(name = "idx_event_logs_aggregate_id", columnList = "aggregate_id")
        }
)
@Getter
public class EventLogEntity {

    /**
     * 自動遞增事件歷程序號主鍵（作為全系統與單一關聯流程之嚴格時序排序依據）。
     */
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    @Column(name = "id", nullable = false)
    private Long id;

    /**
     * 領域事件唯一識別碼（UUID，全表唯一，同步對應 AMQP 1.0 {@code message-id}）。
     */
    @Column(name = "event_id", nullable = false, unique = true, length = 64)
    private String eventId;

    /**
     * 跨聚合或分散式流程之關聯追蹤識別碼（如轉帳 SAGA 場景之 {@code sagaId}，建有查詢索引）。
     */
    @Column(name = "correlation_id", nullable = false, length = 64)
    private String correlationId;

    /**
     * 觸發該領域事件的來源聚合根識別碼（如 {@code transferId} 或 {@code accountId}，建有查詢索引）。
     */
    @Column(name = "aggregate_id", nullable = false, length = 64)
    private String aggregateId;

    /**
     * 領域事件簡稱（例如 {@code TransferRequestedEvent}，同步對應 {@code x-event-name} 標頭）。
     */
    @Column(name = "event_name", nullable = false, length = 128)
    private String eventName;

    /**
     * 對應發送之 AMQP 1.0 目標位址（例如 {@code /exchanges/transfer.topic/transfer.requested}）。
     */
    @Column(name = "destination", nullable = false, length = 256)
    private String destination;

    /**
     * AMQP 1.0 標準訊息優先級（0–9，一般事件預設 4，失敗與補償事件提升為 9）。
     */
    @Column(name = "priority", nullable = false)
    private int priority;

    /**
     * 領域事件本體序列化後之 JSON 字串內容（供稽核查詢與問題重現）。
     */
    @Column(name = "payload", nullable = false, length = 4000)
    private String payload;

    /**
     * 領域事件實際發生時間（UTC，取自領域事件本身之 {@code occurredAt}）。
     */
    @Column(name = "occurred_at", nullable = false)
    private Instant occurredAt;

    /**
     * 基礎設施層將事件寫入 {@code event_logs} 資料表之時間（UTC）。
     */
    @Column(name = "recorded_at", nullable = false)
    private Instant recordedAt;

    /**
     * 供 JPA / Hibernate 反序列化使用之受保護無參建構子。
     */
    protected EventLogEntity() {
    }

    /**
     * 內部建構子（僅供 {@link #record} 靜態工廠方法建立新歷程紀錄時呼叫）。
     *
     * @param eventId       領域事件唯一識別碼
     * @param correlationId 跨聚合關聯追蹤識別碼
     * @param aggregateId   來源聚合根識別碼
     * @param eventName     領域事件簡稱
     * @param destination   AMQP 1.0 目標位址
     * @param priority      AMQP 1.0 優先級（0–9）
     * @param payload       事件本體 JSON 字串
     * @param occurredAt    事件發生時間（UTC）
     * @param recordedAt    寫入歷程表時間（UTC）
     */
    private EventLogEntity(
            String eventId,
            String correlationId,
            String aggregateId,
            String eventName,
            String destination,
            int priority,
            String payload,
            Instant occurredAt,
            Instant recordedAt) {
        this.eventId = eventId;
        this.correlationId = correlationId;
        this.aggregateId = aggregateId;
        this.eventName = eventName;
        this.destination = destination;
        this.priority = priority;
        this.payload = payload;
        this.occurredAt = occurredAt;
        this.recordedAt = recordedAt;
    }

    /**
     * 建立一筆新的領域事件歷程持久化實體。
     *
     * @param eventId       領域事件唯一識別碼
     * @param correlationId 跨聚合關聯追蹤識別碼
     * @param aggregateId   觸發事件之聚合根識別碼
     * @param eventName     領域事件名稱
     * @param destination   AMQP 1.0 目標位址
     * @param priority      AMQP 1.0 優先級（0–9）
     * @param payload       事件 JSON 字串
     * @param occurredAt    事件發生時間（UTC）
     * @param recordedAt    寫入歷程表時間（UTC）
     * @return 新建立之 {@link EventLogEntity}
     */
    public static EventLogEntity record(
            String eventId,
            String correlationId,
            String aggregateId,
            String eventName,
            String destination,
            int priority,
            String payload,
            Instant occurredAt,
            Instant recordedAt) {
        return new EventLogEntity(
                eventId,
                correlationId,
                aggregateId,
                eventName,
                destination,
                priority,
                payload,
                occurredAt,
                recordedAt
        );
    }

    /**
     * 轉換為應用層唯讀查詢投影 {@link EventLogSearchedView}。
     *
     * @return 事件歷程查詢投影載體
     */
    public EventLogSearchedView toView() {
        return new EventLogSearchedView(
                this.id,
                this.eventId,
                this.correlationId,
                this.aggregateId,
                this.eventName,
                this.destination,
                this.priority,
                this.payload,
                this.occurredAt,
                this.recordedAt
        );
    }
}
