package com.example.amqp.presentation.assembler;

import com.example.amqp.application.contract.dto.EventLogSearchedView;
import com.example.amqp.application.contract.query.ListEventLogsQuery;
import com.example.amqp.presentation.resource.out.EventLogRetrievedResource;

import java.util.List;

/**
 * 領域事件歷程查詢表現層組裝器（Presentation Layer / Anti-Corruption Layer Assembler）。
 *
 * <p>負責將事件歷程 REST API 的查詢參數轉換為應用層 {@link ListEventLogsQuery}，
 * 並將查詢回傳之唯讀投影（{@link EventLogSearchedView}）映射為對外回應載體（{@link EventLogRetrievedResource}）。</p>
 */
public class EventLogResourceAssembler {

    /**
     * 建立查詢全系統所有領域事件歷程之 Query 物件。
     *
     * @return 無條件查詢全部事件歷程之 {@link ListEventLogsQuery}
     */
    public ListEventLogsQuery toListAllQuery() {
        return ListEventLogsQuery.all();
    }

    /**
     * 建立依關聯追蹤識別碼（例如 SAGA 場景之 {@code sagaId}）篩選事件歷程之 Query 物件。
     *
     * @param correlationId 關聯追蹤識別碼
     * @return 依 {@code correlationId} 查詢之 {@link ListEventLogsQuery}
     */
    public ListEventLogsQuery toListByCorrelationIdQuery(String correlationId) {
        return new ListEventLogsQuery(correlationId);
    }

    /**
     * 將應用層事件歷程投影清單批次轉換為對外回傳之表現層回應載體清單。
     *
     * @param views 應用層事件歷程投影清單
     * @return 對應順序之不可變 {@link EventLogRetrievedResource} 清單
     */
    public List<EventLogRetrievedResource> toRetrievedResources(List<EventLogSearchedView> views) {
        return views.stream()
                .map(view -> new EventLogRetrievedResource(
                        view.sequenceNo(),
                        view.eventId(),
                        view.correlationId(),
                        view.aggregateId(),
                        view.eventName(),
                        view.destination(),
                        view.priority(),
                        view.payload(),
                        view.occurredAt(),
                        view.recordedAt()
                ))
                .toList();
    }
}
