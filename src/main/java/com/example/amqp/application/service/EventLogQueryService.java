package com.example.amqp.application.service;

import com.example.amqp.application.contract.dto.EventLogSearchedView;
import com.example.amqp.application.contract.query.ListEventLogsQuery;
import com.example.amqp.application.port.in.ListEventLogsUseCase;
import com.example.amqp.application.port.out.EventLogRepositoryPort;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

/**
 * 領域事件歷程查詢應用服務（Application Layer / CQRS QueryService）。
 *
 * <p>實作 {@link ListEventLogsUseCase}，以唯讀交易查詢儲存於 {@code event_logs} 的領域事件稽核軌跡，
 * 支援檢視全系統事件時間軸或依 {@code correlationId}（如 {@code sagaId}）追蹤單一分散式流程。</p>
 */
@Transactional(readOnly = true)
public class EventLogQueryService implements ListEventLogsUseCase {

    private final EventLogRepositoryPort eventLogRepositoryPort;

    /**
     * 建立領域事件歷程查詢服務。
     *
     * @param eventLogRepositoryPort 事件歷程查詢出站埠
     */
    public EventLogQueryService(EventLogRepositoryPort eventLogRepositoryPort) {
        this.eventLogRepositoryPort = eventLogRepositoryPort;
    }

    /**
     * 依 {@code correlationId} 查詢單一關聯流程事件時間軸；若未指定或為空白則回傳全系統事件歷程。
     *
     * @param query 查詢條件（可為 {@code null} 或未指定 {@code correlationId}）
     * @return 依發生順序排列的唯讀事件投影清單
     */
    @Override
    public List<EventLogSearchedView> list(ListEventLogsQuery query) {
        if (query == null || query.correlationId() == null || query.correlationId().isBlank()) {
            return eventLogRepositoryPort.findAll();
        }
        return eventLogRepositoryPort.findByCorrelationId(query.correlationId().trim());
    }
}
