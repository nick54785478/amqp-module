package com.example.amqp.application.port.out;

import com.example.amqp.application.contract.dto.EventLogSearchedView;

import java.util.List;

/**
 * 領域事件歷程查詢儲存庫出站埠（Outbound Port：{@code N + Repository + Port}）。
 *
 * <p>位於應用層 {@code port/out/}，供查詢服務（{@code EventLogQueryService}）向基礎設施層
 * （{@code EventLogRepositoryAdapter}）讀取 {@code event_logs} 唯讀投影資料，
 * 嚴格避免任何 ORM 持久化實體外洩至應用層。</p>
 */
public interface EventLogRepositoryPort {

    /**
     * 查詢全系統所有已記錄的領域事件歷程（依自增序號由舊至新排序）。
     *
     * @return 全部事件歷程投影清單（無資料時回傳空清單）
     */
    List<EventLogSearchedView> findAll();

    /**
     * 依關聯追蹤識別碼查詢單一跨聚合流程之完整事件歷程（依自增序號由舊至新排序）。
     *
     * @param correlationId 跨聚合關聯追蹤識別碼（例如 SAGA 識別碼）
     * @return 該關聯流程之事件歷程投影清單（無資料時回傳空清單）
     */
    List<EventLogSearchedView> findByCorrelationId(String correlationId);
}
