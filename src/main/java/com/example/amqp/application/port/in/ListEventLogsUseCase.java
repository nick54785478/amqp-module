package com.example.amqp.application.port.in;

import com.example.amqp.application.contract.dto.EventLogSearchedView;
import com.example.amqp.application.contract.query.ListEventLogsQuery;

import java.util.List;

/**
 * 查詢領域事件歷程用例介面（Inbound Port / Use Case）。
 *
 * <p>位於應用層 {@code port/in/}，供表現層（如 {@code EventLogController}）查詢持久化於
 * {@code event_logs} 的領域事件時間軸，支援全系統歷程檢視或依 {@code correlationId} 追蹤單一流程。</p>
 */
public interface ListEventLogsUseCase {

    /**
     * 依查詢條件取得領域事件歷程投影清單（依資料庫自增序號遞增排序）。
     *
     * @param query 查詢條件；指定 {@code correlationId} 時僅回傳該關聯流程事件，為空或空白時回傳全部事件
     * @return 依發生先後順序排列的 {@link EventLogSearchedView} 清單（查無資料時回傳空清單）
     */
    List<EventLogSearchedView> list(ListEventLogsQuery query);
}
