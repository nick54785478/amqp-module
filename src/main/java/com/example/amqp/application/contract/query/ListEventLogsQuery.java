package com.example.amqp.application.contract.query;

/**
 * 查詢領域事件歷程物件（{@code V + N + Query}）。
 *
 * @param correlationId 選填；指定時僅回傳該關聯流程之完整事件時間軸，為空白或 {@code null} 時回傳全部歷程
 */
public record ListEventLogsQuery(
        String correlationId
) {

    /**
     * 建立查詢全部事件歷程之查詢物件。
     *
     * @return 無條件之 {@link ListEventLogsQuery}
     */
    public static ListEventLogsQuery all() {
        return new ListEventLogsQuery(null);
    }
}
