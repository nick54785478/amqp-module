package com.example.amqp.application.contract.dto;

import com.example.amqp.application.contract.event.EventPriority;

import java.time.Instant;

/**
 * 訊息已發布結果（Application DTO）。
 *
 * <p>嚴格作為純資料載體（Pure Data Carrier），不含任何轉換方法；
 * 轉換建立職責由 {@code MessageDtoAssembler} 專責處理。</p>
 *
 * @param messageId     已發布訊息的唯一識別碼
 * @param destination   實際發送之 AMQP 1.0 目標位址
 * @param correlationId 關聯追蹤識別碼
 * @param targetId      外部業務目標代碼
 * @param priority      事件優先級
 * @param publishedAt   Broker 確認接收時間（UTC）
 */
public record MessagePublishedResult(
        String messageId,
        String destination,
        String correlationId,
        String targetId,
        EventPriority priority,
        Instant publishedAt
) {
}
