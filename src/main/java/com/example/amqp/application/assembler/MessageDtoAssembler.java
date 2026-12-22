package com.example.amqp.application.assembler;

import com.example.amqp.application.contract.dto.MessagePublishedResult;
import com.example.amqp.application.contract.event.EventPriority;

import java.time.Instant;

/**
 * 訊息應用層 DTO 組裝器（Assembler）。
 *
 * <p>集中負責組裝應用層對外回傳的結果 DTO（如 {@link MessagePublishedResult}），
 * 確保 DTO 本身嚴格維持純資料載體職責。</p>
 */
public class MessageDtoAssembler {

    /**
     * 組裝訊息已發布結果 DTO。
     *
     * @param messageId     訊息唯一識別碼
     * @param destination   實際目標位址
     * @param correlationId 關聯追蹤識別碼
     * @param targetId      外部業務目標代碼
     * @param priority      事件優先級
     * @param publishedAt   發布確認時間（UTC）
     * @return {@link MessagePublishedResult}
     */
    public MessagePublishedResult toPublishedResult(
            String messageId,
            String destination,
            String correlationId,
            String targetId,
            EventPriority priority,
            Instant publishedAt) {
        return new MessagePublishedResult(
                messageId,
                destination,
                correlationId,
                targetId,
                priority,
                publishedAt
        );
    }
}
