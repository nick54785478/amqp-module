package com.example.amqp.infrastructure.messaging.assembler;

import com.example.amqp.application.contract.command.PublishMessageCommand;
import com.example.amqp.application.contract.event.EventPriority;
import com.example.amqp.application.exception.InvalidMessageCommandException;
import com.example.amqp.infrastructure.messaging.contract.payload.AmqpMessagePayload;
import com.example.amqp.infrastructure.messaging.contract.payload.AmqpOutboundMessage;

import java.time.Instant;
import java.util.UUID;

/**
 * 應用層發布命令出站組裝器（Outbound Assembler for {@link PublishMessageCommand}）。
 *
 * <p>專責服務 {@code BaseEvent} / {@link PublishMessageCommand} 出站路徑，
 * 將應用層命令驗證並轉換為基礎設施層通用的 {@link AmqpOutboundMessage}（含純 JSON Body 與獨立 AMQP 標頭），
 * 與未來 {@code DomainEvent} 專屬組裝器職責清楚分離。</p>
 */
public class PublishMessageAssembler {

    /**
     * 將 {@link PublishMessageCommand} 驗證並組裝為 {@link AmqpOutboundMessage}。
     *
     * @param command            發布訊息命令
     * @param defaultDestination 系統設定的預設 AMQP 1.0 目標位址（當命令未指定時套用）
     * @return 標準化的 AMQP 1.0 出站發送封裝
     * @throws InvalidMessageCommandException 當命令、{@code targetId}、{@code payload} 或目標位址無效時拋出
     */
    public AmqpOutboundMessage toOutboundMessage(PublishMessageCommand command, String defaultDestination) {
        if (command == null) {
            throw new InvalidMessageCommandException("PublishMessageCommand must not be null");
        }
        if (isBlank(command.targetId())) {
            throw new InvalidMessageCommandException("PublishMessageCommand.targetId must not be blank");
        }
        if (command.payload() == null) {
            throw new InvalidMessageCommandException("PublishMessageCommand.payload must not be null");
        }

        String destination = isBlank(command.destination())
                ? defaultDestination
                : command.destination().trim();
        if (isBlank(destination)) {
            throw new InvalidMessageCommandException(
                    "AMQP destination must be provided in command or configured via app.amqp.destination");
        }

        String messageId = isBlank(command.messageId())
                ? UUID.randomUUID().toString()
                : command.messageId().trim();
        String correlationId = isBlank(command.correlationId())
                ? messageId
                : command.correlationId().trim();
        String targetId = command.targetId().trim();
        int priority = (command.priority() == null)
                ? EventPriority.NORMAL.value()
                : command.priority().value();

        AmqpMessagePayload body = new AmqpMessagePayload(
                messageId,
                targetId,
                priority,
                AmqpMessagePayload.DEFAULT_SCHEMA_VERSION,
                correlationId,
                command.payload(),
                Instant.now()
        );

        return new AmqpOutboundMessage(destination.trim(), body, command.headers(), command.durable());
    }

    private boolean isBlank(String value) {
        return value == null || value.isBlank();
    }
}
