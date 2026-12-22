package com.example.amqp.infrastructure.adapter;

import com.example.amqp.application.assembler.MessageDtoAssembler;
import com.example.amqp.application.contract.command.PublishMessageCommand;
import com.example.amqp.application.contract.dto.MessagePublishedResult;
import com.example.amqp.application.contract.event.EventPriority;
import com.example.amqp.application.port.out.MessagePublisherPort;
import com.example.amqp.config.properties.AmqpAppProperties;
import com.example.amqp.infrastructure.messaging.assembler.PublishMessageAssembler;
import com.example.amqp.infrastructure.messaging.contract.payload.AmqpMessagePayload;
import com.example.amqp.infrastructure.messaging.contract.payload.AmqpOutboundMessage;
import com.example.amqp.infrastructure.messaging.producer.AmqpMessageProducer;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.concurrent.CompletableFuture;

/**
 * 訊息發布基礎設施適配器（Outbound Adapter）。
 *
 * <p>實作應用層的 {@link MessagePublisherPort}，作為基礎設施層的對外匯聚點，
 * 負責透過 {@link PublishMessageAssembler} 轉換出站封裝、委派 {@link AmqpMessageProducer}
 * 執行 AMQP 1.0 傳送，並以 {@link MessageDtoAssembler} 組裝回傳 DTO。</p>
 *
 * <p>本類別刻意宣告為 package-private 並透過 {@link Component} 由 Spring 掃描裝配，
 * 強制外部套件僅能依賴 {@link MessagePublisherPort} 介面。</p>
 */
@Component
class MessagePublisherAdapter implements MessagePublisherPort {

    private final AmqpMessageProducer amqpMessageProducer;
    private final PublishMessageAssembler publishMessageAssembler;
    private final MessageDtoAssembler dtoAssembler;
    private final AmqpAppProperties properties;

    /**
     * 建立訊息發布適配器。
     *
     * @param amqpMessageProducer     底層 AMQP 1.0 出站發送元件
     * @param publishMessageAssembler 應用層發布命令出站組裝器
     * @param dtoAssembler            應用層 DTO 組裝器
     * @param properties              應用程式 AMQP 設定屬性
     */
    MessagePublisherAdapter(
            AmqpMessageProducer amqpMessageProducer,
            PublishMessageAssembler publishMessageAssembler,
            MessageDtoAssembler dtoAssembler,
            AmqpAppProperties properties) {
        this.amqpMessageProducer = amqpMessageProducer;
        this.publishMessageAssembler = publishMessageAssembler;
        this.dtoAssembler = dtoAssembler;
        this.properties = properties;
    }

    /**
     * 同步發布訊息至 AMQP 1.0 Broker 並回傳確認結果 DTO。
     *
     * @param command 發布訊息命令
     * @return 已發布結果 DTO
     */
    @Override
    public MessagePublishedResult publish(PublishMessageCommand command) {
        AmqpOutboundMessage outboundMessage =
                publishMessageAssembler.toOutboundMessage(command, properties.destination());
        AmqpMessagePayload body = outboundMessage.body();

        amqpMessageProducer.send(outboundMessage);

        return dtoAssembler.toPublishedResult(
                body.id(),
                outboundMessage.destination(),
                body.correlationId(),
                body.targetId(),
                EventPriority.fromValue(body.priority()),
                Instant.now()
        );
    }

    /**
     * 非同步發布訊息至 AMQP 1.0 Broker 並於確認完成後組裝結果 DTO。
     *
     * @param command 發布訊息命令
     * @return 非同步的已發布結果 DTO
     */
    @Override
    public CompletableFuture<MessagePublishedResult> publishAsync(PublishMessageCommand command) {
        AmqpOutboundMessage outboundMessage =
                publishMessageAssembler.toOutboundMessage(command, properties.destination());
        AmqpMessagePayload body = outboundMessage.body();

        return amqpMessageProducer.sendAsync(outboundMessage)
                .thenApply(ignored -> dtoAssembler.toPublishedResult(
                        body.id(),
                        outboundMessage.destination(),
                        body.correlationId(),
                        body.targetId(),
                        EventPriority.fromValue(body.priority()),
                        Instant.now()
                ));
    }
}
