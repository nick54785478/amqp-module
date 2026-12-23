package com.example.amqp.config.config;

import com.example.amqp.application.assembler.DlqTestDtoAssembler;
import com.example.amqp.application.assembler.MessageDtoAssembler;
import com.example.amqp.application.port.in.TriggerDlqTestUseCase;
import com.example.amqp.application.port.out.EventLogRepositoryPort;
import com.example.amqp.application.port.out.MessagePublisherPort;
import com.example.amqp.application.service.DlqTestCommandService;
import com.example.amqp.application.service.EventLogQueryService;
import com.example.amqp.config.properties.AmqpAppProperties;
import com.example.amqp.infrastructure.messaging.assembler.DomainEventAssembler;
import com.example.amqp.infrastructure.messaging.assembler.PublishMessageAssembler;
import com.example.amqp.infrastructure.messaging.producer.AmqpMessageProducer;
import com.example.amqp.infrastructure.messaging.publisher.DomainEventAmqpPublisher;
import com.example.amqp.infrastructure.messaging.recorder.EventLogRecorder;
import com.example.amqp.infrastructure.persistence.eventlog.repository.EventLogJpaRepository;
import com.example.amqp.presentation.assembler.DlqTestResourceAssembler;
import com.example.amqp.presentation.assembler.EventLogResourceAssembler;
import com.example.amqp.presentation.listener.demo.DlqTestAmqpListener;
import org.springframework.amqp.client.AmqpClient;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.amqp.autoconfigure.AmqpClientCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.retry.RetryTemplate;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import tools.jackson.databind.json.JsonMapper;

import java.util.concurrent.ThreadPoolExecutor;

/**
 * AMQP 1.0 專案全域配置（Configuration Layer - The Dirtiest Layer）。
 *
 * <p>集中聚合所有通用 AMQP 1.0 基礎設施元件與領域事件歷程（{@code event_logs}）元件：
 * 包含 {@code BaseEvent} 與 {@code DomainEvent} 雙軌組裝器、事件歷程記錄與查詢、
 * 交易後發布橋接器、底層發信機與 {@link AmqpClient} 客製化；{@code infrastructure/adapter/}
 * 內的 package-private {@code @Component} 適配器由 {@code @SpringBootApplication} 自動掃描註冊。</p>
 */
@Configuration
@EnableAsync
public class AmqpConfiguration {

    /**
     * 註冊應用層 DTO 組裝器。
     */
    @Bean
    public MessageDtoAssembler messageDtoAssembler() {
        return new MessageDtoAssembler();
    }

    /**
     * 註冊基礎設施層發布命令出站組裝器（{@code PublishMessageCommand} → {@code AmqpOutboundMessage}）。
     */
    @Bean
    public PublishMessageAssembler publishMessageAssembler() {
        return new PublishMessageAssembler();
    }

    /**
     * 註冊統一領域事件出站組裝器（由 {@link AmqpAppProperties} 讀取 {@code app.amqp.domain-events.*} 路由與優先級）。
     */
    @Bean
    public DomainEventAssembler domainEventAssembler(AmqpAppProperties properties) {
        return new DomainEventAssembler(properties);
    }

    /**
     * 客製化 Spring Boot 4.2 自動裝配的 {@code AmqpClient.Builder}，套用發送確認逾時設定。
     */
    @Bean
    public AmqpClientCustomizer amqpClientCustomizer(AmqpAppProperties properties) {
        return builder -> builder.completionTimeout(properties.sendTimeout());
    }

    /**
     * 註冊底層 AMQP 1.0 出站訊息發送元件（掛載暫時性錯誤短退避重試模板）。
     */
    @Bean
    public AmqpMessageProducer amqpMessageProducer(
            AmqpClient amqpClient,
            AmqpAppProperties properties,
            @Qualifier("amqpProducerRetryTemplate") RetryTemplate producerRetryTemplate) {
        return new AmqpMessageProducer(amqpClient, properties, producerRetryTemplate);
    }

    /**
     * 註冊事件歷程非同步寫入專用單執行緒池（{@code event-log-}）。
     *
     * <p>刻意固定為單執行緒（{@code corePoolSize = 1, maxPoolSize = 1}），確保經由 {@code AFTER_COMMIT}
     * 排入之領域事件歷程嚴格依 FIFO 順序落表至 {@code event_logs}，避免多執行緒搶鎖導致 {@code sequenceNo}
     * 時序錯亂；優雅停機時會等待佇列中既有任務寫入完成。</p>
     *
     * @return 事件歷程專用 {@link ThreadPoolTaskExecutor}
     */
    @Bean("eventLogTaskExecutor")
    public ThreadPoolTaskExecutor eventLogTaskExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(1);
        executor.setMaxPoolSize(1);
        executor.setQueueCapacity(1000);
        executor.setThreadNamePrefix("event-log-");
        executor.setWaitForTasksToCompleteOnShutdown(true);
        executor.setAwaitTerminationSeconds(10);
        executor.setRejectedExecutionHandler(new ThreadPoolExecutor.CallerRunsPolicy());
        executor.initialize();
        return executor;
    }

    /**
     * 註冊領域事件歷程非同步自動記錄器（透過 {@code @Async("eventLogTaskExecutor")} AOP 代理於背景獨立交易寫入 {@code event_logs}）。
     */
    @Bean
    public EventLogRecorder eventLogRecorder(
            EventLogJpaRepository eventLogJpaRepository,
            JsonMapper jsonMapper) {
        return new EventLogRecorder(eventLogJpaRepository, jsonMapper);
    }

    /**
     * 註冊領域事件 AMQP 1.0 交易後發布橋接器（{@code AFTER_COMMIT} 非同步落表 {@code event_logs} 並派送 AMQP 1.0 訊息）。
     */
    @Bean
    public DomainEventAmqpPublisher domainEventAmqpPublisher(
            DomainEventAssembler domainEventAssembler,
            AmqpMessageProducer amqpMessageProducer,
            EventLogRecorder eventLogRecorder) {
        return new DomainEventAmqpPublisher(domainEventAssembler, amqpMessageProducer, eventLogRecorder);
    }

    /**
     * 註冊領域事件歷程查詢服務。
     */
    @Bean
    public EventLogQueryService eventLogQueryService(EventLogRepositoryPort eventLogRepositoryPort) {
        return new EventLogQueryService(eventLogRepositoryPort);
    }

    /**
     * 註冊領域事件歷程表現層組裝器。
     */
    @Bean
    public EventLogResourceAssembler eventLogResourceAssembler() {
        return new EventLogResourceAssembler();
    }

    /**
     * 註冊 DLQ 測試應用層 DTO 組裝器。
     */
    @Bean
    public DlqTestDtoAssembler dlqTestDtoAssembler() {
        return new DlqTestDtoAssembler();
    }

    /**
     * 註冊 DLQ 測試命令服務（實作 {@link TriggerDlqTestUseCase}）。
     */
    @Bean
    public DlqTestCommandService dlqTestCommandService(
            MessagePublisherPort messagePublisherPort,
            DlqTestDtoAssembler dlqTestDtoAssembler) {
        return new DlqTestCommandService(messagePublisherPort, dlqTestDtoAssembler);
    }

    /**
     * 註冊 DLQ 測試表現層組裝器。
     */
    @Bean
    public DlqTestResourceAssembler dlqTestResourceAssembler() {
        return new DlqTestResourceAssembler();
    }

    /**
     * 註冊 DLQ 測試專用 AMQP 1.0 入站監聽器（訂閱 {@code app.amqp.destination} 驗證原生 DLQ 路由）。
     */
    @Bean
    public DlqTestAmqpListener dlqTestAmqpListener(
            TriggerDlqTestUseCase triggerDlqTestUseCase,
            DlqTestResourceAssembler dlqTestResourceAssembler) {
        return new DlqTestAmqpListener(triggerDlqTestUseCase, dlqTestResourceAssembler);
    }
}
