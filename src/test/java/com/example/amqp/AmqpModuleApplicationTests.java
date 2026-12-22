package com.example.amqp;

import com.example.amqp.application.port.out.MessagePublisherPort;
import com.example.amqp.config.properties.AmqpAppProperties;
import com.example.amqp.domain.account.event.AccountDebitedEvent;
import com.example.amqp.domain.account.event.AccountRefundedEvent;
import com.example.amqp.domain.transfer.event.TransferCompensationStartedEvent;
import com.example.amqp.domain.transfer.event.TransferRequestedEvent;
import com.example.amqp.infrastructure.messaging.assembler.DomainEventAssembler;
import com.example.amqp.infrastructure.messaging.publisher.DomainEventAmqpPublisher;
import com.example.amqp.infrastructure.messaging.recorder.EventLogRecorder;
import com.example.amqp.presentation.listener.account.AccountSagaAmqpListener;
import com.example.amqp.presentation.listener.transfer.TransferSagaReplyAmqpListener;
import io.swagger.v3.oas.models.OpenAPI;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.client.AmqpClient;
import org.springframework.amqp.client.AmqpConnectionFactory;
import org.springframework.amqp.client.config.MethodAmqpMessageListenerContainerFactory;
import org.springframework.amqp.support.converter.JacksonJsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.amqp.autoconfigure.ConnectionOptionsCustomizer;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.retry.RetryTemplate;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.test.context.ActiveProfiles;

import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 驗證 Spring Boot 4.2 通用 AMQP 1.0、Port-Adapter、OpenAPI、H2 與聚合設定檔自動裝配測試。
 */
@SpringBootTest
@ActiveProfiles("test")
class AmqpModuleApplicationTests {

    @Autowired
    private AmqpClient amqpClient;

    @Autowired
    private AmqpConnectionFactory amqpConnectionFactory;

    @Autowired
    private MessageConverter messageConverter;

    @Autowired
    private MethodAmqpMessageListenerContainerFactory listenerContainerFactory;

    @Autowired
    private AmqpAppProperties amqpAppProperties;

    @Autowired
    private MessagePublisherPort messagePublisherPort;

    @Autowired
    private DomainEventAssembler domainEventAssembler;

    @Autowired
    private DomainEventAmqpPublisher domainEventAmqpPublisher;

    @Autowired
    private EventLogRecorder eventLogRecorder;

    @Autowired
    @Qualifier("eventLogTaskExecutor")
    private ThreadPoolTaskExecutor eventLogTaskExecutor;

    @Autowired
    private AccountSagaAmqpListener accountSagaAmqpListener;

    @Autowired
    private TransferSagaReplyAmqpListener transferSagaReplyAmqpListener;

    @Autowired
    private OpenAPI openAPI;

    @Autowired
    private DataSource dataSource;

    @Autowired
    @Qualifier("amqpConsumerRetryTemplate")
    private RetryTemplate amqpConsumerRetryTemplate;

    @Autowired
    @Qualifier("amqpProducerRetryTemplate")
    private RetryTemplate amqpProducerRetryTemplate;

    @Autowired
    private ConnectionOptionsCustomizer protonReconnectAndIdleCustomizer;

    /**
     * Feature: Spring Boot 4.2 通用 AMQP 1.0 與基底專案自動裝配
     *   Scenario: 載入測試組態並驗證所有核心 Bean 與領域事件路由聚合設定正確裝配
     *     Given 已配置 spring.amqp.*、app.amqp.*（含 domain-events 路由與優先級）、H2 與 OpenAPI 測試組態
     *     When Spring 應用程式上下文完成初始化
     *     Then 應自動裝配 AmqpClient、AmqpConnectionFactory、JacksonJsonMessageConverter 與監聽器工廠
     *     And 應自動註冊 package-private 的 MessagePublisherAdapter、DomainEventAssembler 與 DomainEventAmqpPublisher
     *     And AmqpAppProperties 應正確聚合並解析 application.yml 中的領域事件路由與優先級
     *     And 應正確載入 OpenAPI 與 H2 DataSource Bean
     */
    @Test
    void contextLoadsAndAutoConfiguresPortsAndAdapters() {
        assertThat(amqpClient).isNotNull();
        assertThat(amqpConnectionFactory).isNotNull();
        assertThat(messageConverter).isInstanceOf(JacksonJsonMessageConverter.class);
        assertThat(listenerContainerFactory).isNotNull();
        assertThat(amqpAppProperties.destination()).isEqualTo("/queues/demo.message.queue");
        assertThat(amqpAppProperties.sslEnabled()).isFalse();
        assertThat(amqpAppProperties.listeners().accountSaga()).isEqualTo("/queues/account.saga.queue");
        assertThat(amqpAppProperties.listeners().transferSagaReply()).isEqualTo("/queues/transfer.saga.reply.queue");
        assertThat(amqpAppProperties.domainEvents().routes()).hasSize(11);
        assertThat(amqpAppProperties.domainEvents().resolveRoute(TransferRequestedEvent.class))
                .contains("/exchanges/transfer.topic/transfer.requested");
        assertThat(amqpAppProperties.domainEvents().resolveRoute(AccountDebitedEvent.class))
                .contains("/exchanges/account.topic/account.debited");
        assertThat(amqpAppProperties.domainEvents().resolvePriority(TransferCompensationStartedEvent.class, 4))
                .isEqualTo(9);
        assertThat(amqpAppProperties.domainEvents().resolvePriority(AccountRefundedEvent.class, 4))
                .isEqualTo(9);
        assertThat(domainEventAssembler).isNotNull();
        assertThat(domainEventAmqpPublisher).isNotNull();
        assertThat(AopUtils.isAopProxy(eventLogRecorder)).isTrue();
        assertThat(eventLogTaskExecutor.getCorePoolSize()).isEqualTo(1);
        assertThat(eventLogTaskExecutor.getMaxPoolSize()).isEqualTo(1);
        assertThat(eventLogTaskExecutor.getThreadNamePrefix()).isEqualTo("event-log-");
        assertThat(accountSagaAmqpListener.dispatcher().registeredEventNames()).hasSize(3);
        assertThat(transferSagaReplyAmqpListener.dispatcher().registeredEventNames()).hasSize(5);
        assertThat(messagePublisherPort).isNotNull();
        assertThat(messagePublisherPort.getClass().getSimpleName()).isEqualTo("MessagePublisherAdapter");
        assertThat(openAPI).isNotNull();
        assertThat(openAPI.getInfo().getTitle()).isEqualTo("AMQP Module API");
        assertThat(dataSource).isNotNull();
        assertThat(amqpConsumerRetryTemplate).isNotNull();
        assertThat(amqpProducerRetryTemplate).isNotNull();
        assertThat(protonReconnectAndIdleCustomizer).isNotNull();
        assertThat(amqpAppProperties.retry().consumerEnabled()).isTrue();
        assertThat(amqpAppProperties.retry().consumerMaxRetries()).isEqualTo(3);
        assertThat(amqpAppProperties.retry().producerMaxRetries()).isEqualTo(2);
        assertThat(amqpAppProperties.reconnect().enabled()).isTrue();
        assertThat(amqpAppProperties.reconnect().maxAttempts()).isEqualTo(-1);
    }
}
