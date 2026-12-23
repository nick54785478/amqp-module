package com.example.amqp.config.config;

import com.example.amqp.config.properties.AmqpAppProperties;
import com.example.amqp.domain.account.exception.AccountNotFoundException;
import com.example.amqp.domain.transfer.exception.InvalidTransferException;
import org.aopalliance.intercept.MethodInterceptor;
import org.aopalliance.intercept.MethodInvocation;
import org.apache.qpid.protonj2.client.ConnectionOptions;
import org.apache.qpid.protonj2.client.Delivery;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.AmqpAcknowledgment;
import org.springframework.boot.amqp.autoconfigure.ConnectionOptionsCustomizer;
import org.springframework.core.retry.RetryTemplate;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@link AmqpResilienceConfiguration} 單元測試（驗證消費端重試策略、不可重試例外直接拒收與 ProtonJ2 重連設定）。
 */
class AmqpResilienceConfigurationTest {

    private AmqpResilienceConfiguration configuration;
    private AmqpAppProperties properties;
    private MethodInterceptor consumerRetryAdvice;

    @BeforeEach
    void setUp() {
        configuration = new AmqpResilienceConfiguration();
        AmqpAppProperties.RetryProperties fastRetry = new AmqpAppProperties.RetryProperties(
                Boolean.TRUE,
                2,
                Duration.ofMillis(10),
                2.0d,
                Duration.ofMillis(50),
                Boolean.TRUE,
                2,
                Duration.ofMillis(10),
                2.0d,
                Duration.ofMillis(50)
        );
        AmqpAppProperties.ReconnectProperties reconnect = new AmqpAppProperties.ReconnectProperties(
                Boolean.TRUE,
                Duration.ofSeconds(45),
                Duration.ofSeconds(2),
                Duration.ofSeconds(20),
                -1
        );
        properties = new AmqpAppProperties(
                "/queues/demo.message.queue",
                Duration.ofSeconds(5),
                Boolean.TRUE,
                Boolean.FALSE,
                AmqpAppProperties.ListenersProperties.defaults(),
                AmqpAppProperties.DomainEventProperties.empty(),
                fastRetry,
                reconnect
        );
        RetryTemplate consumerRetryTemplate = configuration.amqpConsumerRetryTemplate(properties);
        consumerRetryAdvice = configuration.amqpConsumerRetryAdvice(consumerRetryTemplate);
    }

    /**
     * Feature: AMQP 1.0 消費端應用層 In-Memory Retry（方案 A）
     *   Scenario: 遭遇暫時性故障於第 3 次（第 2 次重試）恢復成功
     *     Given consumerMaxRetries 設為 2（總計最多嘗試 3 次）
     *     When 監聽器前 2 次拋出暫時性 IllegalStateException、第 3 次正常回傳 "OK"
     *     Then consumerRetryAdvice 應自動重試並在最終成功回傳 "OK"，總執行次數為 3
     */
    @Test
    void consumerRetrySucceedsWhenTransientFailureRecoversWithinLimit() throws Throwable {
        AtomicInteger attempts = new AtomicInteger();
        Delivery delivery = mock(Delivery.class);
        AmqpAcknowledgment acknowledgment = mock(AmqpAcknowledgment.class);
        MethodInvocation invocation = mock(MethodInvocation.class);
        when(invocation.getArguments()).thenReturn(new Object[]{delivery, acknowledgment});
        when(invocation.proceed()).thenAnswer(inv -> {
            if (attempts.incrementAndGet() < 3) {
                throw new IllegalStateException("Transient DB pool timeout");
            }
            return "OK";
        });

        Object result = consumerRetryAdvice.invoke(invocation);

        assertThat(result).isEqualTo("OK");
        assertThat(attempts.get()).isEqualTo(3);
        verify(acknowledgment).acknowledge(AmqpAcknowledgment.Status.ACCEPT);
    }

    /**
     * Feature: AMQP 1.0 消費端應用層 In-Memory Retry（方案 A）
     *   Scenario: 暫時性故障超過最大重試次數後轉拋 AmqpRejectAndDontRequeueException 並明確送出 AMQP REJECT
     *     Given consumerMaxRetries 設為 2（總計最多嘗試 3 次）
     *     When 監聽器每次皆拋出暫時性 RuntimeException
     *     Then 應恰好執行 3 次（1 次首次 + 2 次重試）
     *     And 應明確呼叫 AmqpAcknowledgment.acknowledge(REJECT) 以觸發原生 DLQ
     *     And 最終應拋出 AmqpRejectAndDontRequeueException
     */
    @Test
    void consumerRetryExhaustionThrowsRejectAndDontRequeueException() throws Throwable {
        AtomicInteger attempts = new AtomicInteger();
        Delivery delivery = mock(Delivery.class);
        AmqpAcknowledgment acknowledgment = mock(AmqpAcknowledgment.class);
        MethodInvocation invocation = mock(MethodInvocation.class);
        when(invocation.getArguments()).thenReturn(new Object[]{delivery, acknowledgment});
        when(invocation.proceed()).thenAnswer(inv -> {
            attempts.incrementAndGet();
            throw new IllegalStateException("Persistent temporary outage");
        });

        assertThatThrownBy(() -> consumerRetryAdvice.invoke(invocation))
                .isInstanceOf(AmqpRejectAndDontRequeueException.class)
                .hasCauseInstanceOf(IllegalStateException.class);
        assertThat(attempts.get()).isEqualTo(3);
        verify(acknowledgment).acknowledge(AmqpAcknowledgment.Status.REJECT);
    }

    /**
     * Feature: AMQP 1.0 消費端永久性錯誤防重試保護
     *   Scenario: 遇到領域驗證或未知事件等不可重試異常時 0 次重試立即拒收
     *     Given consumerMaxRetries 設為 2 且已排除 IllegalArgumentException、InvalidTransferException、AccountNotFoundException
     *     When 監聽器拋出上述任一永久性異常
     *     Then 應僅執行 1 次（0 次重試）並立即拋出 AmqpRejectAndDontRequeueException
     */
    @Test
    void nonRetryableDomainAndValidationExceptionsFailFastWithoutRetry() throws Throwable {
        assertFailFastOnce(new IllegalArgumentException("Unsupported inbound event"));
        assertFailFastOnce(new InvalidTransferException("Invalid transfer amount"));
        assertFailFastOnce(new AccountNotFoundException("USER-UNKNOWN"));
    }

    /**
     * Feature: Apache Qpid ProtonJ2 連線心跳與自動重連配置
     *   Scenario: 透過 ConnectionOptionsCustomizer 套用 app.amqp.reconnect.* 設定
     *     Given 已配置 idleTimeout=45s、initialDelay=2s、maxDelay=20s、maxAttempts=-1
     *     When 套用 protonReconnectAndIdleCustomizer 至 ProtonJ2 ConnectionOptions
     *     Then ConnectionOptions 應正確啟用重連、指數退避、心跳逾時與連線事件監聽器
     */
    @Test
    void protonReconnectCustomizerAppliesIdleTimeoutAndExponentialReconnect() {
        ConnectionOptionsCustomizer customizer = configuration.protonReconnectAndIdleCustomizer(properties);
        ConnectionOptions options = new ConnectionOptions();

        customizer.customize(options);

        assertThat(options.idleTimeout()).isEqualTo(45_000L);
        assertThat(options.sslEnabled()).isFalse();
        assertThat(options.reconnectEnabled()).isTrue();
        assertThat(options.reconnectOptions().reconnectDelay()).isEqualTo(2_000);
        assertThat(options.reconnectOptions().maxReconnectDelay()).isEqualTo(20_000);
        assertThat(options.reconnectOptions().useReconnectBackOff()).isTrue();
        assertThat(options.reconnectOptions().reconnectBackOffMultiplier()).isEqualTo(2.0d);
        assertThat(options.reconnectOptions().maxReconnectAttempts()).isEqualTo(-1);
        assertThat(options.connectedHandler()).isNotNull();
        assertThat(options.reconnectedHandler()).isNotNull();
        assertThat(options.interruptedHandler()).isNotNull();
        assertThat(options.disconnectedHandler()).isNotNull();

        AmqpAppProperties sslProperties = new AmqpAppProperties(
                "demo.message.queue",
                Duration.ofSeconds(5),
                Boolean.TRUE,
                Boolean.TRUE,
                AmqpAppProperties.ListenersProperties.defaults(),
                AmqpAppProperties.DomainEventProperties.empty(),
                properties.retry(),
                properties.reconnect()
        );
        ConnectionOptions sslOptions = new ConnectionOptions();
        configuration.protonReconnectAndIdleCustomizer(sslProperties).customize(sslOptions);
        assertThat(sslOptions.sslEnabled()).isTrue();
    }

    private void assertFailFastOnce(RuntimeException nonRetryable) throws Throwable {
        AtomicInteger attempts = new AtomicInteger();
        Delivery delivery = mock(Delivery.class);
        AmqpAcknowledgment acknowledgment = mock(AmqpAcknowledgment.class);
        MethodInvocation invocation = mock(MethodInvocation.class);
        when(invocation.getArguments()).thenReturn(new Object[]{delivery, acknowledgment});
        when(invocation.proceed()).thenAnswer(inv -> {
            attempts.incrementAndGet();
            throw nonRetryable;
        });

        assertThatThrownBy(() -> consumerRetryAdvice.invoke(invocation))
                .isInstanceOf(AmqpRejectAndDontRequeueException.class)
                .hasCause(nonRetryable);
        assertThat(attempts.get()).isEqualTo(1);
        verify(acknowledgment).acknowledge(AmqpAcknowledgment.Status.REJECT);
    }
}
