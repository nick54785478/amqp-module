package com.example.amqp.infrastructure.adapter;

import com.example.amqp.application.assembler.MessageDtoAssembler;
import com.example.amqp.application.contract.command.PublishMessageCommand;
import com.example.amqp.application.contract.dto.MessagePublishedResult;
import com.example.amqp.application.contract.event.BaseEvent;
import com.example.amqp.application.contract.event.EventPriority;
import com.example.amqp.application.exception.InvalidMessageCommandException;
import com.example.amqp.application.exception.MessagePublishException;
import com.example.amqp.config.config.AmqpResilienceConfiguration;
import com.example.amqp.config.properties.AmqpAppProperties;
import com.example.amqp.infrastructure.messaging.assembler.PublishMessageAssembler;
import com.example.amqp.infrastructure.messaging.contract.constant.AmqpMessageHeaders;
import com.example.amqp.infrastructure.messaging.contract.payload.AmqpMessagePayload;
import com.example.amqp.infrastructure.messaging.contract.payload.AmqpOutboundMessage;
import com.example.amqp.infrastructure.messaging.producer.AmqpMessageProducer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.amqp.client.AmqpClient;
import org.springframework.amqp.client.AmqpClientNackReceivedException;
import org.springframework.core.retry.RetryTemplate;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@link MessagePublisherAdapter} 與 {@link AmqpMessageProducer} 單元測試。
 */
@ExtendWith(MockitoExtension.class)
class MessagePublisherAdapterTest {

    @Mock
    private AmqpClient amqpClient;

    @Mock
    private AmqpClient.SendSpec sendSpec;

    @Mock
    private AmqpClient.SendSpec.ConvertAndSendSpec convertAndSendSpec;

    private AmqpMessageProducer producer;
    private MessagePublisherAdapter adapter;

    @BeforeEach
    void setUp() {
        AmqpAppProperties properties = AmqpAppProperties.of(
                "/queues/default.queue",
                Duration.ofMillis(200),
                true
        );
        producer = new AmqpMessageProducer(amqpClient, properties);
        adapter = new MessagePublisherAdapter(
                producer,
                new PublishMessageAssembler(),
                new MessageDtoAssembler(),
                properties
        );
    }

    /**
     * Feature: 透過 MessagePublisherPort 發布 EDA BaseEvent 訊息
     *   Scenario: 直接傳入實作 BaseEvent 的高優先級事件並寫入 AMQP 1.0 標準屬性
     *     Given 已設定預設目標位址 "/queues/default.queue" 且 Broker 會回傳接受確認
     *     And 建立一個實作 BaseEvent 的高優先級事件（EventPriority.HIGH）
     *     When 呼叫 publish(new PublishMessageCommand(event))
     *     Then 應以 eventId 作為 AMQP messageId、targetId 寫入 x-target-id 標頭
     *     And 應將純 int 優先級 9 同時寫入 AMQP 1.0 Header 與 AmqpMessagePayload
     *     And 回傳的 MessagePublishedResult 應完整反映事件識別欄位
     */
    @Test
    void publishBaseEventMapsMetadataAndAmqpPriority() {
        stubFluentChain(CompletableFuture.completedFuture(true));

        SampleOrderEvent event = new SampleOrderEvent(
                "evt-uuid-001", "ORD-2026-01", EventPriority.HIGH, 5000);

        MessagePublishedResult result = adapter.publish(new PublishMessageCommand(event));

        ArgumentCaptor<Object> bodyCaptor = ArgumentCaptor.forClass(Object.class);
        verify(amqpClient).to("/queues/default.queue");
        verify(sendSpec).body(bodyCaptor.capture());
        verify(convertAndSendSpec).messageId("evt-uuid-001");
        verify(convertAndSendSpec).durable(true);
        verify(convertAndSendSpec).priority(9);
        verify(convertAndSendSpec).header(AmqpMessageHeaders.TARGET_ID, "ORD-2026-01");
        verify(convertAndSendSpec).header(AmqpMessageHeaders.SCHEMA_VERSION, AmqpMessagePayload.DEFAULT_SCHEMA_VERSION);
        verify(convertAndSendSpec).header(AmqpMessageHeaders.CORRELATION_ID, "evt-uuid-001");
        verify(convertAndSendSpec).send();

        assertThat(bodyCaptor.getValue()).isInstanceOf(AmqpMessagePayload.class);
        AmqpMessagePayload outboundPayload = (AmqpMessagePayload) bodyCaptor.getValue();
        assertThat(outboundPayload.payload()).isEqualTo(event);
        assertThat(outboundPayload.targetId()).isEqualTo("ORD-2026-01");
        assertThat(outboundPayload.priority()).isEqualTo(9);
        assertThat(result.messageId()).isEqualTo("evt-uuid-001");
        assertThat(result.targetId()).isEqualTo("ORD-2026-01");
        assertThat(result.priority()).isEqualTo(EventPriority.HIGH);
        assertThat(result.destination()).isEqualTo("/queues/default.queue");
        assertThat(result.publishedAt()).isNotNull();
    }

    /**
     * Feature: 透過 MessagePublisherPort 發布 AMQP 1.0 訊息
     *   Scenario: 同步發布至自訂目標位址並覆寫標頭、優先級與持久化旗標
     *     Given Broker 會回傳接受確認
     *     When 呼叫 publish 並指定自訂 destination、messageId、correlationId、targetId、priority、headers 與 durable=false
     *     Then 應發送至自訂目標位址，且自訂 headers 僅寫入 AMQP 1.0 標頭而不重複置於 JSON Body
     */
    @Test
    void publishHonorsCustomDestinationHeadersAndDurableOverride() {
        stubFluentChain(CompletableFuture.completedFuture(true));

        PublishMessageCommand command = new PublishMessageCommand(
                "/queues/custom.order.queue",
                "msg-1001",
                "corr-2002",
                "ORD-1",
                EventPriority.LOW,
                Map.of("orderId", "ORD-1"),
                Map.of("x-tenant", "tw-prod"),
                false
        );

        MessagePublishedResult result = adapter.publish(command);

        verify(amqpClient).to("/queues/custom.order.queue");
        verify(convertAndSendSpec).messageId("msg-1001");
        verify(convertAndSendSpec).durable(false);
        verify(convertAndSendSpec).priority(1);
        verify(convertAndSendSpec).header("x-tenant", "tw-prod");
        assertThat(result.messageId()).isEqualTo("msg-1001");
        assertThat(result.correlationId()).isEqualTo("corr-2002");
        assertThat(result.targetId()).isEqualTo("ORD-1");
        assertThat(result.priority()).isEqualTo(EventPriority.LOW);
        assertThat(result.destination()).isEqualTo("/queues/custom.order.queue");
    }

    /**
     * Feature: 透過 MessagePublisherPort 非同步發布 AMQP 1.0 訊息
     *   Scenario: 非同步發布獲得 Broker 確認後回傳 MessagePublishedResult
     *     Given Broker 非同步回傳接受確認
     *     When 呼叫 publishAsync 發布訊息命令（未指定 priority 應套用 NORMAL）
     *     Then 回傳的 CompletableFuture 應成功完成並包含 NORMAL 優先級與正確的 MessagePublishedResult
     */
    @Test
    void publishAsyncCompletesWithPublishedResultWhenAccepted() {
        stubFluentChain(CompletableFuture.completedFuture(true));

        MessagePublishedResult result = adapter.publishAsync(
                new PublishMessageCommand("TARGET-ASYNC", "async payload")).join();

        verify(convertAndSendSpec).priority(EventPriority.NORMAL.value());
        assertThat(result.destination()).isEqualTo("/queues/default.queue");
        assertThat(result.targetId()).isEqualTo("TARGET-ASYNC");
        assertThat(result.priority()).isEqualTo(EventPriority.NORMAL);
        assertThat(result.messageId()).isNotBlank();
        assertThat(result.publishedAt()).isNotNull();
    }

    /**
     * Feature: 底層 AmqpMessageProducer 供 DomainEvent 橋接器直接共用
     *   Scenario: 透過預設 durable 便利方法發送純 AmqpMessagePayload 並驗證參數防呆
     *     Given Broker 會回傳接受確認
     *     When 直接呼叫 producer.send(destination, body)
     *     Then 應套用系統預設 durable=true 完成發送
     *     When 傳入 null 或空白位址的 AmqpOutboundMessage
     *     Then 應立即拋出 IllegalArgumentException
     */
    @Test
    void producerSupportsDirectDomainEventDispatchAndValidatesArguments() {
        stubFluentChain(CompletableFuture.completedFuture(true));

        AmqpMessagePayload domainPayload = new AmqpMessagePayload(
                "dom-evt-1",
                "ORDER-99",
                AmqpMessagePayload.DEFAULT_PRIORITY,
                AmqpMessagePayload.DEFAULT_SCHEMA_VERSION,
                "corr-99",
                Map.of("status", "CONFIRMED"),
                Instant.now()
        );

        producer.send("/exchanges/order.topic/order.confirmed", domainPayload);

        verify(amqpClient).to("/exchanges/order.topic/order.confirmed");
        verify(convertAndSendSpec).durable(true);
        verify(convertAndSendSpec).priority(4);

        assertThatThrownBy(() -> producer.send((AmqpOutboundMessage) null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> producer.send(" ", domainPayload))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> producer.send("/queues/default.queue", null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * Feature: 透過 MessagePublisherPort 發布 AMQP 1.0 訊息
     *   Scenario: Broker 拒收訊息時拋出 MessagePublishException
     *     Given Broker 回傳 false 表示未接受訊息
     *     When 呼叫 publish 發送訊息
     *     Then 應拋出 MessagePublishException 並記錄對應的 messageId 與 destination
     */
    @Test
    void publishThrowsMessagePublishExceptionWhenBrokerRejects() {
        stubFluentChain(CompletableFuture.completedFuture(false));

        PublishMessageCommand command = new PublishMessageCommand(
                "/queues/default.queue", "msg-reject", "corr-1", "TARGET-1",
                EventPriority.NORMAL, "rejected", Map.of(), true);

        assertThatThrownBy(() -> adapter.publish(command))
                .isInstanceOf(MessagePublishException.class)
                .hasMessageContaining("Broker did not accept AMQP 1.0 message")
                .extracting("messageId", "destination")
                .containsExactly("msg-reject", "/queues/default.queue");
    }

    /**
     * Feature: AMQP 1.0 Exchange Pub/Sub 無訂閱者（RELEASED）容錯與點對點／REJECTED 嚴格檢查
     *   Scenario: 發送領域事件至 Exchange 但尚無任何 Queue 綁定該 Routing Key 時允許放行；
     *             但若為 REJECTED 或目標為 Queue 則仍須拋出 MessagePublishException
     *     Given RabbitMQ 4.x 針對無匹配佇列的 Exchange 訊息回覆 RELEASED（觸發 AmqpClientNackReceivedException）
     *     When 同步與非同步發送至 "/exchanges/account.topic/account.created"
     *     Then 兩者皆不應拋出例外，允許 Pub/Sub 廣播事件在零訂閱者時正常完成
     *     When 相同 Exchange 收到 REJECTED，或點對點佇列 "/queues/default.queue" 收到 RELEASED
     *     Then 皆須拋出包含底層原因的 MessagePublishException
     */
    @Test
    void producerAllowsReleasedOnExchangeBroadcastButFailsOnRejectedOrQueueRelease() {
        AmqpMessagePayload exchangePayload = new AmqpMessagePayload(
                "evt-unroutable-1",
                "ACC-1",
                AmqpMessagePayload.DEFAULT_PRIORITY,
                AmqpMessagePayload.DEFAULT_SCHEMA_VERSION,
                "evt-unroutable-1",
                Map.of("event", "AccountCreatedEvent"),
                Instant.now()
        );

        CompletableFuture<Boolean> releasedFuture = CompletableFuture.failedFuture(
                new AmqpClientNackReceivedException("The message was not accepted, but RELEASED", null));
        stubFluentChain(releasedFuture);

        // 1. Exchange 廣播無訂閱者（RELEASED）→ 同步與非同步皆應放行
        producer.send("/exchanges/account.topic/account.created", exchangePayload);
        producer.sendAsync(new AmqpOutboundMessage("/exchanges/account.topic/account.created", exchangePayload)).join();

        // 2. 點對點 Queue 收到 RELEASED → 仍應拋出 MessagePublishException
        assertThatThrownBy(() -> producer.send("/queues/default.queue", exchangePayload))
                .isInstanceOf(MessagePublishException.class)
                .hasMessageContaining("RELEASED");

        // 3. Exchange 收到 REJECTED（例如 Exchange 不存在或 Broker 實質拒收）→ 仍應拋出 MessagePublishException
        CompletableFuture<Boolean> rejectedFuture = CompletableFuture.failedFuture(
                new AmqpClientNackReceivedException("The message was not accepted, but REJECTED", null));
        stubFluentChain(rejectedFuture);

        assertThatThrownBy(() -> producer.send("/exchanges/account.topic/account.created", exchangePayload))
                .isInstanceOf(MessagePublishException.class)
                .hasMessageContaining("REJECTED");
    }

    /**
     * Feature: AMQP 1.0 發送端暫時性錯誤短退避重試（方案 A）
     *   Scenario: 首次發送逾時、第 2 次成功時自動復原；但遇 Broker 實質 REJECTED 時不重試
     *     Given 已為 AmqpMessageProducer 注入發送端 RetryTemplate（producerMaxRetries=2）
     *     When 首次 send() 逾時、第 2 次 Broker 回覆 Accepted
     *     Then 應自動重試並成功完成，底層 send() 共呼叫 2 次
     *     When Broker 回覆 REJECTED（AmqpClientNackReceivedException）
     *     Then 應立即拋出 MessagePublishException 且僅呼叫 1 次（0 次重試）
     */
    @Test
    void producerRetryRecoversFromTransientTimeoutButDoesNotRetryRejected() {
        AmqpAppProperties retryProps = new AmqpAppProperties(
                "/queues/default.queue",
                Duration.ofMillis(40),
                Boolean.TRUE,
                Boolean.FALSE,
                AmqpAppProperties.ListenersProperties.defaults(),
                AmqpAppProperties.DomainEventProperties.empty(),
                new AmqpAppProperties.RetryProperties(
                        Boolean.TRUE, 2, Duration.ofMillis(10), 2.0d, Duration.ofMillis(50),
                        Boolean.TRUE, 2, Duration.ofMillis(10), 2.0d, Duration.ofMillis(50)),
                AmqpAppProperties.ReconnectProperties.defaults()
        );
        RetryTemplate producerRetryTemplate =
                new AmqpResilienceConfiguration().amqpProducerRetryTemplate(retryProps);
        AmqpMessageProducer retryingProducer =
                new AmqpMessageProducer(amqpClient, retryProps, producerRetryTemplate);

        AmqpMessagePayload payload = new AmqpMessagePayload(
                "evt-retry-1",
                "ACC-RETRY",
                AmqpMessagePayload.DEFAULT_PRIORITY,
                AmqpMessagePayload.DEFAULT_SCHEMA_VERSION,
                "evt-retry-1",
                Map.of("action", "retry-check"),
                Instant.now()
        );

        AtomicInteger timeoutAttempts = new AtomicInteger();
        when(amqpClient.to(anyString())).thenReturn(sendSpec);
        when(sendSpec.body(any())).thenReturn(convertAndSendSpec);
        when(convertAndSendSpec.messageId(anyString())).thenReturn(convertAndSendSpec);
        when(convertAndSendSpec.durable(anyBoolean())).thenReturn(convertAndSendSpec);
        when(convertAndSendSpec.priority(anyInt())).thenReturn(convertAndSendSpec);
        when(convertAndSendSpec.header(anyString(), any())).thenReturn(convertAndSendSpec);
        when(convertAndSendSpec.send()).thenAnswer(inv -> {
            if (timeoutAttempts.incrementAndGet() == 1) {
                return new CompletableFuture<Boolean>(); // 首次逾時
            }
            return CompletableFuture.completedFuture(true);
        });

        retryingProducer.send("/queues/default.queue", payload);
        assertThat(timeoutAttempts.get()).isEqualTo(2);

        AtomicInteger rejectedAttempts = new AtomicInteger();
        when(convertAndSendSpec.send()).thenAnswer(inv -> {
            rejectedAttempts.incrementAndGet();
            return CompletableFuture.failedFuture(
                    new AmqpClientNackReceivedException("The message was not accepted, but REJECTED", null));
        });

        assertThatThrownBy(() -> retryingProducer.send("/queues/default.queue", payload))
                .isInstanceOf(MessagePublishException.class)
                .hasMessageContaining("REJECTED");
        assertThat(rejectedAttempts.get()).isEqualTo(1);
    }

    /**
     * Feature: 透過 MessagePublisherPort 發布 AMQP 1.0 訊息
     *   Scenario: Broker 超過設定時間未回覆 Settlement 時拋出逾時例外
     *     Given sendTimeout 設定為 200ms 且 Broker 的 CompletableFuture 永不完成
     *     When 呼叫 publish 與 publishAsync 發送訊息
     *     Then 同步呼叫應拋出 MessagePublishException（含 Timed out 訊息）
     *     And 非同步呼叫亦應以 MessagePublishException 失敗完成
     */
    @Test
    void publishThrowsMessagePublishExceptionWhenSettlementTimesOut() {
        stubFluentChain(new CompletableFuture<>());

        assertThatThrownBy(() -> adapter.publish(
                new PublishMessageCommand("TARGET-TIMEOUT", "timeout sync")))
                .isInstanceOf(MessagePublishException.class)
                .hasMessageContaining("Timed out");

        assertThatThrownBy(() -> adapter.publishAsync(
                new PublishMessageCommand("TARGET-TIMEOUT", "timeout async")).join())
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(MessagePublishException.class);
    }

    /**
     * Feature: 發布訊息命令輸入驗證
     *   Scenario: 傳入 null 命令、缺少 targetId、缺少 payload 或缺少目標位址時立即拒絕
     *     Given 預設目標位址未配置或命令欄位不完整
     *     When 呼叫 publish
     *     Then 應拋出 InvalidMessageCommandException 而不嘗試連線至 Broker
     */
    @Test
    void publishThrowsInvalidMessageCommandExceptionForInvalidInput() {
        assertThatThrownBy(() -> adapter.publish(null))
                .isInstanceOf(InvalidMessageCommandException.class);

        assertThatThrownBy(() -> adapter.publish(new PublishMessageCommand("  ", "valid body")))
                .isInstanceOf(InvalidMessageCommandException.class)
                .hasMessageContaining("targetId");

        assertThatThrownBy(() -> adapter.publish(new PublishMessageCommand("TARGET-1", (Object) null)))
                .isInstanceOf(InvalidMessageCommandException.class);

        AmqpAppProperties blankDestinationProps = AmqpAppProperties.ofDestination("  ");
        MessagePublisherAdapter adapterWithoutDefault = new MessagePublisherAdapter(
                new AmqpMessageProducer(amqpClient, blankDestinationProps),
                new PublishMessageAssembler(),
                new MessageDtoAssembler(),
                blankDestinationProps
        );

        assertThatThrownBy(() -> adapterWithoutDefault.publish(
                new PublishMessageCommand("TARGET-1", "valid body")))
                .isInstanceOf(InvalidMessageCommandException.class)
                .hasMessageContaining("AMQP destination");
    }

    private void stubFluentChain(CompletableFuture<Boolean> sendResult) {
        when(amqpClient.to(anyString())).thenReturn(sendSpec);
        when(sendSpec.body(any())).thenReturn(convertAndSendSpec);
        when(convertAndSendSpec.messageId(anyString())).thenReturn(convertAndSendSpec);
        when(convertAndSendSpec.durable(anyBoolean())).thenReturn(convertAndSendSpec);
        when(convertAndSendSpec.priority(anyInt())).thenReturn(convertAndSendSpec);
        when(convertAndSendSpec.header(anyString(), any())).thenReturn(convertAndSendSpec);
        when(convertAndSendSpec.send()).thenReturn(sendResult);
    }

    private record SampleOrderEvent(
            String eventId,
            String targetId,
            EventPriority priority,
            int amount
    ) implements BaseEvent {
    }
}
