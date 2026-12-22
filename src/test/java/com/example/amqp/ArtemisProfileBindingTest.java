package com.example.amqp;

import com.example.amqp.config.properties.AmqpAppProperties;
import com.example.amqp.domain.account.event.AccountDebitedEvent;
import com.example.amqp.domain.transfer.event.TransferCompensationStartedEvent;
import com.example.amqp.domain.transfer.event.TransferRequestedEvent;
import com.example.amqp.presentation.listener.account.AccountSagaAmqpListener;
import com.example.amqp.presentation.listener.transfer.TransferSagaReplyAmqpListener;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 驗證切換至 {@code artemis} Profile（Apache ActiveMQ Artemis）時，不改任何 Java 程式碼即可完整載入位址與路由設定。
 */
@SpringBootTest(properties = "spring.amqp.listener.auto-startup=false")
@ActiveProfiles("artemis")
class ArtemisProfileBindingTest {

    @Autowired
    private AmqpAppProperties amqpAppProperties;

    @Autowired
    private AccountSagaAmqpListener accountSagaAmqpListener;

    @Autowired
    private TransferSagaReplyAmqpListener transferSagaReplyAmqpListener;

    /**
     * Feature: 透過 Spring Profile 切換底層 AMQP 1.0 Broker（RabbitMQ -> ActiveMQ Artemis）
     *   Scenario: 啟用 artemis Profile 後自動綁定無 /queues/ 前綴之佇列、FQQN 訂閱位址與 Multicast Address 路由表
     *     Given 啟用 Profile "artemis" 並關閉監聽器自動連線
     *     When Spring 應用程式上下文完成初始化
     *     Then destination 應為 "demo.message.queue"
     *     And 兩個 SAGA 監聽器分派器應分別綁定 "transfer.topic::account.saga.queue" 與 "account.topic::transfer.saga.reply.queue"
     *     And 領域事件路由應對應至 "transfer.topic" 與 "account.topic"，且共通優先級 9 設定仍完整保留
     */
    @Test
    void artemisProfileBindsBrokerSpecificAddressesAndMulticastRoutes() {
        assertThat(amqpAppProperties.destination()).isEqualTo("demo.message.queue");
        assertThat(amqpAppProperties.listeners().accountSaga()).isEqualTo("transfer.topic::account.saga.queue");
        assertThat(amqpAppProperties.listeners().transferSagaReply()).isEqualTo("account.topic::transfer.saga.reply.queue");
        assertThat(accountSagaAmqpListener.dispatcher().queue()).isEqualTo("transfer.topic::account.saga.queue");
        assertThat(transferSagaReplyAmqpListener.dispatcher().queue()).isEqualTo("account.topic::transfer.saga.reply.queue");

        assertThat(amqpAppProperties.domainEvents().routes()).hasSize(11);
        assertThat(amqpAppProperties.domainEvents().resolveRoute(TransferRequestedEvent.class))
                .contains("transfer.topic");
        assertThat(amqpAppProperties.domainEvents().resolveRoute(AccountDebitedEvent.class))
                .contains("account.topic");
        assertThat(amqpAppProperties.domainEvents().resolvePriority(TransferCompensationStartedEvent.class, 4))
                .isEqualTo(9);
    }
}
