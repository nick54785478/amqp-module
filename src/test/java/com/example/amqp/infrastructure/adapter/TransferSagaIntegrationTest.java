package com.example.amqp.infrastructure.adapter;

import com.example.amqp.application.contract.command.CreateAccountCommand;
import com.example.amqp.application.contract.command.FreezeAccountCommand;
import com.example.amqp.application.contract.command.RequestTransferCommand;
import com.example.amqp.application.contract.dto.EventLogSearchedView;
import com.example.amqp.application.contract.dto.TransferGottenResult;
import com.example.amqp.application.contract.event.EventPriority;
import com.example.amqp.application.contract.query.ListEventLogsQuery;
import com.example.amqp.application.port.in.ListEventLogsUseCase;
import com.example.amqp.application.port.in.ManageAccountUseCase;
import com.example.amqp.application.port.in.RequestTransferUseCase;
import com.example.amqp.application.port.out.TransferRepositoryPort;
import com.example.amqp.domain.account.aggregate.vo.AccountTransactionStatus;
import com.example.amqp.domain.transfer.aggregate.root.Transfer;
import com.example.amqp.domain.transfer.aggregate.vo.TransferStatus;
import com.example.amqp.infrastructure.messaging.contract.constant.AmqpMessageHeaders;
import com.example.amqp.infrastructure.messaging.contract.payload.AmqpOutboundMessage;
import com.example.amqp.infrastructure.messaging.producer.AmqpMessageProducer;
import com.example.amqp.infrastructure.persistence.account.entity.AccountEntity;
import com.example.amqp.infrastructure.persistence.account.repository.AccountJpaRepository;
import com.example.amqp.infrastructure.persistence.eventlog.repository.EventLogJpaRepository;
import com.example.amqp.infrastructure.persistence.transfer.entity.TransferEntity;
import com.example.amqp.infrastructure.persistence.transfer.repository.TransferJpaRepository;
import com.example.amqp.presentation.listener.account.AccountSagaAmqpListener;
import com.example.amqp.presentation.listener.transfer.TransferSagaReplyAmqpListener;
import com.example.amqp.presentation.resource.in.ReceiveInboundEventResource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.verifyNoInteractions;

/**
 * 精簡轉帳 SAGA（Transfer + Account）真實 H2 持久化 + AMQP 1.0 端到端整合測試。
 */
@SpringBootTest
@ActiveProfiles("test")
class TransferSagaIntegrationTest {

    @Autowired
    private ManageAccountUseCase manageAccountUseCase;

    @Autowired
    private RequestTransferUseCase requestTransferUseCase;

    @Autowired
    private ListEventLogsUseCase listEventLogsUseCase;

    @Autowired
    private TransferRepositoryPort transferRepositoryPort;

    @Autowired
    private AccountJpaRepository accountJpaRepository;

    @Autowired
    private TransferJpaRepository transferJpaRepository;

    @Autowired
    private EventLogJpaRepository eventLogJpaRepository;

    @Autowired
    private AccountSagaAmqpListener accountSagaListener;

    @Autowired
    private TransferSagaReplyAmqpListener transferSagaReplyListener;

    @Autowired
    private TransactionTemplate transactionTemplate;

    @Autowired
    private JsonMapper jsonMapper;

    @Autowired
    @Qualifier("eventLogTaskExecutor")
    private ThreadPoolTaskExecutor eventLogTaskExecutor;

    @MockitoBean
    private AmqpMessageProducer amqpMessageProducer;

    private final Queue<AmqpOutboundMessage> brokerQueue = new ArrayDeque<>();
    private final List<AmqpOutboundMessage> auditLog = new ArrayList<>();

    @BeforeEach
    void setUp() throws Exception {
        awaitEventLogsFlushed();
        eventLogJpaRepository.deleteAll();
        transferJpaRepository.deleteAll();
        accountJpaRepository.deleteAll();
        brokerQueue.clear();
        auditLog.clear();

        doAnswer(invocation -> {
            AmqpOutboundMessage msg = invocation.getArgument(0);
            brokerQueue.add(msg);
            auditLog.add(msg);
            return null;
        }).when(amqpMessageProducer).send(any(AmqpOutboundMessage.class));
    }

    /**
     * Feature: 精簡轉帳 SAGA 正向端到端整合驗證（H2 + Jackson 3 + Listeners）
     *   Scenario: USER-A 餘額充足且 USER-B 啟用中，AMQP 1.0 自動驅動扣款與入帳完成轉帳
     *     Given 建立 USER-A（餘額 10,000）與 USER-B（餘額 1,000）落地至 H2 accounts
     *     When 發起 USER-A 轉帳 3,000 至 USER-B 並依 RabbitMQ Topic 路由表投遞所有事件
     *     Then Transfer 應於 H2 更新為 COMPLETED、USER-A 餘額 7,000（DEBITED）、USER-B 餘額 4,000（CREDITED）
     *     And 應依序發出完整的 7 筆領域事件
     */
    @Test
    void happyPathTransferSagaCompletesInH2() throws Exception {
        manageAccountUseCase.create(new CreateAccountCommand("USER-A", "Alice", 10_000L));
        manageAccountUseCase.create(new CreateAccountCommand("USER-B", "Bob", 1000L));

        TransferGottenResult requested = requestTransferUseCase.request(
                new RequestTransferCommand("USER-A", "USER-B", 3000L));

        drainBrokerAndRouteToListeners();
        awaitEventLogsFlushed();

        TransferEntity transfer = transferJpaRepository.findById(requested.transferId()).orElseThrow();
        assertThat(transfer.getStatus()).isEqualTo(TransferStatus.COMPLETED);
        assertThat(transfer.getDebitTransactionId()).isNotBlank();
        assertThat(transfer.getCreditTransactionId()).isNotBlank();
        assertThat(transfer.getVersion()).isGreaterThanOrEqualTo(2L);

        AccountEntity source = accountJpaRepository.findByCustomerId("USER-A").orElseThrow();
        assertThat(source.getBalance()).isEqualTo(7000L);
        assertThat(source.getTransactions()).singleElement()
                .extracting("status")
                .isEqualTo(AccountTransactionStatus.DEBITED);

        AccountEntity target = accountJpaRepository.findByCustomerId("USER-B").orElseThrow();
        assertThat(target.getBalance()).isEqualTo(4000L);
        assertThat(target.getTransactions()).singleElement()
                .extracting("status")
                .isEqualTo(AccountTransactionStatus.CREDITED);

        assertThat(auditLog)
                .extracting(AmqpOutboundMessage::destination)
                .containsExactly(
                        "/exchanges/account.topic/account.created",
                        "/exchanges/account.topic/account.created",
                        "/exchanges/transfer.topic/transfer.requested",
                        "/exchanges/account.topic/account.debited",
                        "/exchanges/transfer.topic/transfer.debited",
                        "/exchanges/account.topic/account.credited",
                        "/exchanges/transfer.topic/transfer.completed"
                );

        // 驗證 event_logs 表已依序記錄本筆關聯流程的 5 筆事件（全表含 2 筆 AccountCreatedEvent 共 7 筆）
        assertThat(listEventLogsUseCase.list(ListEventLogsQuery.all())).hasSize(7);
        List<EventLogSearchedView> timeline = listEventLogsUseCase.list(new ListEventLogsQuery(requested.sagaId()));
        assertThat(timeline)
                .extracting(EventLogSearchedView::eventName)
                .containsExactly(
                        "TransferRequestedEvent",
                        "AccountDebitedEvent",
                        "TransferDebitedEvent",
                        "AccountCreditedEvent",
                        "TransferCompletedEvent"
                );
        assertThat(timeline).allSatisfy(evt -> {
            assertThat(evt.correlationId()).isEqualTo(requested.sagaId());
            assertThat(evt.payload()).contains(requested.transferId());
        });
    }

    /**
     * Feature: 轉入帳戶凍結觸發高優先級補償退款端到端整合驗證
     *   Scenario: USER-B 已凍結導致入帳失敗，系統以優先級 9 補償退款將 USER-A 餘額完整歸還
     *     Given 建立 USER-A（餘額 10,000）與已凍結的 USER-B（餘額 1,000）
     *     When 發起 USER-A 轉帳 2,000 至 USER-B 並模擬 RabbitMQ 路由所有事件
     *     Then USER-A 餘額應先扣款再自動退回 10,000（交易狀態轉為 REFUNDED），USER-B 維持 1,000
     *     And Transfer 最終狀態應為 FAILED，且 AccountCreditFailed、TransferCompensationStarted、AccountRefunded 優先級皆為 9
     */
    @Test
    void frozenTargetAccountCompensatesAndRefundsSourceInH2() throws Exception {
        manageAccountUseCase.create(new CreateAccountCommand("USER-A", "Alice", 10_000L));
        manageAccountUseCase.create(new CreateAccountCommand("USER-B", "Bob", 1000L));
        manageAccountUseCase.freeze(new FreezeAccountCommand("USER-B"));

        TransferGottenResult requested = requestTransferUseCase.request(
                new RequestTransferCommand("USER-A", "USER-B", 2000L));

        drainBrokerAndRouteToListeners();
        awaitEventLogsFlushed();

        TransferEntity transfer = transferJpaRepository.findById(requested.transferId()).orElseThrow();
        assertThat(transfer.getStatus()).isEqualTo(TransferStatus.FAILED);
        assertThat(transfer.getFailureReason()).contains("frozen");

        AccountEntity source = accountJpaRepository.findByCustomerId("USER-A").orElseThrow();
        assertThat(source.getBalance()).isEqualTo(10_000L);
        assertThat(source.getTransactions()).singleElement()
                .extracting("status")
                .isEqualTo(AccountTransactionStatus.REFUNDED);

        AccountEntity target = accountJpaRepository.findByCustomerId("USER-B").orElseThrow();
        assertThat(target.getBalance()).isEqualTo(1000L);
        assertThat(target.getTransactions()).isEmpty();

        assertThat(auditLog)
                .extracting(AmqpOutboundMessage::destination)
                .containsExactly(
                        "/exchanges/account.topic/account.created",
                        "/exchanges/account.topic/account.created",
                        "/exchanges/transfer.topic/transfer.requested",
                        "/exchanges/account.topic/account.debited",
                        "/exchanges/transfer.topic/transfer.debited",
                        "/exchanges/account.topic/account.credit.failed",
                        "/exchanges/transfer.topic/transfer.compensation.started",
                        "/exchanges/account.topic/account.refunded",
                        "/exchanges/transfer.topic/transfer.failed"
                );

        // 驗證異常與補償鏈路均自動套用高優先級 9
        assertThat(auditLog.get(5).body().priority()).isEqualTo(EventPriority.HIGH.value());
        assertThat(auditLog.get(6).body().priority()).isEqualTo(EventPriority.HIGH.value());
        assertThat(auditLog.get(7).body().priority()).isEqualTo(EventPriority.HIGH.value());

        // 驗證 event_logs 完整記錄正向 + 補償退款共 7 筆事件與各自優先級
        List<EventLogSearchedView> timeline = listEventLogsUseCase.list(new ListEventLogsQuery(requested.sagaId()));
        assertThat(timeline)
                .extracting(EventLogSearchedView::eventName)
                .containsExactly(
                        "TransferRequestedEvent",
                        "AccountDebitedEvent",
                        "TransferDebitedEvent",
                        "AccountCreditFailedEvent",
                        "TransferCompensationStartedEvent",
                        "AccountRefundedEvent",
                        "TransferFailedEvent"
                );
        assertThat(timeline)
                .extracting(EventLogSearchedView::priority)
                .containsExactly(4, 4, 4, 9, 9, 9, 4);
    }

    /**
     * Feature: 轉出帳戶餘額不足快速失敗端到端整合驗證
     *   Scenario: 轉出帳戶餘額不足時直接關閉為 FAILED，不產生任何扣款或補償流程
     *     Given USER-A 餘額 1,000、USER-B 餘額 500
     *     When 發起轉帳 5,000 並模擬 RabbitMQ 路由所有事件
     *     Then Transfer 應直接成為 FAILED，雙方餘額與交易紀錄皆不受影響
     */
    @Test
    void insufficientBalanceFailsFastWithoutCompensationInH2() {
        manageAccountUseCase.create(new CreateAccountCommand("USER-A", "Alice", 1000L));
        manageAccountUseCase.create(new CreateAccountCommand("USER-B", "Bob", 500L));

        TransferGottenResult requested = requestTransferUseCase.request(
                new RequestTransferCommand("USER-A", "USER-B", 5000L));

        drainBrokerAndRouteToListeners();

        TransferEntity transfer = transferJpaRepository.findById(requested.transferId()).orElseThrow();
        assertThat(transfer.getStatus()).isEqualTo(TransferStatus.FAILED);
        assertThat(transfer.getFailureReason()).contains("Insufficient balance");

        assertThat(accountJpaRepository.findByCustomerId("USER-A").orElseThrow().getBalance()).isEqualTo(1000L);
        assertThat(accountJpaRepository.findByCustomerId("USER-B").orElseThrow().getBalance()).isEqualTo(500L);
    }

    /**
     * Feature: 資料庫交易回滾時防止幽靈領域事件發布
     *   Scenario: 在交易內儲存轉帳並標記 RollbackOnly 時，不應透過 AMQP 發布任何事件
     *     Given 開啟一個會被標記為 rollbackOnly 的資料庫交易
     *     When 在交易內透過 TransferRepositoryPort.save 儲存新轉帳
     *     Then 交易回滾後 H2 transfers 資料表應為空且 AmqpMessageProducer 完全不被呼叫
     */
    @Test
    void doesNotPublishDomainEventsWhenDatabaseTransactionRollsBack() throws Exception {
        transactionTemplate.executeWithoutResult(status -> {
            Transfer transfer = Transfer.request("USER-A", "USER-B", 1200L);
            transferRepositoryPort.save(transfer);
            status.setRollbackOnly();
        });

        awaitEventLogsFlushed();

        assertThat(transferJpaRepository.count()).isZero();
        assertThat(eventLogJpaRepository.count()).isZero();
        verifyNoInteractions(amqpMessageProducer);
    }

    /**
     * 透過單執行緒 FIFO 執行緒池的屏障任務等待所有已提交的非同步事件歷程寫入完成。
     */
    private void awaitEventLogsFlushed() throws Exception {
        eventLogTaskExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS);
    }

    private void drainBrokerAndRouteToListeners() {
        while (!brokerQueue.isEmpty()) {
            AmqpOutboundMessage outbound = brokerQueue.poll();
            String json = jsonMapper.writeValueAsString(outbound.body());
            ReceiveInboundEventResource resource = jsonMapper.readValue(json, ReceiveInboundEventResource.class);
            String eventName = String.valueOf(outbound.headers().get(AmqpMessageHeaders.EVENT_NAME));
            String destination = outbound.destination();

            if ("/exchanges/transfer.topic/transfer.requested".equals(destination)
                    || "/exchanges/transfer.topic/transfer.debited".equals(destination)
                    || "/exchanges/transfer.topic/transfer.compensation.started".equals(destination)) {
                accountSagaListener.onMessage(resource, eventName);
            } else if (destination.startsWith("/exchanges/account.topic/")
                    && !"/exchanges/account.topic/account.created".equals(destination)) {
                transferSagaReplyListener.onMessage(resource, eventName);
            }
        }
    }
}
