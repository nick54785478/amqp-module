package com.example.amqp.application.service;

import com.example.amqp.application.assembler.AccountDtoAssembler;
import com.example.amqp.application.assembler.TransferDtoAssembler;
import com.example.amqp.application.contract.command.CompleteTransferCommand;
import com.example.amqp.application.contract.command.CompleteTransferCompensationCommand;
import com.example.amqp.application.contract.command.CreateAccountCommand;
import com.example.amqp.application.contract.command.CreditAccountCommand;
import com.example.amqp.application.contract.command.DebitAccountCommand;
import com.example.amqp.application.contract.command.DepositAccountCommand;
import com.example.amqp.application.contract.command.FailTransferBeforeDebitCommand;
import com.example.amqp.application.contract.command.FreezeAccountCommand;
import com.example.amqp.application.contract.command.MarkTransferDebitedCommand;
import com.example.amqp.application.contract.command.RefundAccountCommand;
import com.example.amqp.application.contract.command.RequestTransferCommand;
import com.example.amqp.application.contract.command.StartTransferCompensationCommand;
import com.example.amqp.application.contract.dto.AccountGottenResult;
import com.example.amqp.application.contract.dto.EventLogSearchedView;
import com.example.amqp.application.contract.dto.TransferGottenResult;
import com.example.amqp.application.contract.query.GetAccountQuery;
import com.example.amqp.application.contract.query.GetTransferQuery;
import com.example.amqp.application.contract.query.ListEventLogsQuery;
import com.example.amqp.application.port.out.AccountRepositoryPort;
import com.example.amqp.application.port.out.EventLogRepositoryPort;
import com.example.amqp.application.port.out.TransferRepositoryPort;
import com.example.amqp.domain.account.aggregate.root.Account;
import com.example.amqp.domain.account.event.AccountCreatedEvent;
import com.example.amqp.domain.account.event.AccountCreditFailedEvent;
import com.example.amqp.domain.account.event.AccountCreditedEvent;
import com.example.amqp.domain.account.event.AccountDebitFailedEvent;
import com.example.amqp.domain.account.event.AccountDebitedEvent;
import com.example.amqp.domain.account.event.AccountRefundedEvent;
import com.example.amqp.domain.account.exception.AccountNotFoundException;
import com.example.amqp.domain.account.exception.InvalidAccountException;
import com.example.amqp.domain.shared.event.DomainEvent;
import com.example.amqp.domain.transfer.aggregate.root.Transfer;
import com.example.amqp.domain.transfer.aggregate.vo.TransferId;
import com.example.amqp.domain.transfer.event.TransferCompensationStartedEvent;
import com.example.amqp.domain.transfer.event.TransferCompletedEvent;
import com.example.amqp.domain.transfer.event.TransferDebitedEvent;
import com.example.amqp.domain.transfer.event.TransferFailedEvent;
import com.example.amqp.domain.transfer.event.TransferRequestedEvent;
import com.example.amqp.domain.transfer.exception.InvalidTransferException;
import com.example.amqp.domain.transfer.exception.InvalidTransferStateException;
import com.example.amqp.domain.transfer.exception.TransferNotFoundException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 精簡轉帳 SAGA（Transfer + Account）UseCase 單元測試。
 */
class TransferSagaUseCaseTest {

    private InMemoryAccountRepo accountRepo;
    private InMemoryTransferRepo transferRepo;

    private AccountCommandService accountCommandService;
    private AccountQueryService accountQueryService;
    private TransferCommandService transferCommandService;
    private TransferQueryService transferQueryService;

    @BeforeEach
    void setUp() {
        accountRepo = new InMemoryAccountRepo();
        transferRepo = new InMemoryTransferRepo();
        accountCommandService = new AccountCommandService(accountRepo, new AccountDtoAssembler());
        accountQueryService = new AccountQueryService(accountRepo, new AccountDtoAssembler());
        transferCommandService = new TransferCommandService(transferRepo, new TransferDtoAssembler());
        transferQueryService = new TransferQueryService(transferRepo, new TransferDtoAssembler());
    }

    /**
     * Feature: 精簡轉帳 SAGA 正向流程（Account + Transfer）
     *   Scenario: 轉出帳戶餘額充足且轉入帳戶啟用中，完成扣款與入帳
     *     Given USER-A 初始餘額 7,000 再儲值 3,000（共 10,000），USER-B 初始餘額 1,000
     *     When 發起 USER-A 轉帳 3,000 至 USER-B 並依序執行扣款與入帳步驟
     *     Then USER-A 餘額應變為 7,000、USER-B 應變為 4,000，Transfer 狀態應為 COMPLETED
     *     And 應依序產生 TransferRequested -> TransferDebited -> TransferCompleted 領域事件
     */
    @Test
    void happyPathTransferCompletesAcrossAccountAndTransferUseCases() {
        accountCommandService.create(new CreateAccountCommand("USER-A", "Alice", 7000L));
        accountCommandService.deposit(new DepositAccountCommand("USER-A", 3000L));
        accountCommandService.create(new CreateAccountCommand("USER-B", "Bob", 1000L));
        assertThat(accountRepo.events).hasSize(2).allSatisfy(e -> assertThat(e).isInstanceOf(AccountCreatedEvent.class));

        TransferGottenResult requested = transferCommandService.request(
                new RequestTransferCommand("USER-A", "USER-B", 3000L));
        assertThat(requested.status()).isEqualTo("PENDING");

        AccountGottenResult debitedAcc = accountCommandService.debit(
                new DebitAccountCommand(requested.transferId(), requested.sagaId(), "USER-A", 3000L));
        assertThat(debitedAcc.balance()).isEqualTo(7000L);
        AccountDebitedEvent debitedEvt = (AccountDebitedEvent) accountRepo.events.get(accountRepo.events.size() - 1);

        TransferGottenResult debitedTransfer = transferCommandService.markSourceDebited(
                new MarkTransferDebitedCommand(requested.transferId(), debitedEvt.transactionId()));
        assertThat(debitedTransfer.status()).isEqualTo("DEBITED");

        AccountGottenResult creditedAcc = accountCommandService.credit(
                new CreditAccountCommand(requested.transferId(), requested.sagaId(), "USER-B", 3000L));
        assertThat(creditedAcc.balance()).isEqualTo(4000L);
        AccountCreditedEvent creditedEvt = (AccountCreditedEvent) accountRepo.events.get(accountRepo.events.size() - 1);

        TransferGottenResult completed = transferCommandService.completeTransfer(
                new CompleteTransferCommand(requested.transferId(), creditedEvt.transactionId()));
        assertThat(completed.status()).isEqualTo("COMPLETED");
        assertThat(transferQueryService.get(new GetTransferQuery(requested.transferId())).status()).isEqualTo("COMPLETED");
        assertThat(accountQueryService.get(new GetAccountQuery("USER-A")).balance()).isEqualTo(7000L);
        assertThat(accountQueryService.get(new GetAccountQuery("USER-B")).balance()).isEqualTo(4000L);

        assertThat(transferRepo.events).hasExactlyElementsOfTypes(
                TransferRequestedEvent.class,
                TransferDebitedEvent.class,
                TransferCompletedEvent.class
        );
    }

    /**
     * Feature: 轉入帳戶凍結觸發 SAGA 補償退款
     *   Scenario: USER-A 已扣款但 USER-B 凍結導致入帳失敗，系統補償退還 USER-A 原扣款金額
     *     Given USER-A 餘額 10,000，USER-B 餘額 1,000 且已透過 freeze 凍結
     *     When USER-A 扣款 2,000 後嘗試入帳 USER-B 失敗，進而觸發 startCompensation -> refund -> completeCompensation
     *     Then Account 應依序發布 AccountCreditFailedEvent 與 AccountRefundedEvent，USER-A 餘額應完整退回 10,000
     *     And Transfer 最終狀態應為 FAILED 並發布 TransferCompensationStartedEvent 與 TransferFailedEvent
     */
    @Test
    void frozenTargetAccountTriggersCompensationAndRefundsSourceAccount() {
        accountCommandService.create(new CreateAccountCommand("USER-A", "Alice", 10_000L));
        accountCommandService.create(new CreateAccountCommand("USER-B", "Bob", 1000L));
        accountCommandService.freeze(new FreezeAccountCommand("USER-B"));

        TransferGottenResult requested = transferCommandService.request(
                new RequestTransferCommand("USER-A", "USER-B", 2000L));
        accountCommandService.debit(new DebitAccountCommand(requested.transferId(), requested.sagaId(), "USER-A", 2000L));
        AccountDebitedEvent debitedEvt = (AccountDebitedEvent) accountRepo.events.get(accountRepo.events.size() - 1);
        transferCommandService.markSourceDebited(new MarkTransferDebitedCommand(requested.transferId(), debitedEvt.transactionId()));
        assertThat(accountQueryService.get(new GetAccountQuery("USER-A")).balance()).isEqualTo(8000L);

        accountCommandService.credit(new CreditAccountCommand(requested.transferId(), requested.sagaId(), "USER-B", 2000L));
        AccountCreditFailedEvent creditFailed = (AccountCreditFailedEvent) accountRepo.events.get(accountRepo.events.size() - 1);

        TransferGottenResult compensating = transferCommandService.startCompensation(
                new StartTransferCompensationCommand(requested.transferId(), creditFailed.reason()));
        assertThat(compensating.status()).isEqualTo("COMPENSATING");

        AccountGottenResult refunded = accountCommandService.refund(
                new RefundAccountCommand(requested.transferId(), requested.sagaId(), "USER-A"));
        assertThat(refunded.balance()).isEqualTo(10_000L);
        assertThat(accountRepo.events).last().isInstanceOf(AccountRefundedEvent.class);

        TransferGottenResult failed = transferCommandService.completeCompensation(
                new CompleteTransferCompensationCommand(requested.transferId()));
        assertThat(failed.status()).isEqualTo("FAILED");

        assertThat(transferRepo.events).hasExactlyElementsOfTypes(
                TransferRequestedEvent.class,
                TransferDebitedEvent.class,
                TransferCompensationStartedEvent.class,
                TransferFailedEvent.class
        );
    }

    /**
     * Feature: 轉出帳戶餘額不足快速失敗與重複事件冪等保護
     *   Scenario: 餘額不足時直接失敗不扣款，且重複扣款／重複退款呼叫應冪等忽略
     *     Given USER-A 餘額僅 1,000
     *     When 嘗試轉帳 5,000 給 USER-B
     *     Then Account 應發布 AccountDebitFailedEvent，Transfer 直接成為 FAILED
     *     When 合法轉帳 400 重複收到 debit 請求
     *     Then USER-A 僅扣款一次，餘額為 600
     */
    @Test
    void insufficientBalanceFailsFastAndDuplicateDebitIsIdempotent() {
        accountCommandService.create(new CreateAccountCommand("USER-A", "Alice", 1000L));
        accountCommandService.create(new CreateAccountCommand("USER-B", "Bob", 500L));

        TransferGottenResult tooMuch = transferCommandService.request(
                new RequestTransferCommand("USER-A", "USER-B", 5000L));
        accountCommandService.debit(new DebitAccountCommand(tooMuch.transferId(), tooMuch.sagaId(), "USER-A", 5000L));
        AccountDebitFailedEvent failEvt = (AccountDebitFailedEvent) accountRepo.events.get(accountRepo.events.size() - 1);

        TransferGottenResult failed = transferCommandService.failBeforeDebit(
                new FailTransferBeforeDebitCommand(tooMuch.transferId(), failEvt.reason()));
        assertThat(failed.status()).isEqualTo("FAILED");
        assertThat(accountQueryService.get(new GetAccountQuery("USER-A")).balance()).isEqualTo(1000L);

        TransferGottenResult valid = transferCommandService.request(
                new RequestTransferCommand("USER-A", "USER-B", 400L));
        accountCommandService.debit(new DebitAccountCommand(valid.transferId(), valid.sagaId(), "USER-A", 400L));
        AccountGottenResult afterDuplicate = accountCommandService.debit(
                new DebitAccountCommand(valid.transferId(), valid.sagaId(), "USER-A", 400L));
        assertThat(afterDuplicate.balance()).isEqualTo(600L);
    }

    /**
     * Feature: 領域不變量與非法狀態轉換異常驗證
     *   Scenario: 重複開戶、同帳戶自轉、非法金額、跳級完成與查無紀錄時拋出對應領域例外
     *     Given 已建立 USER-A 與一筆 PENDING 轉帳
     *     When 觸發各項非法請求或狀態轉換
     *     Then 應分別拋出 InvalidAccountException、AccountNotFoundException、InvalidTransferException、InvalidTransferStateException 與 TransferNotFoundException
     */
    @Test
    void rejectsDomainInvariantViolationsAndInvalidStateTransitions() {
        accountCommandService.create(new CreateAccountCommand("USER-A", "Alice", 1000L));
        TransferGottenResult pending = transferCommandService.request(
                new RequestTransferCommand("USER-A", "USER-B", 100L));

        assertThatThrownBy(() -> accountCommandService.create(new CreateAccountCommand("USER-A", "Dup", 100L)))
                .isInstanceOf(InvalidAccountException.class);
        assertThatThrownBy(() -> accountQueryService.get(new GetAccountQuery("missing-user")))
                .isInstanceOf(AccountNotFoundException.class);
        assertThatThrownBy(() -> transferCommandService.request(new RequestTransferCommand("USER-A", "USER-A", 100L)))
                .isInstanceOf(InvalidTransferException.class);
        assertThatThrownBy(() -> transferCommandService.request(new RequestTransferCommand("USER-A", "USER-B", 0L)))
                .isInstanceOf(InvalidTransferException.class);
        assertThatThrownBy(() -> transferCommandService.completeTransfer(new CompleteTransferCommand(pending.transferId(), "TX-SKIP")))
                .isInstanceOf(InvalidTransferStateException.class);
        assertThatThrownBy(() -> transferQueryService.get(new GetTransferQuery("missing-transfer")))
                .isInstanceOf(TransferNotFoundException.class);
    }

    /**
     * Feature: 查詢領域事件歷程表用例（ListEventLogsUseCase）
     *   Scenario: 依 correlationId 篩選或查詢全系統事件歷程
     *     Given 歷程儲存庫內含兩筆不同 correlationId 的事件紀錄
     *     When 呼叫 list(ListEventLogsQuery.all()) 與 list(new ListEventLogsQuery("CORR-1"))
     *     Then 查全部應回傳 2 筆、依 CORR-1 篩選應僅回傳 1 筆且事件名稱正確
     */
    @Test
    void listsAllEventLogsOrFiltersByCorrelationId() {
        Instant now = Instant.now();
        List<EventLogSearchedView> fixture = List.of(
                new EventLogSearchedView(1L, "E-1", "CORR-1", "T-1", "TransferRequestedEvent",
                        "/exchanges/transfer.topic/transfer.requested", 4, "{}", now, now),
                new EventLogSearchedView(2L, "E-2", "CORR-2", "T-2", "TransferFailedEvent",
                        "/exchanges/transfer.topic/transfer.failed", 4, "{}", now, now)
        );
        EventLogQueryService eventLogQueryService = new EventLogQueryService(new EventLogRepositoryPort() {
            @Override
            public List<EventLogSearchedView> findAll() {
                return fixture;
            }

            @Override
            public List<EventLogSearchedView> findByCorrelationId(String correlationId) {
                return fixture.stream().filter(v -> v.correlationId().equals(correlationId)).toList();
            }
        });

        assertThat(eventLogQueryService.list(ListEventLogsQuery.all())).hasSize(2);
        assertThat(eventLogQueryService.list(new ListEventLogsQuery("  "))).hasSize(2);
        assertThat(eventLogQueryService.list(new ListEventLogsQuery("CORR-1")))
                .singleElement()
                .extracting(EventLogSearchedView::eventName)
                .isEqualTo("TransferRequestedEvent");
    }

    private static final class InMemoryAccountRepo implements AccountRepositoryPort {
        private final Map<String, Account> store = new HashMap<>();
        private final List<DomainEvent> events = new ArrayList<>();

        @Override
        public Account save(Account account) {
            events.addAll(account.pullDomainEvents());
            store.put(account.customerId(), account);
            return account;
        }

        @Override
        public Optional<Account> findByCustomerId(String customerId) {
            return Optional.ofNullable(store.get(customerId));
        }
    }

    private static final class InMemoryTransferRepo implements TransferRepositoryPort {
        private final Map<String, Transfer> store = new HashMap<>();
        private final List<DomainEvent> events = new ArrayList<>();

        @Override
        public Transfer save(Transfer transfer) {
            events.addAll(transfer.pullDomainEvents());
            store.put(transfer.id().value(), transfer);
            return transfer;
        }

        @Override
        public Optional<Transfer> findById(TransferId transferId) {
            return Optional.ofNullable(store.get(transferId.value()));
        }
    }
}
