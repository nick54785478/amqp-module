package com.example.amqp.config.config;

import com.example.amqp.application.assembler.AccountDtoAssembler;
import com.example.amqp.application.assembler.TransferDtoAssembler;
import com.example.amqp.application.port.in.AdvanceTransferSagaUseCase;
import com.example.amqp.application.port.in.ManageAccountUseCase;
import com.example.amqp.application.port.out.AccountRepositoryPort;
import com.example.amqp.application.port.out.TransferRepositoryPort;
import com.example.amqp.application.service.AccountCommandService;
import com.example.amqp.application.service.AccountQueryService;
import com.example.amqp.application.service.TransferCommandService;
import com.example.amqp.application.service.TransferQueryService;
import com.example.amqp.config.properties.AmqpAppProperties;
import com.example.amqp.presentation.assembler.AccountResourceAssembler;
import com.example.amqp.presentation.assembler.SagaEventResourceAssembler;
import com.example.amqp.presentation.assembler.TransferResourceAssembler;
import com.example.amqp.presentation.listener.account.AccountSagaAmqpListener;
import com.example.amqp.presentation.listener.account.AccountSagaEventHandler;
import com.example.amqp.presentation.listener.shared.InboundEventDispatcher;
import com.example.amqp.presentation.listener.transfer.TransferSagaReplyAmqpListener;
import com.example.amqp.presentation.listener.transfer.TransferSagaReplyEventHandler;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;

/**
 * 精簡轉帳 SAGA（Transfer + Account）組裝配置（Configuration Layer - The Dirtiest Layer）。
 *
 * <p>集中註冊兩個範例聚合根的組裝器、CQRS 應用服務與各自邊界隔離的 SAGA 入站策略
 * （{@link AccountSagaEventHandler} 與 {@link TransferSagaReplyEventHandler}）；
 * 兩個監聽器各自持有專屬的 Scoped {@link InboundEventDispatcher} 實例，互不汙染且不建立全域單例分派器。</p>
 */
@Configuration
public class SagaConfiguration {

    // === Account Beans ===

    @Bean
    public AccountDtoAssembler accountDtoAssembler() {
        return new AccountDtoAssembler();
    }

    @Bean
    public AccountResourceAssembler accountResourceAssembler() {
        return new AccountResourceAssembler();
    }

    @Bean
    public AccountCommandService accountCommandService(
            AccountRepositoryPort accountRepositoryPort,
            AccountDtoAssembler accountDtoAssembler) {
        return new AccountCommandService(accountRepositoryPort, accountDtoAssembler);
    }

    @Bean
    public AccountQueryService accountQueryService(
            AccountRepositoryPort accountRepositoryPort,
            AccountDtoAssembler accountDtoAssembler) {
        return new AccountQueryService(accountRepositoryPort, accountDtoAssembler);
    }

    // === Transfer Beans ===

    @Bean
    public TransferDtoAssembler transferDtoAssembler() {
        return new TransferDtoAssembler();
    }

    @Bean
    public TransferResourceAssembler transferResourceAssembler() {
        return new TransferResourceAssembler();
    }

    @Bean
    public TransferCommandService transferCommandService(
            TransferRepositoryPort transferRepositoryPort,
            TransferDtoAssembler transferDtoAssembler) {
        return new TransferCommandService(transferRepositoryPort, transferDtoAssembler);
    }

    @Bean
    public TransferQueryService transferQueryService(
            TransferRepositoryPort transferRepositoryPort,
            TransferDtoAssembler transferDtoAssembler) {
        return new TransferQueryService(transferRepositoryPort, transferDtoAssembler);
    }

    // === Scoped SAGA Inbound Event Strategies ===

    @Bean
    public SagaEventResourceAssembler sagaEventResourceAssembler() {
        return new SagaEventResourceAssembler();
    }

    // --- Account SAGA 專屬策略（僅注入 AccountSagaAmqpListener） ---

    @Bean
    public AccountSagaEventHandler transferRequestedAccountDebitHandler(
            ManageAccountUseCase useCase,
            SagaEventResourceAssembler assembler) {
        return AccountSagaEventHandler.of(
                "TransferRequestedEvent",
                resource -> useCase.debit(assembler.toDebitAccountCommand(resource)));
    }

    @Bean
    public AccountSagaEventHandler transferDebitedAccountCreditHandler(
            ManageAccountUseCase useCase,
            SagaEventResourceAssembler assembler) {
        return AccountSagaEventHandler.of(
                "TransferDebitedEvent",
                resource -> useCase.credit(assembler.toCreditAccountCommand(resource)));
    }

    @Bean
    public AccountSagaEventHandler transferCompensationAccountRefundHandler(
            ManageAccountUseCase useCase,
            SagaEventResourceAssembler assembler) {
        return AccountSagaEventHandler.of(
                "TransferCompensationStartedEvent",
                resource -> useCase.refund(assembler.toRefundAccountCommand(resource)));
    }

    // --- Transfer SAGA 回覆專屬策略（僅注入 TransferSagaReplyAmqpListener） ---

    @Bean
    public TransferSagaReplyEventHandler accountDebitedTransferHandler(
            AdvanceTransferSagaUseCase useCase,
            SagaEventResourceAssembler assembler) {
        return TransferSagaReplyEventHandler.of(
                "AccountDebitedEvent",
                resource -> useCase.markSourceDebited(assembler.toMarkTransferDebitedCommand(resource)));
    }

    @Bean
    public TransferSagaReplyEventHandler accountDebitFailedTransferHandler(
            AdvanceTransferSagaUseCase useCase,
            SagaEventResourceAssembler assembler) {
        return TransferSagaReplyEventHandler.of(
                "AccountDebitFailedEvent",
                resource -> useCase.failBeforeDebit(assembler.toFailBeforeDebitCommand(resource)));
    }

    @Bean
    public TransferSagaReplyEventHandler accountCreditedTransferHandler(
            AdvanceTransferSagaUseCase useCase,
            SagaEventResourceAssembler assembler) {
        return TransferSagaReplyEventHandler.of(
                "AccountCreditedEvent",
                resource -> useCase.completeTransfer(assembler.toCompleteTransferCommand(resource)));
    }

    @Bean
    public TransferSagaReplyEventHandler accountCreditFailedTransferHandler(
            AdvanceTransferSagaUseCase useCase,
            SagaEventResourceAssembler assembler) {
        return TransferSagaReplyEventHandler.of(
                "AccountCreditFailedEvent",
                resource -> useCase.startCompensation(assembler.toStartCompensationCommand(resource)));
    }

    @Bean
    public TransferSagaReplyEventHandler accountRefundedTransferHandler(
            AdvanceTransferSagaUseCase useCase,
            SagaEventResourceAssembler assembler) {
        return TransferSagaReplyEventHandler.of(
                "AccountRefundedEvent",
                resource -> useCase.completeCompensation(assembler.toCompleteCompensationCommand(resource)));
    }

    // === AMQP 1.0 Scoped SAGA Listeners ===

    @Bean
    public AccountSagaAmqpListener accountSagaAmqpListener(
            List<AccountSagaEventHandler> handlers,
            AmqpAppProperties properties) {
        return new AccountSagaAmqpListener(
                new InboundEventDispatcher(properties.listeners().accountSaga(), handlers));
    }

    @Bean
    public TransferSagaReplyAmqpListener transferSagaReplyAmqpListener(
            List<TransferSagaReplyEventHandler> handlers,
            AmqpAppProperties properties) {
        return new TransferSagaReplyAmqpListener(
                new InboundEventDispatcher(properties.listeners().transferSagaReply(), handlers));
    }
}
