package com.example.amqp.application.service;

import com.example.amqp.application.assembler.AccountDtoAssembler;
import com.example.amqp.application.contract.dto.AccountGottenResult;
import com.example.amqp.application.contract.query.GetAccountQuery;
import com.example.amqp.application.port.in.GetAccountUseCase;
import com.example.amqp.application.port.out.AccountRepositoryPort;
import com.example.amqp.domain.account.aggregate.root.Account;
import com.example.amqp.domain.account.exception.AccountNotFoundException;
import com.example.amqp.domain.account.exception.InvalidAccountException;
import org.springframework.transaction.annotation.Transactional;

/**
 * 使用者帳戶查詢應用服務（Application Layer / CQRS QueryService）。
 *
 * <p>實作 {@link GetAccountUseCase}，以唯讀交易（{@code readOnly = true}）查詢 {@link Account} 聚合根，
 * 並透過 {@link AccountDtoAssembler} 轉換為對外應用層查詢結果 {@link AccountGottenResult}。</p>
 */
@Transactional(readOnly = true)
public class AccountQueryService implements GetAccountUseCase {

    private final AccountRepositoryPort accountRepositoryPort;
    private final AccountDtoAssembler assembler;

    /**
     * 建立使用者帳戶查詢應用服務。
     *
     * @param accountRepositoryPort 帳戶持久化查詢出站埠
     * @param assembler             帳戶領域模型至應用層 DTO 組裝器
     */
    public AccountQueryService(
            AccountRepositoryPort accountRepositoryPort,
            AccountDtoAssembler assembler) {
        this.accountRepositoryPort = accountRepositoryPort;
        this.assembler = assembler;
    }

    /**
     * 依客戶識別碼查詢單一帳戶目前餘額與狀態。
     *
     * @param query 帳戶查詢物件（須提供非空白之 {@code customerId}）
     * @return 帳戶查詢結果 DTO
     * @throws InvalidAccountException  當查詢物件或 {@code customerId} 為空白時拋出
     * @throws AccountNotFoundException 當查無對應客戶帳戶時拋出
     */
    @Override
    public AccountGottenResult get(GetAccountQuery query) {
        if (query == null || query.customerId() == null || query.customerId().isBlank()) {
            throw new InvalidAccountException("GetAccountQuery.customerId must not be blank");
        }
        String customerId = query.customerId().trim();
        Account account = accountRepositoryPort.findByCustomerId(customerId)
                .orElseThrow(() -> new AccountNotFoundException(customerId));
        return assembler.toGottenResult(account);
    }
}
