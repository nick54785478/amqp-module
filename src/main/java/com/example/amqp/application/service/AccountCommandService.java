package com.example.amqp.application.service;

import com.example.amqp.application.assembler.AccountDtoAssembler;
import com.example.amqp.application.contract.command.CreateAccountCommand;
import com.example.amqp.application.contract.command.CreditAccountCommand;
import com.example.amqp.application.contract.command.DebitAccountCommand;
import com.example.amqp.application.contract.command.DepositAccountCommand;
import com.example.amqp.application.contract.command.FreezeAccountCommand;
import com.example.amqp.application.contract.command.RefundAccountCommand;
import com.example.amqp.application.contract.dto.AccountGottenResult;
import com.example.amqp.application.port.in.ManageAccountUseCase;
import com.example.amqp.application.port.out.AccountRepositoryPort;
import com.example.amqp.domain.account.aggregate.root.Account;
import com.example.amqp.domain.account.exception.AccountNotFoundException;
import com.example.amqp.domain.account.exception.InvalidAccountException;
import org.springframework.transaction.annotation.Transactional;

/**
 * 使用者帳戶命令應用服務（Application Layer / CQRS CommandService）。
 *
 * <p>實作 {@link ManageAccountUseCase}，負責協調 {@link Account} 聚合根的寫入交易邊界、
 * 委派業務規則執行，並透過 {@link AccountRepositoryPort} 完成持久化與交易提交後（{@code AFTER_COMMIT}）
 * 之 AMQP 1.0 領域事件發布。</p>
 */
@Transactional
public class AccountCommandService implements ManageAccountUseCase {

    private final AccountRepositoryPort accountRepositoryPort;
    private final AccountDtoAssembler assembler;

    /**
     * 建立使用者帳戶命令應用服務。
     *
     * @param accountRepositoryPort 帳戶持久化與領域事件發布出站埠
     * @param assembler             帳戶領域模型至應用層 DTO 組裝器
     */
    public AccountCommandService(
            AccountRepositoryPort accountRepositoryPort,
            AccountDtoAssembler assembler) {
        this.accountRepositoryPort = accountRepositoryPort;
        this.assembler = assembler;
    }

    /**
     * 建立新使用者帳戶（檢查 {@code customerId} 唯一性並發布 {@code AccountCreatedEvent}）。
     *
     * @param command 開戶命令
     * @return 建立完成後之帳戶結果 DTO
     * @throws InvalidAccountException 當命令為 {@code null}、參數不合法或客戶帳戶已存在時拋出
     */
    @Override
    public AccountGottenResult create(CreateAccountCommand command) {
        if (command == null) {
            throw new InvalidAccountException("CreateAccountCommand must not be null");
        }
        String customerId = requireCustomerId(command.customerId());
        if (accountRepositoryPort.findByCustomerId(customerId).isPresent()) {
            throw new InvalidAccountException("Account already exists for customerId: " + customerId);
        }
        Account account = Account.open(customerId, command.ownerName(), command.initialBalance());
        return assembler.toGottenResult(accountRepositoryPort.save(account));
    }

    /**
     * 執行帳戶儲值（僅限啟用中帳戶）。
     *
     * @param command 儲值命令
     * @return 更新餘額後之帳戶結果 DTO
     * @throws InvalidAccountException  當命令為 {@code null}、帳戶非啟用或儲值金額不合法時拋出
     * @throws AccountNotFoundException 當查無目標客戶帳戶時拋出
     */
    @Override
    public AccountGottenResult deposit(DepositAccountCommand command) {
        if (command == null) {
            throw new InvalidAccountException("DepositAccountCommand must not be null");
        }
        Account account = loadByCustomerId(command.customerId());
        account.deposit(command.amount());
        return assembler.toGottenResult(accountRepositoryPort.save(account));
    }

    /**
     * 凍結指定客戶帳戶（凍結後將拒絕扣款、入帳與儲值）。
     *
     * @param command 凍結帳戶命令
     * @return 狀態更新為 {@code FROZEN} 後之帳戶結果 DTO
     * @throws InvalidAccountException  當命令或客戶識別碼無效時拋出
     * @throws AccountNotFoundException 當查無目標客戶帳戶時拋出
     */
    @Override
    public AccountGottenResult freeze(FreezeAccountCommand command) {
        if (command == null) {
            throw new InvalidAccountException("FreezeAccountCommand must not be null");
        }
        Account account = loadByCustomerId(command.customerId());
        account.freeze();
        return assembler.toGottenResult(accountRepositoryPort.save(account));
    }

    /**
     * 執行 SAGA 步驟 1 之轉出帳戶扣款（成功發布 {@code AccountDebitedEvent}，餘額不足或凍結則發布 {@code AccountDebitFailedEvent}）。
     *
     * @param command 帳戶扣款命令
     * @return 扣款處理後之帳戶結果 DTO
     * @throws InvalidAccountException  當命令或欄位格式無效時拋出
     * @throws AccountNotFoundException 當查無轉出客戶帳戶時拋出
     */
    @Override
    public AccountGottenResult debit(DebitAccountCommand command) {
        if (command == null) {
            throw new InvalidAccountException("DebitAccountCommand must not be null");
        }
        Account account = loadByCustomerId(command.customerId());
        account.debit(command.transferId(), command.sagaId(), command.amount());
        return assembler.toGottenResult(accountRepositoryPort.save(account));
    }

    /**
     * 執行 SAGA 步驟 2 之轉入帳戶入帳（成功發布 {@code AccountCreditedEvent}，帳戶凍結則發布高優先級 {@code AccountCreditFailedEvent}）。
     *
     * @param command 帳戶入帳命令
     * @return 入帳處理後之帳戶結果 DTO
     * @throws InvalidAccountException  當命令或欄位格式無效時拋出
     * @throws AccountNotFoundException 當查無轉入客戶帳戶時拋出
     */
    @Override
    public AccountGottenResult credit(CreditAccountCommand command) {
        if (command == null) {
            throw new InvalidAccountException("CreditAccountCommand must not be null");
        }
        Account account = loadByCustomerId(command.customerId());
        account.credit(command.transferId(), command.sagaId(), command.amount());
        return assembler.toGottenResult(accountRepositoryPort.save(account));
    }

    /**
     * 執行 SAGA 補償退款，將指定轉帳之原扣款金額歸還至轉出帳戶（成功發布高優先級 {@code AccountRefundedEvent}）。
     *
     * @param command 帳戶退款命令
     * @return 退款處理後之帳戶結果 DTO
     * @throws InvalidAccountException  當命令或欄位格式無效時拋出
     * @throws AccountNotFoundException 當查無原轉出客戶帳戶時拋出
     */
    @Override
    public AccountGottenResult refund(RefundAccountCommand command) {
        if (command == null) {
            throw new InvalidAccountException("RefundAccountCommand must not be null");
        }
        Account account = loadByCustomerId(command.customerId());
        account.refund(command.transferId(), command.sagaId());
        return assembler.toGottenResult(accountRepositoryPort.save(account));
    }

    /**
     * 依客戶識別碼載入既有帳戶聚合根，不存在時拋出 {@link AccountNotFoundException}。
     *
     * @param rawCustomerId 原始客戶識別碼
     * @return 對應之 {@link Account} 聚合根
     */
    private Account loadByCustomerId(String rawCustomerId) {
        String customerId = requireCustomerId(rawCustomerId);
        return accountRepositoryPort.findByCustomerId(customerId)
                .orElseThrow(() -> new AccountNotFoundException(customerId));
    }

    /**
     * 驗證並正規化客戶識別碼。
     *
     * @param customerId 原始客戶識別碼
     * @return 去除前後空白後之客戶識別碼
     * @throws InvalidAccountException 當客戶識別碼為 {@code null} 或空白時拋出
     */
    private String requireCustomerId(String customerId) {
        if (customerId == null || customerId.isBlank()) {
            throw new InvalidAccountException("customerId must not be null or blank");
        }
        return customerId.trim();
    }
}
