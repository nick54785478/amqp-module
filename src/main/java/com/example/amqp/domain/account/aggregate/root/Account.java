package com.example.amqp.domain.account.aggregate.root;

import com.example.amqp.domain.account.aggregate.entity.AccountTransaction;
import com.example.amqp.domain.account.aggregate.vo.AccountId;
import com.example.amqp.domain.account.aggregate.vo.AccountStatus;
import com.example.amqp.domain.account.aggregate.vo.AccountTransactionStatus;
import com.example.amqp.domain.account.event.AccountCreatedEvent;
import com.example.amqp.domain.account.event.AccountCreditFailedEvent;
import com.example.amqp.domain.account.event.AccountCreditedEvent;
import com.example.amqp.domain.account.event.AccountDebitFailedEvent;
import com.example.amqp.domain.account.event.AccountDebitedEvent;
import com.example.amqp.domain.account.event.AccountRefundedEvent;
import com.example.amqp.domain.account.exception.InvalidAccountException;
import com.example.amqp.domain.shared.event.DomainEvent;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * 使用者帳戶聚合根（Aggregate Root，純 Java、零框架、零 Lombok）。
 *
 * <p>以 {@code customerId} 為業務主體管理帳戶可用餘額、啟用／凍結狀態與逐筆轉帳明細
 * {@link AccountTransaction}；參與轉帳 SAGA 之三項核心動作：</p>
 * <ul>
 *   <li>轉出扣款（{@link #debit}）：成功發 {@link AccountDebitedEvent}，凍結或餘額不足發 {@link AccountDebitFailedEvent}。</li>
 *   <li>轉入入帳（{@link #credit}）：成功發 {@link AccountCreditedEvent}，帳戶凍結發 {@link AccountCreditFailedEvent}。</li>
 *   <li>補償退款（{@link #refund}）：退還原扣款金額並發 {@link AccountRefundedEvent}。</li>
 * </ul>
 */
public final class Account {

    private final AccountId id;
    private final String customerId;
    private final String ownerName;
    private long balance;
    private AccountStatus status;
    private final List<AccountTransaction> transactions;
    private final Instant createdAt;
    private Instant updatedAt;
    private Long version;
    private final List<DomainEvent> domainEvents = new ArrayList<>();

    /**
     * 內部建構子：驗證使用者帳戶核心不變量並初始化所有狀態欄位（僅供靜態工廠方法開戶或還原使用）。
     *
     * @param id           帳戶識別碼（不可為 {@code null}）
     * @param customerId   客戶識別碼（不可為空白）
     * @param ownerName    帳戶持有人姓名（不可為空白）
     * @param balance      可用餘額（不可小於 0）
     * @param status       帳戶狀態（不可為 {@code null}）
     * @param transactions 歷史轉帳明細清單（若為 {@code null} 則初始化為空清單）
     * @param createdAt    建立時間（UTC，若為 {@code null} 則帶入當下時間）
     * @param updatedAt    最後更新時間（UTC，若為 {@code null} 則沿用 {@code createdAt}）
     * @param version      樂觀鎖版本號（新建尚未落表時為 {@code null}）
     * @throws InvalidAccountException 當任一領域不變量檢核失敗時拋出
     */
    private Account(
            AccountId id,
            String customerId,
            String ownerName,
            long balance,
            AccountStatus status,
            List<AccountTransaction> transactions,
            Instant createdAt,
            Instant updatedAt,
            Long version) {
        if (id == null) {
            throw new InvalidAccountException("AccountId must not be null");
        }
        if (customerId == null || customerId.isBlank()) {
            throw new InvalidAccountException("customerId must not be null or blank");
        }
        if (ownerName == null || ownerName.isBlank()) {
            throw new InvalidAccountException("ownerName must not be null or blank");
        }
        if (balance < 0) {
            throw new InvalidAccountException("balance must not be negative");
        }
        if (status == null) {
            throw new InvalidAccountException("AccountStatus must not be null");
        }
        this.id = id;
        this.customerId = customerId.trim();
        this.ownerName = ownerName.trim();
        this.balance = balance;
        this.status = status;
        this.transactions = (transactions == null) ? new ArrayList<>() : new ArrayList<>(transactions);
        this.createdAt = (createdAt == null) ? Instant.now() : createdAt;
        this.updatedAt = (updatedAt == null) ? this.createdAt : updatedAt;
        this.version = version;
    }

    /**
     * 建立新的使用者帳戶（預設狀態為 {@link AccountStatus#ACTIVE}）並註冊 {@link AccountCreatedEvent}。
     *
     * @param customerId     客戶唯一識別碼（不可為空白）
     * @param ownerName      帳戶持有人姓名（不可為空白）
     * @param initialBalance 開戶初始餘額（不可小於 0）
     * @return 新建立之 {@link Account} 聚合根
     * @throws InvalidAccountException 當輸入參數違反領域不變量時拋出
     */
    public static Account open(String customerId, String ownerName, long initialBalance) {
        AccountId accountId = AccountId.generate();
        Instant now = Instant.now();
        Account account = new Account(
                accountId,
                customerId,
                ownerName,
                initialBalance,
                AccountStatus.ACTIVE,
                List.of(),
                now,
                now,
                null
        );
        account.domainEvents.add(new AccountCreatedEvent(
                UUID.randomUUID().toString(),
                account.id.value(),
                account.customerId,
                account.ownerName,
                account.balance,
                now
        ));
        return account;
    }

    /**
     * 從持久化資料還原既有使用者帳戶聚合根（不觸發新領域事件）。
     *
     * @param id           帳戶識別碼
     * @param customerId   客戶識別碼
     * @param ownerName    帳戶持有人姓名
     * @param balance      目前可用餘額
     * @param status       帳戶狀態
     * @param transactions 歷史轉帳明細清單
     * @param createdAt    建立時間（UTC）
     * @param updatedAt    最後更新時間（UTC）
     * @param version      樂觀鎖版本號（可為 {@code null}）
     * @return 還原後之 {@link Account} 聚合根
     * @throws InvalidAccountException 當任一領域不變量檢核失敗時拋出
     */
    public static Account reconstitute(
            AccountId id,
            String customerId,
            String ownerName,
            long balance,
            AccountStatus status,
            List<AccountTransaction> transactions,
            Instant createdAt,
            Instant updatedAt,
            Long version) {
        return new Account(id, customerId, ownerName, balance, status, transactions, createdAt, updatedAt, version);
    }

    /**
     * 帳戶儲值（僅限 {@link AccountStatus#ACTIVE} 狀態帳戶且金額必須大於 0）。
     *
     * @param amount 儲值金額（必須大於 0）
     * @throws InvalidAccountException 當帳戶非啟用狀態或儲值金額小於等於 0 時拋出
     * @throws ArithmeticException     當餘額累加發生長整數溢位時拋出
     */
    public void deposit(long amount) {
        if (this.status != AccountStatus.ACTIVE) {
            throw new InvalidAccountException("Cannot deposit into non-active account: " + this.customerId);
        }
        if (amount <= 0) {
            throw new InvalidAccountException("deposit amount must be greater than 0");
        }
        this.balance = Math.addExact(this.balance, amount);
        this.updatedAt = Instant.now();
    }

    /**
     * 凍結帳戶（將狀態轉為 {@link AccountStatus#FROZEN}，凍結後禁止扣款、入帳與儲值，但仍允許補償退款）。
     */
    public void freeze() {
        this.status = AccountStatus.FROZEN;
        this.updatedAt = Instant.now();
    }

    /**
     * 恢復啟用帳戶（將狀態轉為 {@link AccountStatus#ACTIVE}）。
     */
    public void activate() {
        this.status = AccountStatus.ACTIVE;
        this.updatedAt = Instant.now();
    }

    /**
     * SAGA 步驟 1：對轉出帳戶執行餘額扣款（具備以 {@code transferId} 為鍵的冪等保護）。
     *
     * <p>若帳戶非啟用狀態或可用餘額不足，不拋出例外而是註冊 {@link AccountDebitFailedEvent}；
     * 扣款成功則建立 {@link AccountTransaction} 並註冊 {@link AccountDebitedEvent}。</p>
     *
     * @param transferId 轉帳唯一識別碼
     * @param sagaId     SAGA 追蹤識別碼
     * @param amount     扣款金額（必須大於 0）
     * @throws InvalidAccountException 當 {@code transferId}/{@code sagaId} 為空白或 {@code amount <= 0} 時拋出
     */
    public void debit(String transferId, String sagaId, long amount) {
        validateSagaIds(transferId, sagaId);
        if (amount <= 0) {
            throw new InvalidAccountException("debit amount must be greater than 0");
        }
        if (findTransactionByTransferId(transferId).isPresent()) {
            return; // 冪等保護：同筆轉帳不重複扣款
        }

        Instant now = Instant.now();
        if (this.status != AccountStatus.ACTIVE) {
            String reason = "Source account is not active: " + this.customerId + " (status=" + this.status + ")";
            this.domainEvents.add(new AccountDebitFailedEvent(
                    UUID.randomUUID().toString(),
                    this.id.value(),
                    this.customerId,
                    transferId,
                    sagaId,
                    amount,
                    reason,
                    now
            ));
            return;
        }
        if (this.balance < amount) {
            String reason = "Insufficient balance for customerId=" + this.customerId
                    + " (requested=" + amount + ", available=" + this.balance + ")";
            this.domainEvents.add(new AccountDebitFailedEvent(
                    UUID.randomUUID().toString(),
                    this.id.value(),
                    this.customerId,
                    transferId,
                    sagaId,
                    amount,
                    reason,
                    now
            ));
            return;
        }

        this.balance -= amount;
        AccountTransaction transaction = AccountTransaction.createDebit(transferId, amount);
        this.transactions.add(transaction);
        this.updatedAt = now;

        this.domainEvents.add(new AccountDebitedEvent(
                UUID.randomUUID().toString(),
                this.id.value(),
                this.customerId,
                transferId,
                sagaId,
                transaction.transactionId(),
                amount,
                this.balance,
                now
        ));
    }

    /**
     * SAGA 步驟 2：對轉入帳戶執行餘額入帳（具備以 {@code transferId} 為鍵的冪等保護）。
     *
     * <p>若帳戶處於 {@link AccountStatus#FROZEN} 狀態，則拒絕入帳並註冊
     * {@link AccountCreditFailedEvent}，驅動 Transfer SAGA 啟動對轉出帳戶的高優先級補償退款；
     * 入帳成功則建立 {@link AccountTransaction} 並註冊 {@link AccountCreditedEvent}。</p>
     *
     * @param transferId 轉帳唯一識別碼
     * @param sagaId     SAGA 追蹤識別碼
     * @param amount     入帳金額（必須大於 0）
     * @throws InvalidAccountException 當 {@code transferId}/{@code sagaId} 為空白或 {@code amount <= 0} 時拋出
     */
    public void credit(String transferId, String sagaId, long amount) {
        validateSagaIds(transferId, sagaId);
        if (amount <= 0) {
            throw new InvalidAccountException("credit amount must be greater than 0");
        }
        if (findTransactionByTransferId(transferId).isPresent()) {
            return; // 冪等保護：同筆轉帳不重複入帳
        }

        Instant now = Instant.now();
        if (this.status != AccountStatus.ACTIVE) {
            String reason = "Target account is frozen or inactive: " + this.customerId
                    + " (status=" + this.status + ")";
            this.domainEvents.add(new AccountCreditFailedEvent(
                    UUID.randomUUID().toString(),
                    this.id.value(),
                    this.customerId,
                    transferId,
                    sagaId,
                    amount,
                    reason,
                    now
            ));
            return;
        }

        this.balance = Math.addExact(this.balance, amount);
        AccountTransaction transaction = AccountTransaction.createCredit(transferId, amount);
        this.transactions.add(transaction);
        this.updatedAt = now;

        this.domainEvents.add(new AccountCreditedEvent(
                UUID.randomUUID().toString(),
                this.id.value(),
                this.customerId,
                transferId,
                sagaId,
                transaction.transactionId(),
                amount,
                this.balance,
                now
        ));
    }

    /**
     * SAGA 補償步驟：將指定轉帳之原扣款金額退還至轉出帳戶並註冊 {@link AccountRefundedEvent}。
     *
     * <p>僅對狀態為 {@link AccountTransactionStatus#DEBITED} 的紀錄執行退款；
     * 若查無該筆轉帳紀錄或已完成退款，則採冪等忽略而不重複入帳。</p>
     *
     * @param transferId 需補償退款之轉帳唯一識別碼
     * @param sagaId     SAGA 追蹤識別碼
     * @throws InvalidAccountException 當 {@code transferId} 或 {@code sagaId} 為空白時拋出
     */
    public void refund(String transferId, String sagaId) {
        validateSagaIds(transferId, sagaId);

        Optional<AccountTransaction> existingOpt = findTransactionByTransferId(transferId);
        if (existingOpt.isEmpty()) {
            return;
        }
        AccountTransaction transaction = existingOpt.get();
        if (transaction.status() != AccountTransactionStatus.DEBITED) {
            return; // 僅退還 DEBITED 狀態紀錄，已退款或入帳紀錄冪等忽略
        }

        transaction.markRefunded();
        this.balance = Math.addExact(this.balance, transaction.amount());
        Instant now = Instant.now();
        this.updatedAt = now;

        this.domainEvents.add(new AccountRefundedEvent(
                UUID.randomUUID().toString(),
                this.id.value(),
                this.customerId,
                transferId,
                sagaId,
                transaction.transactionId(),
                transaction.amount(),
                this.balance,
                now
        ));
    }

    /**
     * 取出並清空目前聚合根累積的待發布領域事件清單。
     *
     * @return 不可變之待發布 {@link DomainEvent} 快照清單
     */
    public List<DomainEvent> pullDomainEvents() {
        List<DomainEvent> snapshot = List.copyOf(this.domainEvents);
        this.domainEvents.clear();
        return snapshot;
    }

    /**
     * 依轉帳識別碼於目前帳戶明細清單中查找對應交易紀錄（用於 SAGA 扣款、入帳與退款之冪等檢核）。
     *
     * @param transferId 轉帳唯一識別碼
     * @return 符合之 {@link AccountTransaction}；若尚無紀錄則為空
     */
    private Optional<AccountTransaction> findTransactionByTransferId(String transferId) {
        String normalized = transferId.trim();
        return this.transactions.stream()
                .filter(tx -> tx.transferId().equals(normalized))
                .findFirst();
    }

    /**
     * 驗證 SAGA 參與動作所需的 {@code transferId} 與 {@code sagaId} 皆不可為空白。
     *
     * @param transferId 轉帳唯一識別碼
     * @param sagaId     SAGA 追蹤識別碼
     * @throws InvalidAccountException 當任一識別碼為 {@code null} 或空白字串時拋出
     */
    private void validateSagaIds(String transferId, String sagaId) {
        if (transferId == null || transferId.isBlank()) {
            throw new InvalidAccountException("transferId must not be null or blank");
        }
        if (sagaId == null || sagaId.isBlank()) {
            throw new InvalidAccountException("sagaId must not be null or blank");
        }
    }

    /**
     * 取得帳戶唯一識別碼。
     *
     * @return {@link AccountId}
     */
    public AccountId id() {
        return id;
    }

    /**
     * 取得客戶業務識別碼。
     *
     * @return 客戶識別碼
     */
    public String customerId() {
        return customerId;
    }

    /**
     * 取得帳戶持有人姓名。
     *
     * @return 帳戶持有人姓名
     */
    public String ownerName() {
        return ownerName;
    }

    /**
     * 取得目前帳戶可用餘額。
     *
     * @return 可用餘額（非負整數）
     */
    public long balance() {
        return balance;
    }

    /**
     * 取得帳戶目前狀態（啟用或凍結）。
     *
     * @return {@link AccountStatus}
     */
    public AccountStatus status() {
        return status;
    }

    /**
     * 取得帳戶關聯之轉帳明細不可變檢視清單。
     *
     * @return 不可變 {@link AccountTransaction} 清單
     */
    public List<AccountTransaction> transactions() {
        return List.copyOf(transactions);
    }

    /**
     * 取得帳戶建立時間（UTC）。
     *
     * @return 建立時間
     */
    public Instant createdAt() {
        return createdAt;
    }

    /**
     * 取得帳戶最後更新時間（UTC）。
     *
     * @return 最後更新時間
     */
    public Instant updatedAt() {
        return updatedAt;
    }

    /**
     * 取得持久化樂觀鎖版本號（新建尚未落表時為 {@code null}）。
     *
     * @return 樂觀鎖版本號
     */
    public Long version() {
        return version;
    }
}
