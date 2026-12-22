package com.example.amqp.infrastructure.persistence.account.entity;

import com.example.amqp.domain.account.aggregate.entity.AccountTransaction;
import com.example.amqp.domain.account.aggregate.root.Account;
import com.example.amqp.domain.account.aggregate.vo.AccountId;
import com.example.amqp.domain.account.aggregate.vo.AccountStatus;
import jakarta.persistence.CascadeType;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.FetchType;
import jakarta.persistence.Id;
import jakarta.persistence.JoinColumn;
import jakarta.persistence.OneToMany;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import lombok.Getter;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * 使用者帳戶持久化實體（充血模型：{@code N + Entity}）。
 *
 * <p>對應 H2 資料表 {@code accounts}，移除外部 {@code @Setter} 以保護持久化狀態一致性，
 * 內聚 {@link #fromDomain(Account)} 與 {@link #toDomain()} 轉換行為，並透過 {@link Version}
 * 樂觀鎖防範併發扣款或退款覆寫餘額。</p>
 */
@Entity
@Table(name = "accounts")
@Getter
public class AccountEntity {

    /**
     * 帳戶唯一識別碼主鍵（UUID，對應領域模型 {@code AccountId}）。
     */
    @Id
    @Column(name = "id", nullable = false, length = 64)
    private String id;

    /**
     * 客戶業務識別碼（全表唯一，作為對外查詢與 SAGA 扣款／入帳之業務鍵）。
     */
    @Column(name = "customer_id", nullable = false, unique = true, length = 64)
    private String customerId;

    /**
     * 帳戶持有人姓名。
     */
    @Column(name = "owner_name", nullable = false, length = 128)
    private String ownerName;

    /**
     * 帳戶目前可用餘額（非負整數）。
     */
    @Column(name = "balance", nullable = false)
    private long balance;

    /**
     * 帳戶生命週期狀態（{@code ACTIVE} 啟用中／{@code FROZEN} 已凍結）。
     */
    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 32)
    private AccountStatus status;

    /**
     * 隸屬本帳戶之逐筆轉帳交易明細清單（透過外鍵 {@code account_id} 串聯，採串聯寫入與即時載入）。
     */
    @OneToMany(cascade = CascadeType.ALL, orphanRemoval = true, fetch = FetchType.EAGER)
    @JoinColumn(name = "account_id", nullable = false)
    private List<AccountTransactionEntity> transactions = new ArrayList<>();

    /**
     * 帳戶建立時間（UTC）。
     */
    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    /**
     * 帳戶最後異動時間（UTC）。
     */
    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    /**
     * JPA 樂觀鎖版本號（防止併發扣款、入帳或退款時發生餘額遺失更新）。
     */
    @Version
    @Column(name = "version")
    private Long version;

    /**
     * 供 JPA / Hibernate 反序列化使用之受保護無參建構子。
     */
    protected AccountEntity() {
    }

    /**
     * 內部全參數建構子（僅供 {@link #fromDomain(Account)} 建立持久化實體時呼叫）。
     *
     * @param id           帳戶唯一識別碼主鍵
     * @param customerId   客戶業務識別碼
     * @param ownerName    帳戶持有人姓名
     * @param balance      目前可用餘額
     * @param status       帳戶狀態
     * @param transactions 關聯轉帳交易明細實體清單
     * @param createdAt    建立時間（UTC）
     * @param updatedAt    最後更新時間（UTC）
     * @param version      樂觀鎖版本號（新建時為 {@code null}）
     */
    private AccountEntity(
            String id,
            String customerId,
            String ownerName,
            long balance,
            AccountStatus status,
            List<AccountTransactionEntity> transactions,
            Instant createdAt,
            Instant updatedAt,
            Long version) {
        this.id = id;
        this.customerId = customerId;
        this.ownerName = ownerName;
        this.balance = balance;
        this.status = status;
        this.transactions = new ArrayList<>(transactions);
        this.createdAt = createdAt;
        this.updatedAt = updatedAt;
        this.version = version;
    }

    /**
     * 自使用者帳戶聚合根 {@link Account} 建立持久化實體。
     *
     * @param account 使用者帳戶聚合根
     * @return 對應之持久化實體
     */
    public static AccountEntity fromDomain(Account account) {
        List<AccountTransactionEntity> txEntities = account.transactions().stream()
                .map(AccountTransactionEntity::fromDomain)
                .toList();
        return new AccountEntity(
                account.id().value(),
                account.customerId(),
                account.ownerName(),
                account.balance(),
                account.status(),
                txEntities,
                account.createdAt(),
                account.updatedAt(),
                account.version()
        );
    }

    /**
     * 還原為純 Java 使用者帳戶聚合根 {@link Account}。
     *
     * @return 還原後之聚合根
     */
    public Account toDomain() {
        List<AccountTransaction> domainTransactions = this.transactions.stream()
                .map(AccountTransactionEntity::toDomain)
                .toList();
        return Account.reconstitute(
                AccountId.of(this.id),
                this.customerId,
                this.ownerName,
                this.balance,
                this.status,
                domainTransactions,
                this.createdAt,
                this.updatedAt,
                this.version
        );
    }
}
