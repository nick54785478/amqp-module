package com.example.amqp.infrastructure.persistence.account.entity;

import com.example.amqp.domain.account.aggregate.entity.AccountTransaction;
import com.example.amqp.domain.account.aggregate.vo.AccountTransactionStatus;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.Getter;

import java.time.Instant;

/**
 * 使用者帳戶轉帳明細持久化實體（充血模型：{@code N + Entity}）。
 *
 * <p>封裝欄位寫入保護（移除 {@code @Setter}，僅保留 JPA 所需之 {@code protected} 無參建構子），
 * 直接提供 {@link #fromDomain(AccountTransaction)} 與 {@link #toDomain()} 完成領域與持久化雙向轉換。
 * 同一筆 {@code transfer_id} 會同時出現在轉出與轉入帳戶，故由 {@link #transactionId} 作為主鍵。</p>
 */
@Entity
@Table(name = "account_transactions")
@Getter
public class AccountTransactionEntity {

    /**
     * 帳戶交易明細唯一識別碼主鍵（UUID）。
     */
    @Id
    @Column(name = "transaction_id", nullable = false, length = 64)
    private String transactionId;

    /**
     * 關聯之轉帳單識別碼（不設全表唯一約束，因轉出與轉入帳戶各自留存一筆同 {@code transferId} 明細）。
     */
    @Column(name = "transfer_id", nullable = false, length = 64)
    private String transferId;

    /**
     * 本筆交易明細金額（正整數）。
     */
    @Column(name = "amount", nullable = false)
    private long amount;

    /**
     * 本筆交易明細狀態（{@code DEBITED} 已扣款／{@code CREDITED} 已入帳／{@code REFUNDED} 已補償退款）。
     */
    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 32)
    private AccountTransactionStatus status;

    /**
     * 交易明細建立時間（UTC）。
     */
    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    /**
     * 供 JPA / Hibernate 反序列化使用之受保護無參建構子。
     */
    protected AccountTransactionEntity() {
    }

    /**
     * 內部全參數建構子（僅供 {@link #fromDomain(AccountTransaction)} 建立持久化實體時呼叫）。
     *
     * @param transactionId 交易明細唯一識別碼主鍵
     * @param transferId    關聯轉帳單識別碼
     * @param amount        交易金額
     * @param status        交易明細狀態
     * @param createdAt     建立時間（UTC）
     */
    private AccountTransactionEntity(
            String transactionId,
            String transferId,
            long amount,
            AccountTransactionStatus status,
            Instant createdAt) {
        this.transactionId = transactionId;
        this.transferId = transferId;
        this.amount = amount;
        this.status = status;
        this.createdAt = createdAt;
    }

    /**
     * 自領域內部實體 {@link AccountTransaction} 建立持久化實體。
     *
     * @param transaction 帳戶轉帳明細領域實體
     * @return 對應之持久化實體
     */
    public static AccountTransactionEntity fromDomain(AccountTransaction transaction) {
        return new AccountTransactionEntity(
                transaction.transactionId(),
                transaction.transferId(),
                transaction.amount(),
                transaction.status(),
                transaction.createdAt()
        );
    }

    /**
     * 還原為領域內部實體 {@link AccountTransaction}。
     *
     * @return 還原後之領域實體
     */
    public AccountTransaction toDomain() {
        return AccountTransaction.reconstitute(
                this.transactionId,
                this.transferId,
                this.amount,
                this.status,
                this.createdAt
        );
    }
}
