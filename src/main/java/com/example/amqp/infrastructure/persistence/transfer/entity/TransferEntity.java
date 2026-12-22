package com.example.amqp.infrastructure.persistence.transfer.entity;

import com.example.amqp.domain.transfer.aggregate.root.Transfer;
import com.example.amqp.domain.transfer.aggregate.vo.SagaId;
import com.example.amqp.domain.transfer.aggregate.vo.TransferId;
import com.example.amqp.domain.transfer.aggregate.vo.TransferStatus;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import lombok.Getter;

import java.time.Instant;

/**
 * 轉帳持久化實體（充血模型：{@code N + Entity}）。
 *
 * <p>對應 H2 資料表 {@code transfers}，移除外部 {@code @Setter}，內聚
 * {@link #fromDomain(Transfer)} 與 {@link #toDomain()} 轉換行為，並配置 {@link Version} 樂觀鎖。</p>
 */
@Entity
@Table(name = "transfers")
@Getter
public class TransferEntity {

    /**
     * 轉帳單唯一識別碼主鍵（UUID，對應領域模型 {@code TransferId}）。
     */
    @Id
    @Column(name = "id", nullable = false, length = 64)
    private String id;

    /**
     * 本次轉帳對應之 SAGA 關聯追蹤識別碼（UUID，用於串聯 {@code event_logs} 完整事件軌跡）。
     */
    @Column(name = "saga_id", nullable = false, length = 64)
    private String sagaId;

    /**
     * 轉出客戶業務識別碼。
     */
    @Column(name = "from_customer_id", nullable = false, length = 64)
    private String fromCustomerId;

    /**
     * 轉入客戶業務識別碼。
     */
    @Column(name = "to_customer_id", nullable = false, length = 64)
    private String toCustomerId;

    /**
     * 轉帳金額（正整數）。
     */
    @Column(name = "amount", nullable = false)
    private long amount;

    /**
     * 轉帳 SAGA 生命週期狀態（{@code PENDING}／{@code DEBITED}／{@code COMPLETED}／{@code COMPENSATING}／{@code FAILED}）。
     */
    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 32)
    private TransferStatus status;

    /**
     * 轉出帳戶扣款交易明細識別碼（尚未完成扣款時為 {@code null}）。
     */
    @Column(name = "debit_transaction_id", length = 64)
    private String debitTransactionId;

    /**
     * 轉入帳戶入帳交易明細識別碼（尚未完成入帳時為 {@code null}）。
     */
    @Column(name = "credit_transaction_id", length = 64)
    private String creditTransactionId;

    /**
     * 轉帳失敗或啟動補償退款之原因說明（正常進行或已完成時為 {@code null}）。
     */
    @Column(name = "failure_reason", length = 512)
    private String failureReason;

    /**
     * 轉帳單建立時間（UTC）。
     */
    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    /**
     * 轉帳單最後異動時間（UTC）。
     */
    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    /**
     * JPA 樂觀鎖版本號（防止併發處理重複 SAGA 回覆事件時破壞狀態機一致性）。
     */
    @Version
    @Column(name = "version")
    private Long version;

    /**
     * 供 JPA / Hibernate 反序列化使用之受保護無參建構子。
     */
    protected TransferEntity() {
    }

    /**
     * 內部全參數建構子（僅供 {@link #fromDomain(Transfer)} 建立持久化實體時呼叫）。
     *
     * @param id                  轉帳唯一識別碼主鍵
     * @param sagaId              SAGA 關聯追蹤識別碼
     * @param fromCustomerId      轉出客戶識別碼
     * @param toCustomerId        轉入客戶識別碼
     * @param amount              轉帳金額
     * @param status              轉帳目前狀態
     * @param debitTransactionId  扣款交易明細識別碼
     * @param creditTransactionId 入帳交易明細識別碼
     * @param failureReason       失敗原因說明
     * @param createdAt           建立時間（UTC）
     * @param updatedAt           最後更新時間（UTC）
     * @param version             樂觀鎖版本號（新建時為 {@code null}）
     */
    private TransferEntity(
            String id,
            String sagaId,
            String fromCustomerId,
            String toCustomerId,
            long amount,
            TransferStatus status,
            String debitTransactionId,
            String creditTransactionId,
            String failureReason,
            Instant createdAt,
            Instant updatedAt,
            Long version) {
        this.id = id;
        this.sagaId = sagaId;
        this.fromCustomerId = fromCustomerId;
        this.toCustomerId = toCustomerId;
        this.amount = amount;
        this.status = status;
        this.debitTransactionId = debitTransactionId;
        this.creditTransactionId = creditTransactionId;
        this.failureReason = failureReason;
        this.createdAt = createdAt;
        this.updatedAt = updatedAt;
        this.version = version;
    }

    /**
     * 自轉帳聚合根 {@link Transfer} 建立持久化實體。
     *
     * @param transfer 轉帳聚合根
     * @return 對應之持久化實體
     */
    public static TransferEntity fromDomain(Transfer transfer) {
        return new TransferEntity(
                transfer.id().value(),
                transfer.sagaId().value(),
                transfer.fromCustomerId(),
                transfer.toCustomerId(),
                transfer.amount(),
                transfer.status(),
                transfer.debitTransactionId(),
                transfer.creditTransactionId(),
                transfer.failureReason(),
                transfer.createdAt(),
                transfer.updatedAt(),
                transfer.version()
        );
    }

    /**
     * 還原為純 Java 轉帳聚合根 {@link Transfer}。
     *
     * @return 還原後之聚合根
     */
    public Transfer toDomain() {
        return Transfer.reconstitute(
                TransferId.of(this.id),
                SagaId.of(this.sagaId),
                this.fromCustomerId,
                this.toCustomerId,
                this.amount,
                this.status,
                this.debitTransactionId,
                this.creditTransactionId,
                this.failureReason,
                this.createdAt,
                this.updatedAt,
                this.version
        );
    }
}
