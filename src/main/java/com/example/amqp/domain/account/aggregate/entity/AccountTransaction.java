package com.example.amqp.domain.account.aggregate.entity;

import com.example.amqp.domain.account.aggregate.vo.AccountTransactionStatus;
import com.example.amqp.domain.account.exception.InvalidAccountException;

import java.time.Instant;
import java.util.UUID;

/**
 * 使用者帳戶轉帳明細內部實體（Internal Entity，純 Java、零框架、零 Lombok）。
 *
 * <p>隸屬於 {@code Account} 聚合根，逐筆記錄轉帳扣款（{@code DEBITED}）、入帳（{@code CREDITED}）
 * 與補償退款（{@code REFUNDED}）狀態，確保同筆轉帳重複投遞事件時具備完整冪等保護。</p>
 */
public final class AccountTransaction {

    private final String transactionId;
    private final String transferId;
    private final long amount;
    private AccountTransactionStatus status;
    private final Instant createdAt;

    /**
     * 內部建構子：驗證轉帳明細不變量並初始化所有欄位（僅供靜態工廠方法建立或還原使用）。
     *
     * @param transactionId 明細唯一識別碼（不可為空白）
     * @param transferId    關聯轉帳識別碼（不可為空白）
     * @param amount        交易金額（必須大於 0）
     * @param status        明細狀態（不可為 {@code null}）
     * @param createdAt     建立時間（UTC，若為 {@code null} 則帶入當下時間）
     * @throws InvalidAccountException 當任一領域不變量檢核失敗時拋出
     */
    private AccountTransaction(
            String transactionId,
            String transferId,
            long amount,
            AccountTransactionStatus status,
            Instant createdAt) {
        if (transactionId == null || transactionId.isBlank()) {
            throw new InvalidAccountException("transactionId must not be null or blank");
        }
        if (transferId == null || transferId.isBlank()) {
            throw new InvalidAccountException("transferId must not be null or blank");
        }
        if (amount <= 0) {
            throw new InvalidAccountException("transaction amount must be greater than 0");
        }
        if (status == null) {
            throw new InvalidAccountException("AccountTransactionStatus must not be null");
        }
        this.transactionId = transactionId.trim();
        this.transferId = transferId.trim();
        this.amount = amount;
        this.status = status;
        this.createdAt = (createdAt == null) ? Instant.now() : createdAt;
    }

    /**
     * 建立新的轉帳扣款紀錄（初始狀態為 {@link AccountTransactionStatus#DEBITED}）。
     *
     * @param transferId 關聯之轉帳唯一識別碼
     * @param amount     扣款金額（必須大於 0）
     * @return 新建立之扣款明細實體
     * @throws InvalidAccountException 當 {@code transferId} 為空白或 {@code amount <= 0} 時拋出
     */
    public static AccountTransaction createDebit(String transferId, long amount) {
        return new AccountTransaction(
                UUID.randomUUID().toString(),
                transferId,
                amount,
                AccountTransactionStatus.DEBITED,
                Instant.now()
        );
    }

    /**
     * 建立新的轉帳入帳紀錄（初始狀態為 {@link AccountTransactionStatus#CREDITED}）。
     *
     * @param transferId 關聯之轉帳唯一識別碼
     * @param amount     入帳金額（必須大於 0）
     * @return 新建立之入帳明細實體
     * @throws InvalidAccountException 當 {@code transferId} 為空白或 {@code amount <= 0} 時拋出
     */
    public static AccountTransaction createCredit(String transferId, long amount) {
        return new AccountTransaction(
                UUID.randomUUID().toString(),
                transferId,
                amount,
                AccountTransactionStatus.CREDITED,
                Instant.now()
        );
    }

    /**
     * 從持久化資料還原既有轉帳明細實體。
     *
     * @param transactionId 明細唯一識別碼
     * @param transferId    關聯之轉帳唯一識別碼
     * @param amount        交易金額
     * @param status        明細狀態
     * @param createdAt     建立時間（UTC，若為 {@code null} 則帶入當下時間）
     * @return 還原後之 {@link AccountTransaction}
     * @throws InvalidAccountException 當任一領域不變量檢核失敗時拋出
     */
    public static AccountTransaction reconstitute(
            String transactionId,
            String transferId,
            long amount,
            AccountTransactionStatus status,
            Instant createdAt) {
        return new AccountTransaction(transactionId, transferId, amount, status, createdAt);
    }

    /**
     * 標記此筆扣款紀錄已完成 SAGA 補償退款（狀態轉為 {@link AccountTransactionStatus#REFUNDED}）。
     */
    public void markRefunded() {
        this.status = AccountTransactionStatus.REFUNDED;
    }

    /**
     * 取得帳戶交易明細唯一識別碼。
     *
     * @return 交易明細 UUID
     */
    public String transactionId() {
        return transactionId;
    }

    /**
     * 取得對應之轉帳唯一識別碼（用於同筆轉帳冪等比對）。
     *
     * @return 轉帳唯一識別碼
     */
    public String transferId() {
        return transferId;
    }

    /**
     * 取得本筆交易金額。
     *
     * @return 交易金額（正整數）
     */
    public long amount() {
        return amount;
    }

    /**
     * 取得本筆交易明細目前狀態。
     *
     * @return {@link AccountTransactionStatus}
     */
    public AccountTransactionStatus status() {
        return status;
    }

    /**
     * 取得本筆交易明細建立時間（UTC）。
     *
     * @return 建立時間
     */
    public Instant createdAt() {
        return createdAt;
    }
}
