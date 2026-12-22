package com.example.amqp.domain.account.aggregate.vo;

/**
 * 使用者帳戶轉帳紀錄狀態（Value Object）。
 */
public enum AccountTransactionStatus {

    /**
     * 已自轉出帳戶餘額扣款。
     */
    DEBITED,

    /**
     * 已入帳至轉入帳戶餘額。
     */
    CREDITED,

    /**
     * SAGA 補償退款已完成並歸還至轉出帳戶餘額。
     */
    REFUNDED
}
