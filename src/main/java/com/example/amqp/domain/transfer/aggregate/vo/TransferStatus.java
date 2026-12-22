package com.example.amqp.domain.transfer.aggregate.vo;

/**
 * 轉帳 SAGA 生命週期狀態（Value Object）。
 */
public enum TransferStatus {

    /**
     * 已發起轉帳，等待轉出帳戶扣款。
     */
    PENDING,

    /**
     * 轉出帳戶已扣款成功，等待轉入帳戶入帳。
     */
    DEBITED,

    /**
     * 轉入帳戶已入帳，轉帳 SAGA 順利完成（終態）。
     */
    COMPLETED,

    /**
     * 轉入帳戶入帳失敗，已啟動補償流程等待轉出帳戶退款。
     */
    COMPENSATING,

    /**
     * 轉帳失敗關閉（扣款前失敗或補償退款完成，終態）。
     */
    FAILED
}
