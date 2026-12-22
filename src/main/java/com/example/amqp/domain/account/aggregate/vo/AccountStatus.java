package com.example.amqp.domain.account.aggregate.vo;

/**
 * 使用者帳戶狀態（Value Object）。
 */
public enum AccountStatus {

    /**
     * 帳戶啟用中，允許儲值與扣款。
     */
    ACTIVE,

    /**
     * 帳戶已凍結，禁止扣款與儲值（補償退款仍允許歸還已扣款項）。
     */
    FROZEN
}
