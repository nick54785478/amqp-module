package com.example.amqp.domain.account.exception;

/**
 * 查無使用者帳戶領域例外（Domain Exception）。
 *
 * <p>當依指定客戶識別碼查詢帳戶聚合根但不存在時拋出，表現層將對應為 HTTP {@code 404 Not Found}。</p>
 */
public class AccountNotFoundException extends RuntimeException {

    /**
     * 建立查無使用者帳戶領域例外。
     *
     * @param customerId 查無對應帳戶的客戶識別碼
     */
    public AccountNotFoundException(String customerId) {
        super("Account not found for customerId: " + customerId);
    }
}
