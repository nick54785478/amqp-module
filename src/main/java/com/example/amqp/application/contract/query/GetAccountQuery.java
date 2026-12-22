package com.example.amqp.application.contract.query;

/**
 * 依客戶識別碼查詢使用者帳戶查詢物件（{@code V + N + Query}）。
 *
 * @param customerId 客戶識別碼
 */
public record GetAccountQuery(
        String customerId
) {
}
