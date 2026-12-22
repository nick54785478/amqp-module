package com.example.amqp.presentation.resource.in;

/**
 * 建立使用者帳戶請求載體（{@code V + N + Resource}，純資料載體）。
 *
 * @param customerId     客戶唯一識別碼
 * @param ownerName      帳戶持有人姓名
 * @param initialBalance 開戶初始餘額
 */
public record CreateAccountResource(
        String customerId,
        String ownerName,
        long initialBalance
) {
}
