package com.example.amqp.presentation.resource.in;

/**
 * 使用者帳戶儲值請求載體（{@code V + N + Resource}，純資料載體）。
 *
 * @param amount 儲值金額
 */
public record DepositAccountResource(
        long amount
) {
}
