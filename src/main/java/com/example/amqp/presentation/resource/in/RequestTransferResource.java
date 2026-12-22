package com.example.amqp.presentation.resource.in;

/**
 * 發起轉帳請求載體（{@code V + N + Resource}，純資料載體）。
 *
 * @param fromCustomerId 轉出客戶識別碼
 * @param toCustomerId   轉入客戶識別碼
 * @param amount         轉帳金額
 */
public record RequestTransferResource(
        String fromCustomerId,
        String toCustomerId,
        long amount
) {
}
