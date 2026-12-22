package com.example.amqp.application.contract.query;

/**
 * 依轉帳識別碼查詢轉帳狀態物件（{@code V + N + Query}）。
 */
public record GetTransferQuery(
        String transferId
) {
}
