package com.example.amqp.domain.transfer.aggregate.vo;

import com.example.amqp.domain.transfer.exception.InvalidTransferException;

import java.util.UUID;

/**
 * 轉帳識別碼（Value Object，純 Java）。
 *
 * @param value 不可為空白的轉帳唯一識別碼
 */
public record TransferId(String value) {

    /**
     * 驗證並正規化轉帳識別碼，確保其不為 {@code null} 或空白字串。
     *
     * @throws InvalidTransferException 當 {@code value} 為 {@code null} 或空白時拋出
     */
    public TransferId {
        if (value == null || value.isBlank()) {
            throw new InvalidTransferException("TransferId must not be null or blank");
        }
        value = value.trim();
    }

    /**
     * 產生新的轉帳唯一識別碼。
     *
     * @return 新產生之 {@link TransferId}
     */
    public static TransferId generate() {
        return new TransferId(UUID.randomUUID().toString());
    }

    /**
     * 依既有字串建立轉帳識別碼。
     *
     * @param value 識別碼字串
     * @return {@link TransferId}
     */
    public static TransferId of(String value) {
        return new TransferId(value);
    }
}
