package com.example.amqp.domain.account.aggregate.vo;

import com.example.amqp.domain.account.exception.InvalidAccountException;

import java.util.UUID;

/**
 * 使用者帳戶識別碼（Value Object，純 Java）。
 *
 * @param value 不可為空白的帳戶唯一識別碼
 */
public record AccountId(String value) {

    /**
     * 驗證並正規化帳戶識別碼，確保其不為 {@code null} 或空白字串。
     *
     * @throws InvalidAccountException 當 {@code value} 為 {@code null} 或空白時拋出
     */
    public AccountId {
        if (value == null || value.isBlank()) {
            throw new InvalidAccountException("AccountId must not be null or blank");
        }
        value = value.trim();
    }

    /**
     * 產生新的帳戶唯一識別碼。
     *
     * @return 新產生之 {@link AccountId}
     */
    public static AccountId generate() {
        return new AccountId(UUID.randomUUID().toString());
    }

    /**
     * 依既有字串建立帳戶識別碼。
     *
     * @param value 識別碼字串
     * @return {@link AccountId}
     */
    public static AccountId of(String value) {
        return new AccountId(value);
    }
}
