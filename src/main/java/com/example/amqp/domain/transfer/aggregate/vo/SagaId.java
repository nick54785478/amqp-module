package com.example.amqp.domain.transfer.aggregate.vo;

import com.example.amqp.domain.transfer.exception.InvalidTransferException;

import java.util.UUID;

/**
 * 轉帳 SAGA 追蹤識別碼（Value Object，純 Java）。
 *
 * <p>用於串聯同一筆轉帳流程中跨聚合（{@code Transfer} 與 {@code Account}）產生的所有領域事件與事件日誌。</p>
 *
 * @param value 不可為空白的 SAGA 唯一追蹤識別碼
 */
public record SagaId(String value) {

    /**
     * 驗證並正規化 SAGA 追蹤識別碼，確保其不為 {@code null} 或空白字串。
     *
     * @throws InvalidTransferException 當 {@code value} 為 {@code null} 或空白時拋出
     */
    public SagaId {
        if (value == null || value.isBlank()) {
            throw new InvalidTransferException("SagaId must not be null or blank");
        }
        value = value.trim();
    }

    /**
     * 產生新的 SAGA 追蹤識別碼。
     *
     * @return 新產生之 {@link SagaId}
     */
    public static SagaId generate() {
        return new SagaId(UUID.randomUUID().toString());
    }

    /**
     * 依既有字串建立 SAGA 追蹤識別碼。
     *
     * @param value 識別碼字串
     * @return {@link SagaId}
     */
    public static SagaId of(String value) {
        return new SagaId(value);
    }
}
