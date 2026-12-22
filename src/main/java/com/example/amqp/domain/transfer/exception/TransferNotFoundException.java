package com.example.amqp.domain.transfer.exception;

/**
 * 查無轉帳紀錄領域例外（Domain Exception）。
 *
 * <p>當依指定轉帳唯一識別碼查詢轉帳聚合根但不存在時拋出，表現層將對應為 HTTP {@code 404 Not Found}。</p>
 */
public class TransferNotFoundException extends RuntimeException {

    /**
     * 建立查無轉帳紀錄領域例外。
     *
     * @param transferId 查無對應資料的轉帳唯一識別碼
     */
    public TransferNotFoundException(String transferId) {
        super("Transfer not found: " + transferId);
    }
}
