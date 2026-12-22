package com.example.amqp.domain.transfer.exception;

/**
 * 轉帳 SAGA 非法狀態轉換例外（Domain Exception）。
 *
 * <p>當嘗試在不符合狀態機前置條件的狀態下執行轉帳推進動作時拋出，
 * 表現層將對應為 HTTP {@code 409 Conflict}。</p>
 */
public class InvalidTransferStateException extends RuntimeException {

    /**
     * 建立轉帳非法狀態轉換例外。
     *
     * @param message 說明當前狀態與預期狀態衝突之錯誤訊息
     */
    public InvalidTransferStateException(String message) {
        super(message);
    }
}
