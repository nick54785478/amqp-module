package com.example.amqp.domain.transfer.exception;

/**
 * 轉帳參數或領域不變量違反例外（Domain Exception）。
 *
 * <p>當發起或推進轉帳時輸入參數不合法（例如同帳戶自轉、金額小於等於 0 或必要識別碼為空白）時拋出，
 * 表現層將對應為 HTTP {@code 400 Bad Request}。</p>
 */
public class InvalidTransferException extends RuntimeException {

    /**
     * 建立轉帳領域不變量違反例外。
     *
     * @param message 具體違反規則之錯誤說明
     */
    public InvalidTransferException(String message) {
        super(message);
    }
}
