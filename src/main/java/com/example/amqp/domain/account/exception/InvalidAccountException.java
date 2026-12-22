package com.example.amqp.domain.account.exception;

/**
 * 使用者帳戶輸入或領域不變量違反例外（Domain Exception）。
 *
 * <p>當開戶、儲值、扣款、入帳或退款參數不合法（例如金額小於等於 0、帳戶非啟用或識別碼為空白）時拋出，
 * 表現層將對應為 HTTP {@code 400 Bad Request}。</p>
 */
public class InvalidAccountException extends RuntimeException {

    /**
     * 建立帳戶領域不變量違反例外。
     *
     * @param message 具體違反規則之錯誤說明
     */
    public InvalidAccountException(String message) {
        super(message);
    }
}
