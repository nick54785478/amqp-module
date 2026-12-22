package com.example.amqp.application.exception;

/**
 * 無效訊息命令例外。
 *
 * <p>當傳入 Port 或 UseCase 的訊息命令缺少必要欄位（如 {@code payload} 或目標位址）時拋出。</p>
 */
public class InvalidMessageCommandException extends RuntimeException {

    /**
     * 建立無效訊息命令例外。
     *
     * @param message 錯誤說明
     */
    public InvalidMessageCommandException(String message) {
        super(message);
    }
}
